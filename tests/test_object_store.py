"""The ObjectStore contract, run against the local-disk store and an S3 store (moto) so both behave alike."""
import datetime
import io
import os

import boto3
import pytest
from botocore.config import Config
from moto import mock_aws

from llm_memedescriber.object_store import (InvalidKey, LocalObjectStore, S3ObjectStore, StorageError,
                                            validate_key)

BUCKET = "memes-test"


@pytest.fixture(params=["local", "s3", "s3-with-prefix"])
def store(request, tmp_path):
    if request.param == "local":
        yield LocalObjectStore(str(tmp_path / "media"))
        return
    with mock_aws():
        boto3.client("s3", region_name="us-east-1").create_bucket(Bucket=BUCKET)
        yield S3ObjectStore(BUCKET, prefix="memes/" if request.param == "s3-with-prefix" else "",
                            region="us-east-1", access_key_id="test", secret_access_key="test")


# ---- keys ----

@pytest.mark.parametrize("key", ["a", "originals/ab/cd/abcd.jpg", "with space/ünïcode.png", "a+b#c?d%e.gif", "a.b/c..d"])
def test_ordinary_keys_are_valid(key):
    assert validate_key(key) == key


@pytest.mark.parametrize("key", ["", "/abs", "../x", "a/../b", "a//b", "./x", "a/./b", "x/", "a\\b", "a\x00b", "a/..", None,
                                 "x" * 1025])
def test_malformed_keys_are_rejected(key):
    with pytest.raises(InvalidKey):
        validate_key(key)


@pytest.mark.parametrize("call", [
    lambda s, k: s.put(k, b"x"), lambda s, k: s.get(k), lambda s, k: s.stream(k), lambda s, k: s.stat(k),
    lambda s, k: s.delete(k), lambda s, k: s.exists(k)])
def test_every_operation_rejects_a_malformed_key(store, call):
    with pytest.raises(InvalidKey):
        call(store, "../escape")


def test_listing_rejects_a_malformed_prefix(store):
    with pytest.raises(InvalidKey):
        list(store.list("../"))


# ---- reading and writing ----

def test_bytes_round_trip(store):
    store.put("originals/ab/one.bin", b"\x00\x01binary\xff")

    assert store.get("originals/ab/one.bin") == b"\x00\x01binary\xff"


def test_a_file_object_round_trips(store):
    store.put("f.bin", io.BytesIO(b"from a file"))

    assert store.get("f.bin") == b"from a file"


def test_an_empty_object_round_trips(store):
    store.put("empty", b"")

    assert store.get("empty") == b""
    assert store.stat("empty").size == 0


def test_putting_again_replaces_the_object(store):
    store.put("k", b"old and longer")
    store.put("k", b"new")

    assert store.get("k") == b"new"
    assert store.stat("k").size == 3


def test_a_large_file_object_round_trips(store):
    payload = os.urandom(9 * 1024 * 1024)  # past boto's multipart threshold

    store.put("big.bin", io.BytesIO(payload), content_type="application/octet-stream")

    assert store.get("big.bin") == payload


@pytest.mark.parametrize("key", ["with space.png", "ünïcode.png", "a+b.png", "a#b?c%d.png", "dir with space/x y.png"])
def test_awkward_names_survive_the_round_trip_and_the_listing(store, key):
    store.put(key, b"x")

    assert store.get(key) == b"x"
    assert [o.key for o in store.list()] == [key]


def test_a_missing_object_is_filenotfound_everywhere(store):
    with pytest.raises(FileNotFoundError):
        store.get("nope")
    with pytest.raises(FileNotFoundError):
        store.stat("nope")
    with pytest.raises(FileNotFoundError):
        store.stream("nope")  # raised by the call itself, so a caller can answer 404 before it starts a response
    assert store.exists("nope") is False


def test_a_directory_is_not_an_object(store):
    store.put("dir/file", b"x")

    for call in (store.get, store.stat, store.stream):
        with pytest.raises(FileNotFoundError):
            call("dir")
    assert store.exists("dir") is False


def test_stream_yields_the_object_in_chunks_of_the_requested_size(store):
    store.put("s", b"0123456789")

    chunks = list(store.stream("s", chunk_size=4))

    assert chunks == [b"0123", b"4567", b"89"]


def test_stat_reports_size_and_an_aware_utc_modification_time(store):
    before = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(seconds=5)
    store.put("m", b"12345")

    info = store.stat("m")

    assert (info.key, info.size) == ("m", 5)
    assert info.last_modified.utcoffset() == datetime.timedelta(0)
    assert before <= info.last_modified <= datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(seconds=5)
    assert store.exists("m") is True


# ---- deleting ----

def test_delete_removes_only_that_object(store):
    store.put("keep", b"1")
    store.put("drop", b"2")

    store.delete("drop")

    assert store.exists("drop") is False
    assert store.get("keep") == b"1"


def test_deleting_a_missing_object_is_not_an_error(store):
    store.delete("never-existed")
    store.delete("never/existed/either")


# ---- listing ----

def test_listing_an_empty_store_is_empty(store):
    assert list(store.list()) == []
    assert list(store.list("anything/")) == []


def test_listing_finds_nested_objects_with_their_sizes(store):
    store.put("a", b"1")
    store.put("dir/b", b"22")
    store.put("dir/sub/c", b"333")

    assert {o.key: o.size for o in store.list()} == {"a": 1, "dir/b": 2, "dir/sub/c": 3}


def test_listing_filters_by_directory_and_by_partial_name(store):
    for key in ("originals/ab/1", "originals/ab/2", "originals/cd/3", "previews/ab/4", "originals-old/5"):
        store.put(key, b"x")

    assert sorted(o.key for o in store.list("originals/")) == ["originals/ab/1", "originals/ab/2", "originals/cd/3"]
    assert sorted(o.key for o in store.list("originals/ab/")) == ["originals/ab/1", "originals/ab/2"]
    assert sorted(o.key for o in store.list("originals/a")) == ["originals/ab/1", "originals/ab/2"]
    assert sorted(o.key for o in store.list("originals")) == [
        "originals-old/5", "originals/ab/1", "originals/ab/2", "originals/cd/3"]
    assert list(store.list("nothing")) == []


def test_listing_pages_through_many_objects(store):
    for i in range(1100):  # S3 returns at most 1000 keys per page
        store.put(f"many/{i:04d}", b"x")

    assert len(list(store.list("many/"))) == 1100


def test_stores_sharing_a_backend_under_different_prefixes_do_not_see_each_other(tmp_path):
    with mock_aws():
        boto3.client("s3", region_name="us-east-1").create_bucket(Bucket=BUCKET)
        one = S3ObjectStore(BUCKET, prefix="one", region="us-east-1", access_key_id="t", secret_access_key="t")
        two = S3ObjectStore(BUCKET, prefix="two/", region="us-east-1", access_key_id="t", secret_access_key="t")

        one.put("k", b"1")

        assert [o.key for o in one.list()] == ["k"]
        assert list(two.list()) == []
        assert two.exists("k") is False


# ---- check ----

def test_check_passes_on_a_working_store(store):
    store.check()


# ---- local specifics ----

def test_a_failed_write_leaves_no_object_and_no_partial_file(tmp_path):
    local = LocalObjectStore(str(tmp_path / "media"))
    local.put("k", b"previous")

    class Exploding(io.RawIOBase):
        def readable(self):
            return True

        def readinto(self, buffer):
            raise RuntimeError("connection dropped mid-upload")

    with pytest.raises(RuntimeError):
        local.put("k", Exploding())

    assert local.get("k") == b"previous"  # the old object is untouched
    assert [name for _, _, files in os.walk(tmp_path / "media") for name in files] == ["k"]


def test_in_flight_writes_are_not_listed(tmp_path):
    local = LocalObjectStore(str(tmp_path / "media"))
    local.put("real", b"x")
    (tmp_path / "media" / ".part-abc123").write_bytes(b"half")

    assert [o.key for o in local.list()] == ["real"]


def test_a_symlink_cannot_lead_out_of_the_media_directory(tmp_path):
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "secret").write_bytes(b"secret")
    media = tmp_path / "media"
    local = LocalObjectStore(str(media))
    (media / "link").symlink_to(outside)

    with pytest.raises(InvalidKey):
        local.get("link/secret")
    with pytest.raises(InvalidKey):
        local.put("link/new", b"x")
    assert list(local.list()) == []  # linked directories are not followed
    assert not (outside / "new").exists()


@pytest.mark.skipif(os.geteuid() == 0, reason="root ignores directory permissions")
def test_permission_problems_are_storage_errors(tmp_path):
    media = tmp_path / "media"
    local = LocalObjectStore(str(media))
    local.put("sub/k", b"x")
    os.chmod(media / "sub", 0o500)
    try:
        with pytest.raises(StorageError):
            local.put("sub/other", b"y")
        with pytest.raises(StorageError):
            local.delete("sub/k")
    finally:
        os.chmod(media / "sub", 0o700)


def test_an_uncreatable_media_directory_is_a_storage_error(tmp_path):
    (tmp_path / "a-file").write_bytes(b"x")

    with pytest.raises(StorageError):
        LocalObjectStore(str(tmp_path / "a-file" / "media"))


@pytest.mark.skipif(os.geteuid() == 0, reason="root ignores directory permissions")
def test_check_fails_for_a_read_only_directory(tmp_path):
    media = tmp_path / "media"
    local = LocalObjectStore(str(media))
    os.chmod(media, 0o500)
    try:
        with pytest.raises(StorageError, match="not writable"):
            local.check()
    finally:
        os.chmod(media, 0o700)


def test_the_media_directory_is_created_when_missing(tmp_path):
    root = tmp_path / "does" / "not" / "exist"

    LocalObjectStore(str(root)).put("k", b"x")

    assert (root / "k").read_bytes() == b"x"


# ---- S3 specifics ----

def test_check_fails_for_a_missing_bucket():
    with mock_aws():
        s3 = S3ObjectStore("no-such-bucket", region="us-east-1", access_key_id="t", secret_access_key="t")

        with pytest.raises(StorageError, match="no-such-bucket"):
            s3.check()


def test_an_unreachable_server_is_a_storage_error_not_a_raw_botocore_error():
    client = boto3.client("s3", endpoint_url="http://127.0.0.1:1", region_name="us-east-1",
                          aws_access_key_id="t", aws_secret_access_key="t",
                          config=Config(retries={"max_attempts": 1}, connect_timeout=1))  # no retry backoff in a test
    s3 = S3ObjectStore(BUCKET, client=client)

    with pytest.raises(StorageError):
        s3.get("k")
    with pytest.raises(StorageError):
        s3.put("k", b"x")
    with pytest.raises(StorageError):
        list(s3.list())
    with pytest.raises(StorageError):
        s3.check()


# ---- regressions from review ----

@pytest.mark.parametrize("key", [".part-x", "dir/.part-x", "dir/.part-x/file"])
def test_the_reserved_in_flight_prefix_is_not_a_valid_key_anywhere(store, key):
    with pytest.raises(InvalidKey):
        store.put(key, b"x")


@pytest.mark.parametrize("prefix", [None, 5, b"bytes"])
def test_a_non_string_prefix_is_rejected(store, prefix):
    with pytest.raises(InvalidKey):
        list(store.list(prefix))


def test_listing_under_a_prefix_that_runs_through_an_object_is_empty(store):
    store.put("dir", b"x")

    assert list(store.list("dir/")) == []
    assert list(store.list("dir/sub")) == []


def test_listing_refuses_a_prefix_that_is_a_symlink_out_of_the_media_directory(tmp_path):
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "secret").write_bytes(b"secret")
    media = tmp_path / "media"
    local = LocalObjectStore(str(media))
    (media / "link").symlink_to(outside)

    with pytest.raises(InvalidKey):
        list(local.list("link/"))


def test_listing_skips_symlinked_files_just_as_get_refuses_them(tmp_path):
    media = tmp_path / "media"
    local = LocalObjectStore(str(media))
    local.put("real", b"x")
    target = tmp_path / "elsewhere"
    target.write_bytes(b"outside")
    (media / "leak").symlink_to(target)

    assert [o.key for o in local.list()] == ["real"]
    with pytest.raises(InvalidKey):
        local.get("leak")


def test_a_read_error_in_the_middle_of_a_local_stream_is_a_storage_error(tmp_path, monkeypatch):
    from llm_memedescriber import object_store
    local = LocalObjectStore(str(tmp_path / "media"))
    local.put("k", b"x" * 10)

    class Failing:
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def read(self, size):
            raise OSError(5, "Input/output error")
    monkeypatch.setattr(object_store, "open", lambda *a, **k: Failing(), raising=False)

    with pytest.raises(StorageError):
        list(local.stream("k"))


def test_a_stat_error_while_listing_is_a_storage_error(tmp_path, monkeypatch):
    local = LocalObjectStore(str(tmp_path / "media"))
    local.put("k", b"x")

    def denied(path, *args, **kwargs):
        raise PermissionError(13, "denied")
    monkeypatch.setattr(os, "lstat", denied)

    with pytest.raises(StorageError):
        list(local.list())


@pytest.mark.parametrize("data", [b"bytes", io.BytesIO(b"file object"), io.BytesIO(b"x" * (9 * 1024 * 1024))],
                         ids=["bytes", "file-object", "multipart"])
def test_s3_write_failures_are_storage_errors_on_both_upload_paths(data):
    """put_object and upload_fileobj (multipart-capable) fail differently inside boto; both must map to StorageError."""
    with mock_aws():
        s3 = S3ObjectStore("no-such-bucket", region="us-east-1", access_key_id="t", secret_access_key="t")

        with pytest.raises(StorageError):
            s3.put("k", data)


def test_s3_delete_of_a_missing_key_is_fine_even_when_the_server_answers_404():
    from botocore.exceptions import ClientError

    class Strict404:
        def delete_object(self, **kwargs):
            raise ClientError({"Error": {"Code": "NoSuchKey", "Message": "gone"}}, "DeleteObject")

    S3ObjectStore(BUCKET, client=Strict404()).delete("missing")


def test_s3_delete_still_reports_real_failures():
    from botocore.exceptions import ClientError

    class Denied:
        def delete_object(self, **kwargs):
            raise ClientError({"Error": {"Code": "AccessDenied", "Message": "no"}}, "DeleteObject")

    with pytest.raises(StorageError):
        S3ObjectStore(BUCKET, client=Denied()).delete("k")


def test_a_directory_that_replaces_a_listed_file_mid_walk_is_not_listed(tmp_path, monkeypatch):
    media = tmp_path / "media"
    local = LocalObjectStore(str(media))
    local.put("k", b"x")
    real_lstat = os.lstat

    def swap_then_lstat(path, *args, **kwargs):
        if str(path).endswith("/k") and (media / "k").is_file():
            (media / "k").unlink()
            (media / "k").mkdir()  # another writer replaced the file between the walk and the stat
        return real_lstat(path, *args, **kwargs)
    monkeypatch.setattr(os, "lstat", swap_then_lstat)

    assert list(local.list()) == []
