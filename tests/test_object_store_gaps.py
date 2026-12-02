"""Gaps in object store coverage: OS-level read errors on disk, failures while reading an S3 body, folder markers, the factory."""
import os
from types import SimpleNamespace

import boto3
import pytest
from botocore.exceptions import ReadTimeoutError, ResponseStreamingError
from moto import mock_aws

from llm_memedescriber import object_store
from llm_memedescriber.config import Settings
from llm_memedescriber.object_store import (MAX_KEY_BYTES, InvalidKey, validate_key, LocalObjectStore, S3ObjectStore, StorageError, build_object_store)

BUCKET = "memes-gaps"
not_root = pytest.mark.skipif(os.geteuid() == 0, reason="root ignores file permissions")


@pytest.fixture
def local(tmp_path):
    return LocalObjectStore(str(tmp_path / "media"))


@pytest.fixture
def locked_directory(local, tmp_path):
    """`local` holding sub/k inside a directory nobody may enter."""
    local.put("sub/k", b"x")
    directory = tmp_path / "media" / "sub"
    os.chmod(directory, 0o000)
    yield directory
    os.chmod(directory, 0o700)


# ---- local store: OS errors other than "not found" ----

@not_root
@pytest.mark.parametrize("call", [lambda s: s.get("sub/k"), lambda s: s.stream("sub/k"), lambda s: s.stat("sub/k")],
                         ids=["get", "stream", "stat"])
def test_a_permission_problem_while_reading_is_a_storage_error_not_a_missing_object(local, locked_directory, call):
    with pytest.raises(StorageError) as raised:
        call(local)

    assert not isinstance(raised.value, FileNotFoundError)


@not_root
def test_listing_through_an_unreadable_directory_is_a_storage_error(local, locked_directory):
    with pytest.raises(StorageError):
        list(local.list())


def test_an_object_deleted_while_listing_is_skipped(local, monkeypatch):
    local.put("a", b"1")
    local.put("b", b"2")
    real_lstat = os.lstat

    def lstat_after_delete(path, *args, **kwargs):
        if str(path).endswith("/a") and os.path.exists(path):
            os.unlink(path)  # deleted between the directory walk and the stat
        return real_lstat(path, *args, **kwargs)
    monkeypatch.setattr(os, "lstat", lstat_after_delete)

    assert [o.key for o in local.list()] == ["b"]


# ---- S3: failures while a body is being read ----

class FakeBody:
    def __init__(self, error=None, chunks=(b"ab",)):
        self.error, self.chunks, self.closed = error, chunks, False

    def read(self):
        if self.error:
            raise self.error
        return b"".join(self.chunks)

    def iter_chunks(self, chunk_size):
        yield from self.chunks
        if self.error:
            raise self.error

    def close(self):
        self.closed = True


def s3_returning(body):
    return S3ObjectStore(BUCKET, client=SimpleNamespace(get_object=lambda **kwargs: {"Body": body}))


READ_ERRORS = [OSError(5, "Input/output error"), ReadTimeoutError(endpoint_url="http://s3.test"),
               ResponseStreamingError(error="connection broken")]


@pytest.mark.parametrize("error", READ_ERRORS, ids=lambda e: type(e).__name__)
def test_an_s3_body_that_breaks_while_being_read_is_a_storage_error_and_is_closed(error):
    body = FakeBody(error)

    with pytest.raises(StorageError, match="Failed to read k"):
        s3_returning(body).get("k")

    assert body.closed


@pytest.mark.parametrize("error", READ_ERRORS, ids=lambda e: type(e).__name__)
def test_an_s3_stream_that_breaks_midway_is_a_storage_error_after_the_chunks_it_delivered(error):
    body = FakeBody(error, chunks=(b"one", b"two"))
    delivered = []

    with pytest.raises(StorageError, match="Failed to read k"):
        for chunk in s3_returning(body).stream("k"):
            delivered.append(chunk)

    assert delivered == [b"one", b"two"] and body.closed


def test_an_s3_body_is_closed_after_a_normal_read_and_stream():
    body = FakeBody()
    store = s3_returning(body)

    assert store.get("k") == b"ab" and body.closed
    body.closed = False
    assert list(store.stream("k")) == [b"ab"] and body.closed


# ---- S3: console-created folder markers ----

@pytest.mark.parametrize("prefix", ["", "memes/"])
def test_folder_markers_are_not_listed_as_objects(prefix):
    with mock_aws():
        boto3.client("s3", region_name="us-east-1").create_bucket(Bucket=BUCKET)
        s3 = S3ObjectStore(BUCKET, prefix=prefix, region="us-east-1", access_key_id="t", secret_access_key="t")
        s3.put("dir/file", b"x")
        s3.client.put_object(Bucket=BUCKET, Key=prefix + "dir/", Body=b"")  # what the S3 console makes for "Create folder"
        s3.client.put_object(Bucket=BUCKET, Key=prefix + "empty-folder/", Body=b"")

        assert [o.key for o in s3.list()] == ["dir/file"]
        assert [o.key for o in s3.list("dir/")] == ["dir/file"]


# ---- build_object_store ----

def settings(**fields):
    return Settings(public_mode=True, **fields)


def test_the_local_backend_gets_a_local_store_on_the_media_directory(tmp_path):
    built = build_object_store(settings(storage_backend="local", media_dir=str(tmp_path / "library")))

    assert isinstance(built, LocalObjectStore) and built.root == os.path.realpath(tmp_path / "library")


@pytest.fixture
def boto_calls(monkeypatch):
    """Records the arguments the S3 store builds its boto3 client with (no real client, no network)."""
    calls = []
    monkeypatch.setattr(object_store.boto3, "client", lambda *args, **kwargs: calls.append((args, kwargs)) or SimpleNamespace())
    return calls


def test_the_s3_backend_passes_every_setting_to_the_client(boto_calls):
    built = build_object_store(settings(storage_backend="s3", s3_bucket="bucket", s3_prefix="/lib/", s3_endpoint_url="http://minio:9000",
                                        s3_region="eu-west-1", s3_access_key_id="key-id", s3_secret_access_key="key-secret"))

    assert isinstance(built, S3ObjectStore) and built.bucket == "bucket" and built.prefix == "lib/"
    (args, kwargs), = boto_calls
    assert args == ("s3",)
    assert (kwargs["endpoint_url"], kwargs["region_name"]) == ("http://minio:9000", "eu-west-1")
    assert (kwargs["aws_access_key_id"], kwargs["aws_secret_access_key"]) == ("key-id", "key-secret")
    assert kwargs["config"].s3["addressing_style"] == "path"  # self-hosted servers have no wildcard DNS


def test_the_s3_backend_without_credentials_leaves_them_to_boto3s_default_chain(boto_calls):
    built = build_object_store(settings(storage_backend="s3", s3_bucket="bucket"))

    (_, kwargs), = boto_calls
    assert built.prefix == ""
    assert kwargs["aws_access_key_id"] is None and kwargs["aws_secret_access_key"] is None
    assert kwargs["endpoint_url"] is None and kwargs["config"].s3["addressing_style"] == "auto"


def test_a_key_of_exactly_the_maximum_length_is_valid_and_one_byte_more_is_not():
    longest = "k" * MAX_KEY_BYTES

    assert validate_key(longest) == longest
    with pytest.raises(InvalidKey):
        validate_key(longest + "k")
