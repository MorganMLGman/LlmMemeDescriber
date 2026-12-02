"""The library over HTTP: memes are addressed by id (the hash of their file), files live in the object store."""
import hashlib
import io
from types import SimpleNamespace

import pytest
from PIL import Image
from sqlmodel import Session, select

from llm_memedescriber import search
from llm_memedescriber.ingest import ingest
from llm_memedescriber.layout import preview_key
from llm_memedescriber.models import AuditLog, Duplicate, DuplicateGroup, Meme, MemeDuplicateGroup
from tests._helpers import RecordingStore, make_image, make_meme

NO_SUCH_ID = "0" * 64


@pytest.fixture(autouse=True)
def index_dir(tmp_path, monkeypatch):
    monkeypatch.setattr(search, "INDEX_DIR", str(tmp_path / "index"))


@pytest.fixture
def library(app_client, tmp_path):
    """(client, add, store): `add(name, seed)` ingests a noise image and returns its id."""
    store = RecordingStore(str(tmp_path / "media"))
    client = app_client()
    client.app.state.app_instance = SimpleNamespace(store=store)
    engine = client.app.state.engine

    def add(name, seed=None):
        return ingest(engine, store, make_image(seed if seed is not None else abs(hash(name)) % 10_000), name).meme_id
    return client, add, store


def row(client, meme_id):
    with Session(client.app.state.engine) as session:
        return session.get(Meme, meme_id)


def audit_actions(client):
    with Session(client.app.state.engine) as session:
        return [a.action for a in session.exec(select(AuditLog)).all()]


# ---- listing and detail ----

def test_the_list_shows_memes_by_hash_id_without_storage_internals(library):
    client, add, _ = library
    meme_id = add("cat.png", 1)

    [item] = client.get("/memes").json()

    assert item["id"] == meme_id and len(meme_id) == 64
    assert (item["filename"], item["content_type"], item["status"], item["processed"]) == ("cat.png", "image/png", "pending", False)
    assert "storage_key" not in item and "source_url" not in item


def test_the_list_sorts_filters_and_pages(library):
    client, add, _ = library
    for i, name in enumerate(["b.png", "a.png", "c.png"]):
        add(name, i)

    by_name = [m["filename"] for m in client.get("/memes?sort=filename").json()]
    desc = [m["filename"] for m in client.get("/memes?sort=-filename").json()]
    page = [m["filename"] for m in client.get("/memes?sort=filename&limit=1&offset=1").json()]

    assert by_name == ["a.png", "b.png", "c.png"] and desc == by_name[::-1] and page == ["b.png"]
    assert client.get("/memes?status=filled").json() == []
    assert client.get("/memes?sort=storage_key").status_code == 400


def test_detail_by_id(library):
    client, add, _ = library
    meme_id = add("cat.png", 1)

    assert client.get(f"/memes/{meme_id}").json()["filename"] == "cat.png"


@pytest.mark.parametrize("path", ["cat.png", "..%2Fetc", "A" * 64, "g" * 64, "0" * 63, NO_SUCH_ID])
def test_anything_that_is_not_an_existing_id_is_404(library, path):
    client, add, _ = library
    add("cat.png", 1)

    for suffix in ("", "/preview", "/download", "/duplicates"):
        assert client.get(f"/memes/{path}{suffix}").status_code == 404


# ---- editing and deleting ----

def test_patch_changes_only_the_given_fields_and_the_search_index(library):
    client, add, _ = library
    meme_id = add("cat.png", 1)

    response = client.patch(f"/memes/{meme_id}", json={"description": "grumpy ginger cat", "category": "animals"})

    assert response.status_code == 200
    body = response.json()
    assert (body["description"], body["category"], body["keywords"]) == ("grumpy ginger cat", "animals", None)
    assert [hit["id"] for hit in client.get("/memes/search/by-keywords?q=grumpy").json()] == [meme_id]
    assert "PATCH_MEME" in audit_actions(client)
    assert client.patch(f"/memes/{NO_SUCH_ID}", json={"category": "x"}).status_code == 404


def test_delete_removes_the_row_the_files_the_previews_and_the_index_entry(library):
    client, add, store = library
    meme_id = add("cat.png", 1)
    keep_id = add("keep.png", 2)
    key = row(client, meme_id).storage_key
    assert client.get(f"/memes/{meme_id}/preview").status_code == 200
    assert store.exists(preview_key(meme_id, 400))

    response = client.delete(f"/memes/{meme_id}")

    assert response.status_code == 200 and response.json()["id"] == meme_id
    assert row(client, meme_id) is None and not store.exists(key) and not store.exists(preview_key(meme_id, 400))
    assert row(client, keep_id) is not None and store.exists(row(client, keep_id).storage_key)
    assert "DELETE_MEME" in audit_actions(client)
    assert client.delete(f"/memes/{meme_id}").status_code == 404


def test_a_storage_failure_on_delete_keeps_the_meme_and_says_so(library, tmp_path):
    client, add, _ = library
    meme_id = add("cat.png", 1)
    failing = RecordingStore(str(tmp_path / "media"), fail_delete_on=[row(client, meme_id).storage_key])
    client.app.state.app_instance = SimpleNamespace(store=failing)

    response = client.delete(f"/memes/{meme_id}")

    assert response.status_code == 500
    assert row(client, meme_id) is not None


# ---- previews and downloads ----

def test_preview_is_a_jpeg_cached_in_the_store_at_the_snapped_size(library):
    client, add, store = library
    meme_id = add("cat.png", 1)

    response = client.get(f"/memes/{meme_id}/preview?size=500")

    assert response.status_code == 200 and response.headers["content-type"] == "image/jpeg"
    assert Image.open(io.BytesIO(response.content)).format == "JPEG"
    assert store.exists(preview_key(meme_id, 600)) and not store.exists(preview_key(meme_id, 500))
    assert client.get(f"/memes/{meme_id}/preview?size=0").status_code == 422


def test_preview_of_a_meme_whose_file_vanished_is_404(library):
    client, add, store = library
    meme_id = add("cat.png", 1)
    store.delete(row(client, meme_id).storage_key)

    assert client.get(f"/memes/{meme_id}/preview").status_code == 404
    assert client.get(f"/memes/{meme_id}/download").status_code == 404


def test_download_streams_the_exact_bytes_with_the_right_headers(library):
    client, add, _ = library
    meme_id = add("cat.png", 7)

    response = client.get(f"/memes/{meme_id}/download")

    assert response.content == make_image(7)
    assert hashlib.sha256(response.content).hexdigest() == meme_id
    assert (response.headers["content-type"], response.headers["content-length"]) == ("image/png", str(len(response.content)))


def test_without_a_store_the_file_routes_answer_503(app_client):
    client = app_client()
    client.app.state.app_instance = SimpleNamespace(store=None)
    with Session(client.app.state.engine) as session:
        meme = make_meme("a.png")
        meme_id = meme.id
        session.add(meme)
        session.commit()

    assert client.get(f"/memes/{meme_id}/preview").status_code == 503
    assert client.get(f"/memes/{meme_id}/download").status_code == 503
    assert client.delete(f"/memes/{meme_id}").status_code == 503


# ---- duplicates ----

def make_group(client, *ids):
    with Session(client.app.state.engine) as session:
        group = DuplicateGroup()
        session.add(group)
        session.flush()
        session.add_all(MemeDuplicateGroup(group_id=group.id, meme_id=i) for i in ids)
        session.commit()
        return group.id


def test_duplicate_groups_list_their_members_and_pick_the_largest_as_primary(library):
    client, add, _ = library
    small, big = add("small.png", 1), add("big.png", 2)
    with Session(client.app.state.engine) as session:
        session.get(Meme, small).size = 10
        session.get(Meme, big).size = 999
        session.commit()
    group_id = make_group(client, small, big)

    [group] = client.get("/memes/duplicates-by-group").json()["groups"]

    assert (group["group_id"], group["count"], group["primary_id"]) == (group_id, 2, big)
    assert {m["id"] for m in group["memes"]} == {small, big}
    assert all(m["preview_url"] == f"/memes/{m['id']}/preview" for m in group["memes"])


def test_merge_keeps_the_primary_and_deletes_the_duplicates_with_their_files(library):
    client, add, store = library
    keep, dup = add("keep.png", 1), add("dup.png", 2)
    keep_key, dup_key = row(client, keep).storage_key, row(client, dup).storage_key
    client.patch(f"/memes/{dup}", json={"keywords": "from-dup"})
    make_group(client, keep, dup)

    response = client.post("/memes/merge-duplicates", json={"primary_id": keep, "duplicate_ids": [dup]})

    assert response.status_code == 200 and response.json()["primary_id"] == keep
    assert row(client, dup) is None and not store.exists(dup_key) and store.exists(keep_key)
    assert "from-dup" in row(client, keep).keywords
    assert "MERGE_DUPLICATES" in audit_actions(client)


def test_merge_never_deletes_the_primary_even_when_it_is_listed_as_a_duplicate(library):
    client, add, store = library
    keep, dup = add("keep.png", 1), add("dup.png", 2)

    client.post("/memes/duplicates/delete-group", json={"primary_id": keep, "duplicate_ids": [keep, dup]})

    assert row(client, keep) is not None and row(client, dup) is None


@pytest.mark.parametrize("path", ["/memes/merge-duplicates", "/memes/duplicates/delete-group"])
def test_merge_requests_are_validated(library, path):
    client, add, _ = library
    meme_id = add("a.png", 1)

    assert client.post(path, json={"primary_id": meme_id, "duplicate_ids": []}).status_code == 400
    assert client.post(path, json={"primary_id": "a.png", "duplicate_ids": [meme_id]}).status_code == 422
    assert client.post(path, json={"primary_id": meme_id, "duplicate_ids": [NO_SUCH_ID]}).status_code == 404


def test_marking_a_grouped_meme_not_a_duplicate_ungroups_it_and_remembers_the_pairs(library):
    client, add, _ = library
    a, b, c = add("a.png", 1), add("b.png", 2), add("c.png", 3)
    make_group(client, a, b, c)

    response = client.post(f"/memes/{a}/mark-not-duplicate")

    assert response.status_code == 200 and len(response.json()["created"]) == 2
    with Session(client.app.state.engine) as session:
        pairs = {frozenset((p.meme_a, p.meme_b)) for p in session.exec(select(Duplicate)).all()}
        members = {l.meme_id for l in session.exec(select(MemeDuplicateGroup)).all()}
    assert pairs == {frozenset((a, b)), frozenset((a, c))} and members == {b, c}


def test_marking_an_ungrouped_meme_flags_it(library):
    client, add, _ = library
    meme_id = add("solo.png", 1)

    body = client.post(f"/memes/{meme_id}/mark-not-duplicate").json()

    assert body["meme"]["is_false_positive"] is True
    assert client.post(f"/memes/{NO_SUCH_ID}/mark-not-duplicate").status_code == 404


def test_pair_exceptions_can_be_created_listed_and_deleted(library):
    client, add, _ = library
    a, b = add("a.png", 1), add("b.png", 2)

    created = client.post("/duplicates/pairs", json={"meme_a": a, "meme_b": b})
    listed = client.get("/duplicates/pairs").json()

    assert created.status_code == 200 and listed["total"] == 1
    assert {listed["pairs"][0]["a"], listed["pairs"][0]["b"]} == {a, b}
    assert client.request("DELETE", "/duplicates/pairs", json={"meme_a": b, "meme_b": a}).status_code == 200
    assert client.get("/duplicates/pairs").json()["total"] == 0
    assert client.post("/duplicates/pairs", json={"meme_a": a, "meme_b": NO_SUCH_ID}).status_code == 404
    assert client.request("DELETE", "/duplicates/pairs", json={"meme_a": a, "meme_b": b}).status_code == 404


def test_duplicates_of_a_meme_are_its_group_mates_with_distances(library):
    client, add, _ = library
    a, b = add("a.png", 1), add("b.png", 2)
    make_group(client, a, b)

    body = client.get(f"/memes/{a}/duplicates").json()

    assert body["primary"]["id"] == a
    assert [d["id"] for d in body["duplicates"]] == [b]
    assert 0 <= body["duplicates"][0]["similarity"] <= 64


def test_recalculating_a_hash_stores_it(library):
    client, add, _ = library
    meme_id = add("a.png", 1)
    with Session(client.app.state.engine) as session:
        session.get(Meme, meme_id).phash = None
        session.commit()

    body = client.post(f"/memes/{meme_id}/recalculate-phash").json()

    assert body["status"] == "ok" and body["id"] == meme_id
    assert row(client, meme_id).phash == body["phash"]
    assert client.post(f"/memes/{NO_SUCH_ID}/recalculate-phash").status_code == 404


def test_phash_status_counts_memes_with_and_without_a_hash(library):
    client, add, _ = library
    add("a.png", 1)
    b = add("b.png", 2)
    with Session(client.app.state.engine) as session:
        session.get(Meme, b).phash = None
        session.commit()

    body = client.get("/memes/phash-status").json()

    assert (body["total_memes"], body["with_phash"], body["without_phash"], body["success_rate"]) == (2, 1, 1, 50.0)


def test_the_counts_reported_are_the_memes_actually_deleted(library):
    client, add, _ = library
    keep, dup = add("keep.png", 1), add("dup.png", 2)

    body = client.post("/memes/duplicates/delete-group",
                       json={"primary_id": keep, "duplicate_ids": [keep, dup, dup, NO_SUCH_ID]}).json()

    assert body["deleted_count"] == 1 and "Deleted 1 duplicate" in body["message"]


def test_a_shared_file_is_opened_off_the_event_loop(library, monkeypatch):
    import asyncio
    from llm_memedescriber.routes import sharing
    client, add, _ = library
    meme_id = add("cat.png", 1)
    token = client.get(f"/memes/{meme_id}/share-link").json()["url"].split("token=")[1]
    on_event_loop = []
    real = sharing.stream_meme

    def spy(store, meme):
        try:
            asyncio.get_running_loop()
            on_event_loop.append(True)
        except RuntimeError:
            on_event_loop.append(False)
        return real(store, meme)
    monkeypatch.setattr(sharing, "stream_meme", spy)

    assert client.get(f"/memes/{meme_id}/shared?token={token}").status_code == 200
    assert on_event_loop == [False]


# ---- upload ----

def upload(client, *named, **kwargs):
    return client.post("/memes", files=[("files", (name, data)) for name, data in named], **kwargs)


def test_uploading_an_image_creates_a_meme_and_a_second_upload_finds_it(library):
    client, _, store = library
    data = make_image(11)

    first = upload(client, ("new cat.png", data))
    second = upload(client, ("other name.png", data))

    meme_id = hashlib.sha256(data).hexdigest()
    assert first.status_code == 200
    assert first.json()["results"] == [{"filename": "new cat.png", "status": "created", "id": meme_id}]
    assert second.json()["results"] == [{"filename": "other name.png", "status": "exists", "id": meme_id}]
    assert [m["filename"] for m in client.get("/memes").json()] == ["new cat.png"]
    assert store.exists(row(client, meme_id).storage_key)
    assert audit_actions(client).count("UPLOAD_MEMES") == 2


def test_several_files_in_one_request_are_each_judged(library):
    client, _, _ = library

    results = upload(client, ("a.png", make_image(1)), ("notes.txt", b"hi"), ("fake.png", b"not an image " * 20),
                     ("b.png", make_image(2))).json()["results"]

    assert [(r["filename"], r["status"]) for r in results] == [
        ("a.png", "created"), ("notes.txt", "rejected"), ("fake.png", "rejected"), ("b.png", "created")]
    assert "Unsupported" in results[1]["error"] and "readable" in results[2]["error"]
    assert len(client.get("/memes").json()) == 2


def test_a_file_over_the_limit_is_rejected_without_being_stored(app_client, tmp_path):
    store = RecordingStore(str(tmp_path / "media"))
    client = app_client(MAX_UPLOAD_BYTES=1000)
    client.app.state.app_instance = SimpleNamespace(store=store)

    body = upload(client, ("big.png", make_image(1, size=64))).json()

    assert body["results"][0]["status"] == "rejected" and "too large" in body["results"][0]["error"]
    assert list(store.list()) == []


def test_an_mkv_waits_in_the_inbox_under_its_own_name_for_the_next_sync(library):
    client, _, store = library

    body = upload(client, ("clip.mkv", b"matroska bytes")).json()

    assert body["results"] == [{"filename": "clip.mkv", "status": "queued"}]
    [obj] = list(store.list("inbox/"))
    assert obj.key.endswith("/clip.mkv") and store.get(obj.key) == b"matroska bytes"
    assert client.get("/memes").json() == []


def test_two_queued_files_with_the_same_name_do_not_overwrite_each_other(library):
    client, _, store = library

    upload(client, ("clip.mkv", b"one"))
    upload(client, ("clip.mkv", b"two"))

    assert sorted(store.get(o.key) for o in store.list("inbox/")) == [b"one", b"two"]


def test_an_upload_asks_the_worker_for_a_cycle_only_when_something_was_added(library):
    client, _, store = library
    wakes = []
    client.app.state.app_instance = SimpleNamespace(store=store, request_sync=lambda: wakes.append(1))

    upload(client, ("notes.txt", b"hi"))
    upload(client, ("a.png", make_image(1)))
    upload(client, ("a.png", make_image(1)))  # already there

    assert wakes == [1]


def test_an_upload_without_files_or_without_storage_is_refused(library, app_client):
    client, _, _ = library
    assert client.post("/memes", data={"x": "y"}).status_code == 400

    bare = app_client()
    bare.app.state.app_instance = SimpleNamespace(store=None)
    assert upload(bare, ("a.png", make_image(1))).status_code == 503


def test_uploaded_names_are_stripped_of_paths(library):
    client, _, _ = library

    upload(client, ("../../etc/evil.png", make_image(1)))

    assert [m["filename"] for m in client.get("/memes").json()] == ["evil.png"]


def test_a_storage_failure_while_merging_answers_500_and_keeps_both_memes(library, tmp_path):
    client, add, _ = library
    keep, dup = add("keep.png", 1), add("dup.png", 2)
    failing = RecordingStore(str(tmp_path / "media"), fail_delete_on=[row(client, dup).storage_key])
    client.app.state.app_instance = SimpleNamespace(store=failing)

    for path in ("/memes/merge-duplicates", "/memes/duplicates/delete-group"):
        response = client.post(path, json={"primary_id": keep, "duplicate_ids": [dup]})
        assert response.status_code == 500 and "storage" in response.json()["detail"].lower()
    assert row(client, keep) is not None and row(client, dup) is not None


def test_one_file_failing_in_storage_does_not_stop_the_others_or_the_audit(library, monkeypatch):
    from llm_memedescriber.object_store import StorageError
    client, _, store = library
    real_put = store.put

    def flaky_put(key, data, content_type=None):
        if data == make_image(2):
            raise StorageError("S3 503")
        return real_put(key, data, content_type)
    monkeypatch.setattr(store, "put", flaky_put)
    wakes = []
    client.app.state.app_instance = SimpleNamespace(store=store, request_sync=lambda: wakes.append(1))

    response = upload(client, ("a.png", make_image(1)), ("b.png", make_image(2)), ("c.png", make_image(3)))

    assert response.status_code == 200
    assert [(r["filename"], r["status"]) for r in response.json()["results"]] == [
        ("a.png", "created"), ("b.png", "failed"), ("c.png", "created")]
    assert "try again" in response.json()["results"][1]["error"]
    assert audit_actions(client) == ["UPLOAD_MEMES"] and wakes == [1]
    assert len(client.get("/memes").json()) == 2


def test_what_was_added_before_an_unexpected_error_is_still_audited_and_described(library, monkeypatch):
    from llm_memedescriber.routes import memes
    client, _, store = library
    wakes = []
    client.app.state.app_instance = SimpleNamespace(store=store, request_sync=lambda: wakes.append(1))
    real_ingest = memes.ingest

    def exploding(engine, store, data, name):
        if name == "b.png":
            raise RuntimeError("bug")
        return real_ingest(engine, store, data, name)
    monkeypatch.setattr(memes, "ingest", exploding)

    with pytest.raises(RuntimeError):
        upload(client, ("a.png", make_image(1)), ("b.png", make_image(2)))

    assert audit_actions(client) == ["UPLOAD_MEMES"] and wakes == [1]
    assert [m["filename"] for m in client.get("/memes").json()] == ["a.png"]


def test_too_many_files_in_one_request_are_refused_before_anything_is_read(library):
    from llm_memedescriber.constants import MAX_UPLOAD_FILES
    client, _, store = library

    response = upload(client, *[(f"{i}.png", make_image(i)) for i in range(MAX_UPLOAD_FILES + 1)])

    assert response.status_code == 413
    assert list(store.list()) == [] and client.get("/memes").json() == []


def test_a_queued_upload_is_ingested_by_the_next_scan_even_with_a_long_settle_time(library, db_engine, monkeypatch):
    from llm_memedescriber import ingest as ingest_module
    from llm_memedescriber.ingest import scan_inbox
    client, _, store = library
    mp4 = b"fake-mp4-bytes" * 20
    monkeypatch.setattr(ingest_module.media_tools, "transcode_mkv_to_mp4", lambda data, label: mp4)
    monkeypatch.setattr(ingest_module, "phash_of", lambda data, video, label: "f" * 16)
    upload(client, ("clip.mkv", b"matroska"))

    result = scan_inbox(client.app.state.engine, store, settle_seconds=3600)

    assert (result.added, result.waiting) == (1, 0)
    assert [m["filename"] for m in client.get("/memes").json()] == ["clip.mp4"]


def test_a_database_error_while_merging_is_a_500_not_a_missing_meme(library, monkeypatch):
    from llm_memedescriber import deduplication
    from sqlalchemy.exc import OperationalError
    client, add, _ = library
    keep, dup = add("keep.png", 1), add("dup.png", 2)

    def broken_commit(self):
        raise OperationalError("COMMIT", {}, Exception("connection lost"))
    monkeypatch.setattr(Session, "commit", broken_commit)

    with pytest.raises(OperationalError):
        client.post("/memes/merge-duplicates", json={"primary_id": keep, "duplicate_ids": [dup]})
