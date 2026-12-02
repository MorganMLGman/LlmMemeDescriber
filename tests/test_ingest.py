"""Ingest: hashing, storing and registering files, the inbox scan, and keeping store and database in step."""
import datetime
import hashlib
import threading
import time

import pytest
from sqlmodel import Session, select

from llm_memedescriber import ingest as ingest_module
from llm_memedescriber import search
from llm_memedescriber.db_helpers import meme_locks
from llm_memedescriber.ingest import (IngestError, delete_meme, delete_orphan_previews, drop_memes_without_files,
                                      ingest, scan_inbox)
from llm_memedescriber.layout import INBOX_PREFIX, ORIGINALS_PREFIX, REJECTED_PREFIX, preview_key
from llm_memedescriber.models import Duplicate, DuplicateGroup, FileShareToken, Meme, MemeDuplicateGroup
from llm_memedescriber.object_store import StorageError
from tests._helpers import RecordingStore, make_image, make_meme

PNG = make_image(1)
LONG_AGO = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(days=1)  # `now` that makes every file old


@pytest.fixture(autouse=True)
def index_dir(tmp_path, monkeypatch):
    monkeypatch.setattr(search, "INDEX_DIR", str(tmp_path / "index"))


def rows(engine):
    with Session(engine) as session:
        return session.exec(select(Meme)).all()


def indexed_ids():
    # A bare query only searches the description; the file name is a single token such as "cat.png".
    return {hit["id"] for hit in search.search_memes("filename:*.png", limit=100)}


# ---- ingest ----

def test_an_image_becomes_a_meme_identified_by_the_hash_of_its_bytes(db_engine, store):
    result = ingest(db_engine, store, PNG, "funny cat.png")

    expected = hashlib.sha256(PNG).hexdigest()
    assert (result.meme_id, result.created) == (expected, True)
    [meme] = rows(db_engine)
    assert (meme.id, meme.filename, meme.content_type, meme.size, meme.status) == (
        expected, "funny cat.png", "image/png", len(PNG), "pending")
    assert meme.storage_key == f"{ORIGINALS_PREFIX}{expected[:2]}/{expected[2:4]}/{expected}.png"
    assert meme.phash
    assert store.get(meme.storage_key) == PNG


def test_the_new_meme_is_searchable_at_once(db_engine, store):
    result = ingest(db_engine, store, PNG, "searchable.png")

    assert result.meme_id in indexed_ids()


def test_the_same_bytes_are_one_meme_whatever_the_name(db_engine, store, monkeypatch):
    first = ingest(db_engine, store, PNG, "one.png")
    writes = []
    monkeypatch.setattr(store, "put", lambda *a, **k: writes.append(a))  # a known file must not be written again

    second = ingest(db_engine, store, PNG, "two.png")

    assert writes == []

    assert (second.meme_id, second.created) == (first.meme_id, False)
    [meme] = rows(db_engine)
    assert meme.filename == "one.png"  # the first name stays
    assert len([o for o in store.list(ORIGINALS_PREFIX)]) == 1


def test_different_files_with_the_same_name_are_different_memes(db_engine, store):
    a = ingest(db_engine, store, make_image(1), "same.png")
    b = ingest(db_engine, store, make_image(2), "same.png")

    assert a.meme_id != b.meme_id
    assert len(rows(db_engine)) == 2


@pytest.mark.parametrize("name", ["notes.txt", "archive.zip", "noextension", ".png"])
def test_an_unsupported_type_is_refused_and_leaves_no_trace(db_engine, store, name):
    with pytest.raises(IngestError):
        ingest(db_engine, store, PNG, name)

    assert rows(db_engine) == [] and list(store.list()) == []


def test_bytes_that_are_not_an_image_are_refused_even_with_an_image_name(db_engine, store):
    with pytest.raises(IngestError):
        ingest(db_engine, store, b"this is not a png " * 20, "fake.png")

    assert rows(db_engine) == [] and list(store.list()) == []


def test_the_display_name_is_stripped_of_any_path(db_engine, store):
    ingest(db_engine, store, PNG, "../../etc/evil.png")

    assert [m.filename for m in rows(db_engine)] == ["evil.png"]


def test_an_mkv_is_converted_and_the_mp4_is_what_gets_stored_and_hashed(db_engine, store, monkeypatch):
    mp4 = b"fake-mp4-bytes" * 20
    monkeypatch.setattr(ingest_module.media_tools, "transcode_mkv_to_mp4", lambda data, label: mp4)
    monkeypatch.setattr(ingest_module, "phash_of", lambda data, video, label: "f" * 16)

    result = ingest(db_engine, store, b"mkv-bytes", "clip.mkv")

    [meme] = rows(db_engine)
    assert result.meme_id == hashlib.sha256(mp4).hexdigest() == meme.id
    assert (meme.filename, meme.content_type) == ("clip.mp4", "video/mp4")
    assert meme.storage_key.endswith(".mp4") and store.get(meme.storage_key) == mp4


def test_a_failed_conversion_is_refused_and_leaves_no_trace(db_engine, store, monkeypatch):
    def broken(data, label):
        raise IOError("ffmpeg exploded")
    monkeypatch.setattr(ingest_module.media_tools, "transcode_mkv_to_mp4", broken)

    with pytest.raises(IngestError, match="clip.mkv"):
        ingest(db_engine, store, b"mkv-bytes", "clip.mkv")

    assert rows(db_engine) == [] and list(store.list()) == []


def test_a_video_without_a_decodable_frame_is_refused(db_engine, store, monkeypatch):
    monkeypatch.setattr(ingest_module, "phash_of", lambda data, video, label: None)

    with pytest.raises(IngestError):
        ingest(db_engine, store, b"not really a video", "broken.mp4")

    assert rows(db_engine) == []


def test_concurrent_ingests_of_the_same_file_make_one_meme(db_engine, store):
    results = []

    def worker():
        results.append(ingest(db_engine, store, PNG, "race.png"))

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert len(rows(db_engine)) == 1
    assert sum(r.created for r in results) == 1 and len({r.meme_id for r in results}) == 1


def test_a_store_failure_means_no_row(db_engine, store, monkeypatch):
    def broken_put(key, data, content_type=None):
        raise StorageError("disk full")
    monkeypatch.setattr(store, "put", broken_put)

    with pytest.raises(StorageError):
        ingest(db_engine, store, PNG, "a.png")

    assert rows(db_engine) == []


# ---- inbox ----

def drop(store, name, data=PNG):
    store.put(f"{INBOX_PREFIX}{name}", data)


def scan(db_engine, store, **kwargs):
    return scan_inbox(db_engine, store, settle_seconds=0, **kwargs)


def test_inbox_files_are_ingested_and_removed_from_the_inbox(db_engine, store):
    drop(store, "a.png", make_image(1))
    drop(store, "b.png", make_image(2))

    result = scan(db_engine, store)

    assert (result.added, result.duplicates, result.rejected, result.failed) == (2, 0, 0, 0)
    assert sorted(m.filename for m in rows(db_engine)) == ["a.png", "b.png"]
    assert list(store.list(INBOX_PREFIX)) == []


def test_files_in_inbox_subfolders_are_named_by_their_basename(db_engine, store):
    drop(store, "holiday/2024/beach.png")

    scan(db_engine, store)

    assert [m.filename for m in rows(db_engine)] == ["beach.png"]
    assert list(store.list(INBOX_PREFIX)) == []


def test_a_duplicate_in_the_inbox_is_dropped_not_added(db_engine, store):
    ingest(db_engine, store, PNG, "original.png")
    drop(store, "again.png")

    result = scan(db_engine, store)

    assert (result.added, result.duplicates) == (0, 1)
    assert len(rows(db_engine)) == 1 and list(store.list(INBOX_PREFIX)) == []


def test_a_file_that_cannot_be_a_meme_moves_to_rejected(db_engine, store):
    drop(store, "notes.txt", b"hello")
    drop(store, "sub/fake.png", b"not an image " * 20)

    result = scan(db_engine, store)

    assert result.rejected == 2 and rows(db_engine) == []
    assert list(store.list(INBOX_PREFIX)) == []
    assert store.get(f"{REJECTED_PREFIX}notes.txt") == b"hello"
    assert store.exists(f"{REJECTED_PREFIX}sub/fake.png")


def test_recent_files_wait_for_the_next_scan_in_case_they_are_still_being_copied(db_engine, store):
    drop(store, "fresh.png")

    result = scan_inbox(db_engine, store, settle_seconds=3600)

    assert (result.added, result.waiting) == (0, 1)
    assert store.exists(f"{INBOX_PREFIX}fresh.png")
    assert scan_inbox(db_engine, store, settle_seconds=3600, now=LONG_AGO + datetime.timedelta(days=1)).added == 1


def test_the_limit_caps_new_memes_per_scan_and_the_rest_waits(db_engine, store):
    for seed in range(5):
        drop(store, f"{seed}.png", make_image(seed))

    first = scan(db_engine, store, limit=2)
    second = scan(db_engine, store, limit=2)

    assert (first.added, first.waiting) == (2, 3)
    assert second.added == 2 and len(rows(db_engine)) == 4
    assert len(list(store.list(INBOX_PREFIX))) == 1


def test_a_storage_failure_leaves_the_file_for_the_next_scan_and_others_go_on(db_engine, tmp_path, monkeypatch):
    store = RecordingStore(str(tmp_path / "media"))
    drop(store, "bad.png", make_image(1))
    drop(store, "good.png", make_image(2))
    real_get = store.get

    def flaky_get(key):
        if key.endswith("bad.png"):
            raise StorageError("connection reset")
        return real_get(key)
    monkeypatch.setattr(store, "get", flaky_get)

    result = scan(db_engine, store)

    assert (result.added, result.failed) == (1, 1)
    assert store.exists(f"{INBOX_PREFIX}bad.png") and not store.exists(f"{INBOX_PREFIX}good.png")


# ---- keeping the store and the database in step ----

def store_meme(engine, store, name, seed):
    data = make_image(seed)
    meme_id = ingest(engine, store, data, name).meme_id
    with Session(engine) as session:
        return session.get(Meme, meme_id).storage_key, meme_id


def test_a_meme_whose_file_is_gone_is_dropped_with_everything_attached_to_it(db_engine, store):
    keep_key, keep_id = store_meme(db_engine, store, "keep.png", 1)
    gone_key, gone_id = store_meme(db_engine, store, "gone.png", 2)
    with Session(db_engine) as session:
        group = DuplicateGroup()
        session.add(group)
        session.flush()
        session.add_all([MemeDuplicateGroup(group_id=group.id, meme_id=gone_id),
                         MemeDuplicateGroup(group_id=group.id, meme_id=keep_id),
                         Duplicate(meme_a=gone_id, meme_b=keep_id),
                         FileShareToken(meme_id=gone_id, token_hash="h", created_by="u",
                                        expires_at=datetime.datetime.now(datetime.timezone.utc))])
        session.commit()
    store.delete(gone_key)

    removed = drop_memes_without_files(db_engine, store)

    assert removed == 1
    assert [m.id for m in rows(db_engine)] == [keep_id]
    with Session(db_engine) as session:
        assert session.exec(select(FileShareToken)).all() == []
        assert session.exec(select(Duplicate)).all() == []
        assert [l.meme_id for l in session.exec(select(MemeDuplicateGroup)).all()] == [keep_id]
    assert gone_id not in indexed_ids() and keep_id in indexed_ids()


def test_an_empty_originals_folder_is_not_taken_as_an_empty_library(db_engine, store):
    key, meme_id = store_meme(db_engine, store, "precious.png", 1)
    store.delete(key)  # e.g. the media volume came up empty

    assert drop_memes_without_files(db_engine, store) == 0
    assert [m.id for m in rows(db_engine)] == [meme_id]


def test_nothing_to_drop_when_every_file_is_there(db_engine, store):
    store_meme(db_engine, store, "a.png", 1)

    assert drop_memes_without_files(db_engine, store) == 0


def test_previews_of_deleted_memes_are_removed_and_others_kept(db_engine, store):
    _, alive = store_meme(db_engine, store, "alive.png", 1)
    store.put(preview_key(alive, 400), b"x")
    store.put(preview_key("f" * 64, 400), b"x")
    store.put(preview_key("f" * 64, 800), b"x")

    assert delete_orphan_previews(db_engine, store) == 2

    assert [o.key for o in store.list("previews/")] == [preview_key(alive, 400)]


# ---- regressions from review ----

def test_a_known_meme_whose_file_vanished_gets_it_back_when_the_same_file_is_ingested_again(db_engine, store):
    key, meme_id = store_meme(db_engine, store, "a.png", 1)
    store.delete(key)

    result = ingest(db_engine, store, make_image(1), "again.png")

    assert (result.meme_id, result.created) == (meme_id, False)
    assert store.get(key) == make_image(1)
    assert [m.filename for m in rows(db_engine)] == ["a.png"]


def test_a_rows_first_listing_means_a_meme_ingested_meanwhile_is_not_taken_for_lost(db_engine, store, monkeypatch):
    store_meme(db_engine, store, "old.png", 1)
    real_list = store.list
    late = {}

    def list_then_a_concurrent_ingest(prefix=""):
        listing = list(real_list(prefix))
        if prefix.startswith(ORIGINALS_PREFIX) and not late:
            late["id"] = ingest(db_engine, store, make_image(2), "late.png").meme_id  # lands just after the listing
        return iter(listing)
    monkeypatch.setattr(store, "list", list_then_a_concurrent_ingest)

    assert drop_memes_without_files(db_engine, store) == 0
    assert late["id"] in {m.id for m in rows(db_engine)}


# ---- per-meme locking ----

def hold_lock(engine, meme_id):
    """(release, held): a thread that takes the meme's advisory lock and keeps it until `release()` is called."""
    held, release = threading.Event(), threading.Event()

    def run():
        with meme_locks(engine, [meme_id]):
            held.set()
            release.wait(10)
    thread = threading.Thread(target=run)
    thread.start()
    assert held.wait(5)

    def stop():
        release.set()
        thread.join(5)
    return stop


def runs_only_after_release(engine, meme_id, action):
    """True when `action` stays blocked while another transaction holds the meme's lock and finishes once it is released."""
    stop = hold_lock(engine, meme_id)
    done = threading.Event()
    worker = threading.Thread(target=lambda: (action(), done.set()))
    worker.start()
    blocked = not done.wait(0.5)
    stop()
    finished = done.wait(5)
    worker.join(5)
    return blocked and finished


def test_ingest_waits_for_a_concurrent_operation_on_the_same_file(db_engine, store):
    meme_id = hashlib.sha256(PNG).hexdigest()

    assert runs_only_after_release(db_engine, meme_id, lambda: ingest(db_engine, store, PNG, "a.png"))
    assert [m.id for m in rows(db_engine)] == [meme_id]


def test_ingest_of_other_files_is_not_held_up(db_engine, store):
    stop = hold_lock(db_engine, hashlib.sha256(PNG).hexdigest())
    try:
        assert ingest(db_engine, store, make_image(2), "other.png").created
    finally:
        stop()


def test_delete_waits_for_a_concurrent_operation_on_the_same_meme(db_engine, store):
    _, meme_id = store_meme(db_engine, store, "a.png", 1)

    assert runs_only_after_release(db_engine, meme_id, lambda: delete_meme(db_engine, store, meme_id))
    assert rows(db_engine) == []


def test_the_lost_file_cleanup_waits_and_then_rechecks_the_file(db_engine, store):
    key, meme_id = store_meme(db_engine, store, "a.png", 1)
    store_meme(db_engine, store, "keeper.png", 2)  # keeps originals/ from being empty
    store.delete(key)
    stop = hold_lock(db_engine, meme_id)
    result = []
    worker = threading.Thread(target=lambda: result.append(drop_memes_without_files(db_engine, store)))
    worker.start()
    worker.join(0.5)
    assert worker.is_alive()  # waiting for the lock

    store.put(key, make_image(1))  # an ingest restores the file while the cleanup waits
    stop()
    worker.join(5)

    assert result == [0]
    assert meme_id in {m.id for m in rows(db_engine)}


def test_deleting_a_meme_while_its_file_comes_in_again_never_leaves_row_and_file_disagreeing(db_engine, store):
    data = make_image(5)
    for _ in range(15):
        meme_id = ingest(db_engine, store, data, "x.png").meme_id
        threads = [threading.Thread(target=lambda: delete_meme(db_engine, store, meme_id)),
                   threading.Thread(target=lambda: ingest(db_engine, store, data, "x.png"))]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        listed = [m for m in rows(db_engine) if m.id == meme_id]
        stored = [o.key for o in store.list(ORIGINALS_PREFIX)]
        assert (len(listed), len(stored)) in {(0, 0), (1, 1)}, (listed, stored)
        delete_meme(db_engine, store, meme_id)


def test_merge_waits_for_a_concurrent_operation_on_any_of_its_memes(db_engine, store):
    from llm_memedescriber.deduplication import merge_duplicates
    _, keep = store_meme(db_engine, store, "keep.png", 1)
    _, dup = store_meme(db_engine, store, "dup.png", 2)

    def merge():
        merge_duplicates(db_engine, store, keep, [dup])

    assert runs_only_after_release(db_engine, dup, merge)
    assert [m.id for m in rows(db_engine)] == [keep]


# ---- the application's pool is never held while the store is slow ----

@pytest.fixture
def tiny_pool_engine(make_database):
    """An engine with ONE pooled connection and a short wait: any code holding it across slow I/O starves the others."""
    from sqlalchemy import create_engine
    engine = create_engine(make_database(), pool_size=1, max_overflow=0, pool_timeout=3)
    yield engine
    engine.dispose()


def pool_is_free(engine) -> bool:
    from sqlalchemy import text
    with engine.connect() as connection:
        return connection.execute(text("SELECT 1")).scalar() == 1


def run_while_the_store_is_stuck(engine, store, operation, stuck_method):
    """Run `operation` in a thread that blocks inside `store.<stuck_method>`; report whether the pool stayed usable."""
    inside, release = threading.Event(), threading.Event()
    real = getattr(store, stuck_method)

    def stuck(*args, **kwargs):
        inside.set()
        release.wait(10)
        return real(*args, **kwargs)
    setattr(store, stuck_method, stuck)
    worker = threading.Thread(target=operation)
    worker.start()
    try:
        assert inside.wait(5)
        return pool_is_free(engine)
    finally:
        release.set()
        worker.join(10)


def test_ingest_does_not_hold_the_pool_while_the_store_writes(tiny_pool_engine, store):
    assert run_while_the_store_is_stuck(tiny_pool_engine, store, lambda: ingest(tiny_pool_engine, store, PNG, "a.png"), "put")


def test_delete_does_not_hold_the_pool_while_the_store_deletes(tiny_pool_engine, store):
    _, meme_id = store_meme(tiny_pool_engine, store, "a.png", 1)

    assert run_while_the_store_is_stuck(tiny_pool_engine, store, lambda: delete_meme(tiny_pool_engine, store, meme_id), "delete")


def test_merge_does_not_hold_the_pool_while_the_store_deletes(tiny_pool_engine, store):
    from llm_memedescriber.deduplication import merge_duplicates
    _, keep = store_meme(tiny_pool_engine, store, "keep.png", 1)
    _, dup = store_meme(tiny_pool_engine, store, "dup.png", 2)

    def merge():
        merge_duplicates(tiny_pool_engine, store, keep, [dup])

    assert run_while_the_store_is_stuck(tiny_pool_engine, store, merge, "delete")


def test_the_lost_file_cleanup_does_not_hold_the_pool_while_it_checks_the_store(tiny_pool_engine, store):
    key, _ = store_meme(tiny_pool_engine, store, "a.png", 1)
    store_meme(tiny_pool_engine, store, "keeper.png", 2)
    store.delete(key)

    assert run_while_the_store_is_stuck(tiny_pool_engine, store, lambda: drop_memes_without_files(tiny_pool_engine, store), "exists")


def test_the_number_of_simultaneous_mutations_is_bounded(db_engine, monkeypatch):
    from llm_memedescriber import db_helpers
    monkeypatch.setattr(db_helpers, "_mutation_slots", threading.BoundedSemaphore(2))
    inside, peak, lock = [0], [0], threading.Lock()

    def work(i):
        with meme_locks(db_engine, [f"{i + 1:x}".ljust(64, "0")]):  # distinct lock keys: only the semaphore limits them
            with lock:
                inside[0] += 1
                peak[0] = max(peak[0], inside[0])
            time.sleep(0.3)  # long enough for every thread that is allowed in to overlap
            with lock:
                inside[0] -= 1

    threads = [threading.Thread(target=work, args=(i,)) for i in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(10)

    assert peak[0] == 2
