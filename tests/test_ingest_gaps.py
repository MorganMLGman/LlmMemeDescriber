"""Gaps in ingest coverage: unusable names, a row that vanishes under a delete, inbox failures while moving or cleaning."""
import pytest
from sqlmodel import Session, select

from llm_memedescriber import search
from llm_memedescriber.constants import MAX_FILENAME_LENGTH
from llm_memedescriber.ingest import (IngestError, delete_meme, drop_memes_without_files, ingest, scan_inbox)
from llm_memedescriber.layout import INBOX_PREFIX, REJECTED_PREFIX
from llm_memedescriber.models import Meme
from llm_memedescriber.object_store import StorageError
from tests._helpers import RecordingStore, make_image


@pytest.fixture(autouse=True)
def index_dir(tmp_path, monkeypatch):
    monkeypatch.setattr(search, "INDEX_DIR", str(tmp_path / "index"))


def rows(engine):
    with Session(engine) as session:
        return session.exec(select(Meme)).all()


def library(engine, store, *names):
    """Ingest one distinct image per name; returns {name: (id, storage key)}."""
    made = {}
    for seed, name in enumerate(names, start=1):
        meme_id = ingest(engine, store, make_image(seed), name).meme_id
        with Session(engine) as session:
            made[name] = (meme_id, session.get(Meme, meme_id).storage_key)
    return made


def scan(engine, store, **kwargs):
    return scan_inbox(engine, store, settle_seconds=0, **kwargs)


# ---- ingest: names ----

@pytest.mark.parametrize("name", ["", "...", '<>:"|?*', "a" * (MAX_FILENAME_LENGTH + 1) + ".png"],
                         ids=["empty", "only-dots", "only-forbidden-characters", "too-long"])
def test_a_name_that_cannot_be_sanitized_is_refused_and_leaves_no_trace(db_engine, store, name):
    with pytest.raises(IngestError):
        ingest(db_engine, store, make_image(1), name)

    assert rows(db_engine) == [] and list(store.list()) == []


def test_a_name_at_the_length_limit_is_accepted(db_engine, store):
    name = "a" * (MAX_FILENAME_LENGTH - 4) + ".png"

    result = ingest(db_engine, store, make_image(1), name)

    assert result.created and rows(db_engine)[0].filename == name


# ---- delete_meme ----

def test_deleting_a_meme_whose_row_is_removed_by_someone_else_meanwhile_still_succeeds(db_engine, tmp_path):
    class RowVanishesWhileFilesGo(RecordingStore):
        def delete(self, key):
            with Session(db_engine) as session:
                for row in session.exec(select(Meme)).all():
                    session.delete(row)
                session.commit()
            super().delete(key)
    store = RowVanishesWhileFilesGo(str(tmp_path / "media"))
    (meme_id, key), = library(db_engine, store, "a.png").values()

    deleted = delete_meme(db_engine, store, meme_id)

    assert deleted is not None and deleted.id == meme_id and deleted.filename == "a.png"
    assert rows(db_engine) == [] and not store.exists(key)


# ---- scan_inbox ----

def test_a_rejected_file_that_cannot_be_copied_to_rejected_stays_in_the_inbox(db_engine, tmp_path):
    class RejectedUnwritable(RecordingStore):
        def put(self, key, data, content_type=None):
            if key.startswith(REJECTED_PREFIX):
                raise StorageError("bucket is read-only here")
            super().put(key, data, content_type)
    store = RejectedUnwritable(str(tmp_path / "media"))
    store.put(f"{INBOX_PREFIX}notes.txt", b"hello")
    store.put(f"{INBOX_PREFIX}good.png", make_image(1))

    result = scan(db_engine, store)

    assert (result.added, result.rejected, result.failed) == (1, 0, 1)
    assert store.get(f"{INBOX_PREFIX}notes.txt") == b"hello"  # still there, retried by the next scan
    assert [m.filename for m in rows(db_engine)] == ["good.png"]


def test_a_rejected_file_that_cannot_be_removed_from_the_inbox_is_not_counted_as_rejected(db_engine, tmp_path):
    inbox_key = f"{INBOX_PREFIX}notes.txt"
    store = RecordingStore(str(tmp_path / "media"), fail_delete_on=[inbox_key])
    store.put(inbox_key, b"hello")

    result = scan(db_engine, store)

    assert (result.rejected, result.failed) == (0, 1)
    assert store.get(inbox_key) == b"hello" and store.get(f"{REJECTED_PREFIX}notes.txt") == b"hello"


def test_a_file_that_is_ingested_but_cannot_be_removed_from_the_inbox_is_retried_as_a_duplicate(db_engine, tmp_path):
    inbox_key = f"{INBOX_PREFIX}a.png"
    store = RecordingStore(str(tmp_path / "media"), fail_delete_on=[inbox_key])
    store.put(inbox_key, make_image(1))

    first = scan(db_engine, store)

    assert (first.added, first.failed) == (1, 1)  # the meme exists, only the inbox copy is stuck
    assert len(rows(db_engine)) == 1 and store.exists(inbox_key)

    store.fail_delete_on.clear()
    second = scan(db_engine, store)

    assert (second.duplicates, second.failed) == (1, 0)
    assert len(rows(db_engine)) == 1 and not store.exists(inbox_key)


# ---- drop_memes_without_files ----

def test_a_lost_meme_whose_row_vanishes_during_the_cleanup_does_not_stop_the_others(db_engine, tmp_path):
    class RowVanishesAtTheRecheck(RecordingStore):
        vanishing_key = None

        def exists(self, key):
            if key == self.vanishing_key:
                with Session(db_engine) as session:
                    session.delete(session.exec(select(Meme).where(Meme.storage_key == key)).one())
                    session.commit()
            return super().exists(key)
    store = RowVanishesAtTheRecheck(str(tmp_path / "media"))
    made = library(db_engine, store, "keep.png", "lost1.png", "lost2.png")
    for name in ("lost1.png", "lost2.png"):
        store.delete(made[name][1])
    store.vanishing_key = made["lost1.png"][1]
    expected_removed = [made["lost2.png"][0]]

    removed = drop_memes_without_files(db_engine, store)

    assert removed == len(expected_removed)  # the vanished row is not counted: someone else removed it
    assert [m.id for m in rows(db_engine)] == [made["keep.png"][0]]
