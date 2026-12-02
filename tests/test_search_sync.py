"""The search index follows every change to the memes table (worker, ingest, sync, delete, merge, PATCH, force)."""
import random
import threading
from io import BytesIO
from types import SimpleNamespace

import pytest
from PIL import Image
from sqlmodel import Session

from llm_memedescriber import search
from llm_memedescriber.deduplication import merge_duplicates
from llm_memedescriber.ingest import ingest
from llm_memedescriber.layout import INBOX_PREFIX
from llm_memedescriber.main import App
from llm_memedescriber.models import Meme
from llm_memedescriber.search import FileStorage, add_meme_to_index, search_memes
from tests._helpers import make_meme, meme_id


@pytest.fixture(autouse=True)
def index_dir(tmp_path, monkeypatch):
    monkeypatch.setattr(search, "INDEX_DIR", str(tmp_path / "index"))


def indexed():
    """filename -> stored description of everything in the index."""
    try:
        ix = FileStorage(search.INDEX_DIR).open_index()
    except Exception:
        return {}
    with ix.searcher() as searcher:
        return {doc["filename"]: doc["description"] for doc in searcher.documents()}


def png(seed):
    """A small noise image; different seeds give different bytes, so different memes."""
    rnd = random.Random(seed)
    image = Image.frombytes("RGB", (24, 24), bytes(rnd.randrange(256) for _ in range(24 * 24 * 3)))
    out = BytesIO()
    image.save(out, "PNG")
    return out.getvalue()


def meme(session, store, filename, **fields):
    """A committed and indexed meme row; its file is in the store unless `store` is None (a meme whose file vanished)."""
    row = make_meme(filename, **{"status": "filled", **fields})
    if store is not None:
        store.put(row.storage_key, png(filename))
    session.add(row)
    session.commit()
    session.refresh(row)
    add_meme_to_index(row)
    return row


class Models:
    def generate_content(self, model, contents, config):
        return SimpleNamespace(content='{"kategoria": "k", "opis": "a zebra on a bike", "keywordy": "a", "tekst": "t"}')


def app_with(make_engine, store, inbox=(), genai=True):
    """An App on a fresh database; `inbox` is a list of file names dropped into inbox/ (each with its own image)."""
    engine = make_engine()
    settings = SimpleNamespace(google_genai_model="m", sync_max_records=None, max_generation_attempts=3,
                               inbox_settle_seconds=0)
    for name in inbox:
        store.put(INBOX_PREFIX + name, png(name))
    app = App(settings, store, genai_client=SimpleNamespace(models=Models()) if genai else None, engine=engine)
    return app, engine


def test_a_file_described_by_the_worker_becomes_searchable(make_engine, store):
    app, _ = app_with(make_engine, store, ["new.png"])

    app._sync_and_process_impl()

    assert indexed() == {"new.png": "a zebra on a bike"}
    assert [hit["filename"] for hit in search_memes("zebra")] == ["new.png"]


def test_new_files_are_indexed_even_before_they_are_described(make_engine, store):
    app, _ = app_with(make_engine, store, ["waiting.png"], genai=False)

    app._sync_and_process_impl()

    assert list(indexed()) == ["waiting.png"]


def test_a_file_that_disappeared_from_storage_leaves_the_index(make_engine, store):
    app, engine = app_with(make_engine, store, genai=False)
    with Session(engine) as session:
        meme(session, None, "gone.png")
        meme(session, store, "stays.png")

    app._sync_and_process_impl()

    assert list(indexed()) == ["stays.png"]


def test_a_file_that_disappeared_and_is_uploaded_again_is_indexed_again(make_engine, store):
    app, engine = app_with(make_engine, store, genai=False)
    ingested = ingest(engine, store, png("back"), "back.png")
    other = ingest(engine, store, png("other"), "other.png")  # keeps originals/ non-empty, so the sync trusts the store
    assert ingested.created and other.created
    with Session(engine) as session:
        store.delete(session.get(Meme, ingested.meme_id).storage_key)

    app._sync_and_process_impl()
    assert list(indexed()) == ["other.png"]

    store.put(INBOX_PREFIX + "back.png", png("back"))
    app._sync_and_process_impl()

    assert sorted(indexed()) == ["back.png", "other.png"]


def authorized(client, store):
    client.app.state.app_instance = SimpleNamespace(store=store)
    return client


def test_deleting_a_meme_through_the_api_removes_it_from_the_index(app_client, store):
    client = authorized(app_client(), store)
    with Session(client.app.state.engine) as session:
        meme(session, store, "doomed.png")
        meme(session, store, "kept.png")

    assert client.delete(f"/memes/{meme_id('doomed.png')}").status_code == 200

    assert list(indexed()) == ["kept.png"]


def test_patching_a_meme_updates_its_index_entry(app_client):
    client = app_client()
    with Session(client.app.state.engine) as session:
        meme(session, None, "edit.png", description="before")

    assert client.patch(f"/memes/{meme_id('edit.png')}", json={"description": "after the edit"}).status_code == 200

    assert indexed() == {"edit.png": "after the edit"}


def test_forcing_a_description_updates_the_index_entry(app_client):
    client = app_client()
    with Session(client.app.state.engine) as session:
        meme(session, None, "force.png", status="failed", description="")
    client.app.state.app_instance = SimpleNamespace(
        generate_description=lambda mid: {"kategoria": "k", "opis": "forced zebra", "keywordy": "a", "tekst": "t"})

    assert client.post(f"/memes/{meme_id('force.png')}/force-description").status_code == 200

    assert indexed() == {"force.png": "forced zebra"}


def test_merging_duplicates_removes_them_and_reindexes_the_primary(make_engine, store):
    engine = make_engine()
    with Session(engine) as session:
        meme(session, store, "keep.png", description="original")
        dup = meme(session, store, "dup.png", description="from the duplicate")
        dup_key = dup.storage_key

        assert merge_duplicates(session.get_bind(), store, meme_id("keep.png"), [meme_id("dup.png")])

    assert store.deleted == [dup_key]
    assert list(indexed()) == ["keep.png"]
    assert "from the duplicate" in indexed()["keep.png"]


def test_concurrent_writers_do_not_lose_entries():
    memes = [make_meme(f"m{i}.png", status="filled", description=f"d{i}") for i in range(1, 13)]
    barrier = threading.Barrier(len(memes))

    def write(row):
        barrier.wait()
        add_meme_to_index(row)

    threads = [threading.Thread(target=write, args=(row,)) for row in memes]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert sorted(indexed()) == sorted(f"m{i}.png" for i in range(1, 13))


def test_marking_a_file_unsupported_updates_the_indexed_status(make_engine, store):
    app, engine = app_with(make_engine, store, genai=False)
    with Session(engine) as session:
        meme(session, None, "odd.png", status="pending")
    assert _indexed_status("odd.png") == "pending"

    app._update_meme_attempt(meme_id("odd.png"), error="Unsupported MIME type", status="unsupported")

    assert _indexed_status("odd.png") == "unsupported"


def _indexed_status(filename):
    with FileStorage(search.INDEX_DIR).open_index().searcher() as searcher:
        return next(doc["status"] for doc in searcher.documents() if doc["filename"] == filename)


def test_a_batch_of_memes_is_indexed_with_one_writer(monkeypatch):
    writers = []
    real = FileStorage

    class Counting(real):
        def open_index(self, *a, **k):
            ix = super().open_index(*a, **k)
            original = ix.writer
            ix.writer = lambda *a, **k: writers.append(1) or original(*a, **k)
            return ix

    memes = [make_meme(f"m{i}.png", status="filled", description="d") for i in range(1, 41)]
    add_meme_to_index(memes[0])   # creates the index
    monkeypatch.setattr(search, "FileStorage", Counting)

    search.sync_memes_in_index(memes)

    assert len(writers) == 1 and len(indexed()) == 40


def test_a_meme_that_cannot_be_read_is_skipped_not_fatal():
    class Broken:
        @property
        def status(self):
            raise RuntimeError("row was deleted")

    good = make_meme("ok.png", status="filled", description="d")

    search.sync_memes_in_index([Broken(), good])

    assert list(indexed()) == ["ok.png"]


def test_a_failing_write_cancels_the_writer_so_the_lock_is_released(monkeypatch):
    cancelled = []

    class Writer:
        def delete_by_term(self, *a):
            pass

        def add_document(self, **doc):
            raise RuntimeError("disk full")

        def cancel(self):
            cancelled.append(True)

    class Index:
        def writer(self):
            return Writer()

    class FS:
        def __init__(self, path):
            pass

        def open_index(self):
            return Index()

    monkeypatch.setattr(search, "FileStorage", FS)

    add_meme_to_index(make_meme("a.png", status="filled"))

    assert cancelled == [True]
