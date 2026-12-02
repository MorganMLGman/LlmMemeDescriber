"""The search index follows every change to the memes table (worker, sync, delete, merge, mkv conversion)."""
import threading
from types import SimpleNamespace

import pytest
from sqlmodel import Session, SQLModel, create_engine

from llm_memedescriber import search
from llm_memedescriber.deduplication import merge_duplicates
from llm_memedescriber.main import App
from llm_memedescriber.models import Meme
from llm_memedescriber.search import FileStorage, add_meme_to_index, search_memes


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


def meme(session, filename, **fields):
    row = Meme(filename=filename, **{"status": "filled", **fields})
    session.add(row)
    session.commit()
    session.refresh(row)
    add_meme_to_index(row)
    return row


class Storage:
    def __init__(self, names=()):
        self.names = list(names)
        self.deleted = []

    def list_files(self, path, recursive=False):
        return [{"name": n, "is_dir": False} for n in self.names]

    def download_file(self, name):
        return b"\x89PNG"

    def delete_file(self, name):
        self.deleted.append(name)

    def transcode_mkv_to_mp4(self, name):
        return b"mp4", name.rsplit(".", 1)[0] + ".mp4"

    def upload_fileobj(self, name, data, overwrite=True):
        pass


class Models:
    def generate_content(self, model, contents, config):
        return SimpleNamespace(content='{"kategoria": "k", "opis": "a zebra on a bike", "keywordy": "a", "tekst": "t"}')


def app_with(tmp_path, names=(), genai=True):
    engine = create_engine(f"sqlite:///{tmp_path / 'db.sqlite'}", connect_args={"check_same_thread": False})
    SQLModel.metadata.create_all(engine)
    settings = SimpleNamespace(webdav_url="http://dav.test", webdav_path="/m", google_genai_model="m",
                               sync_max_records=None, max_generation_attempts=3)
    app = App(settings, Storage(names), genai_client=SimpleNamespace(models=Models()) if genai else None, engine=engine)
    app._compute_phashes = lambda names: None
    return app, engine


def test_a_file_described_by_the_worker_becomes_searchable(tmp_path):
    app, _ = app_with(tmp_path, ["new.png"])

    app._sync_and_process_impl()

    assert indexed() == {"new.png": "a zebra on a bike"}
    assert [hit["filename"] for hit in search_memes("zebra")] == ["new.png"]


def test_new_files_are_indexed_even_before_they_are_described(tmp_path):
    app, _ = app_with(tmp_path, ["waiting.png"], genai=False)

    app._sync_and_process_impl()

    assert list(indexed()) == ["waiting.png"]


def test_a_file_that_disappeared_from_storage_leaves_the_index(tmp_path):
    app, engine = app_with(tmp_path, ["stays.png"], genai=False)
    with Session(engine) as session:
        meme(session, "gone.png")
        meme(session, "stays.png")

    app._sync_and_process_impl()

    assert list(indexed()) == ["stays.png"]


def test_a_removed_file_that_comes_back_is_indexed_again(tmp_path):
    app, engine = app_with(tmp_path, ["back.png"], genai=False)
    with Session(engine) as session:
        row = meme(session, "back.png", status="removed")
        search.remove_meme_from_index(row.id)
    assert indexed() == {}

    app._sync_and_process_impl()

    assert list(indexed()) == ["back.png"]


def test_deleting_a_meme_through_the_api_removes_it_from_the_index(app_client):
    client = app_client()
    with Session(client.app.state.engine) as session:
        meme(session, "doomed.png")
        meme(session, "kept.png")

    assert client.delete("/memes/doomed.png").status_code == 200

    assert list(indexed()) == ["kept.png"]


def test_merging_duplicates_removes_them_and_reindexes_the_primary():
    engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=__import__("sqlalchemy.pool", fromlist=["x"]).StaticPool)
    SQLModel.metadata.create_all(engine)
    storage = Storage()
    with Session(engine) as session:
        meme(session, "keep.png", description="original")
        meme(session, "dup.png", description="from the duplicate")

        assert merge_duplicates(session, storage, "keep.png", ["dup.png"])

    assert storage.deleted == ["dup.png"]
    assert list(indexed()) == ["keep.png"]
    assert "from the duplicate" in indexed()["keep.png"]


def test_converting_an_mkv_replaces_its_index_entry(tmp_path):
    app, engine = app_with(tmp_path, genai=False)
    with Session(engine) as session:
        meme(session, "clip.mkv", description="a clip")

    assert app.transcode_and_replace_mkv("clip.mkv")["success"]

    assert indexed() == {"clip.mp4": "a clip"}


def test_converting_an_mkv_whose_mp4_already_exists_drops_the_mkv_entry(tmp_path):
    app, engine = app_with(tmp_path, genai=False)
    with Session(engine) as session:
        meme(session, "clip.mkv", description="old")
        meme(session, "clip.mp4", description="already here")

    assert app.transcode_and_replace_mkv("clip.mkv")["success"]

    assert indexed() == {"clip.mp4": "already here"}


def test_concurrent_writers_do_not_lose_entries():
    memes = [Meme(id=i, filename=f"m{i}.png", status="filled", description=f"d{i}") for i in range(1, 13)]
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


def test_marking_a_file_unsupported_updates_the_indexed_status(tmp_path):
    app, engine = app_with(tmp_path, genai=False)
    with Session(engine) as session:
        meme(session, "odd.png", status="pending")
    assert _indexed_status("odd.png") == "pending"

    app._update_meme_attempt("odd.png", error="Unsupported MIME type", status="unsupported")

    assert _indexed_status("odd.png") == "unsupported"


def _indexed_status(filename):
    with FileStorage(search.INDEX_DIR).open_index().searcher() as searcher:
        return next(doc["status"] for doc in searcher.documents() if doc["filename"] == filename)


def test_a_batch_of_memes_is_indexed_with_one_writer(tmp_path, monkeypatch):
    writers = []
    real = FileStorage

    class Counting(real):
        def open_index(self, *a, **k):
            ix = super().open_index(*a, **k)
            original = ix.writer
            ix.writer = lambda *a, **k: writers.append(1) or original(*a, **k)
            return ix

    memes = [Meme(id=i, filename=f"m{i}.png", status="filled", description="d") for i in range(1, 41)]
    add_meme_to_index(memes[0])   # creates the index
    monkeypatch.setattr(search, "FileStorage", Counting)

    search.sync_memes_in_index(memes)

    assert len(writers) == 1 and len(indexed()) == 40


def test_a_meme_that_cannot_be_read_is_skipped_not_fatal():
    class Broken:
        @property
        def status(self):
            raise RuntimeError("row was deleted")

    good = Meme(id=1, filename="ok.png", status="filled", description="d")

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

    add_meme_to_index(Meme(id=1, filename="a.png", status="filled"))

    assert cancelled == [True]
