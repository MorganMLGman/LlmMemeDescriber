"""MAX_GENERATION_ATTEMPTS: the worker stops retrying a failing file; rate limiting never counts as an attempt."""
from types import SimpleNamespace

from sqlmodel import Session, SQLModel, create_engine, select

from llm_memedescriber.main import App
from llm_memedescriber.models import Meme


class FailingModels:
    def __init__(self, message):
        self.message = message
        self.calls = 0

    def generate_content(self, model, contents, config):
        self.calls += 1
        raise RuntimeError(self.message)


def _app(tmp_path, message, max_attempts=3):
    engine = create_engine(f"sqlite:///{tmp_path / 'db.sqlite'}", connect_args={"check_same_thread": False})
    SQLModel.metadata.create_all(engine)
    models = FailingModels(message)
    settings = SimpleNamespace(webdav_url="http://dav.test", webdav_path="/m", google_genai_model="m",
                               sync_max_records=None, max_generation_attempts=max_attempts)
    storage = SimpleNamespace(list_files=lambda path, recursive=False: [{"name": "a.png", "is_dir": False}],
                              download_file=lambda name: b"\x89PNG")
    app = App(settings, storage, genai_client=SimpleNamespace(models=models), engine=engine)
    app._compute_phashes = lambda names: None
    return app, engine, models


def _meme(engine):
    with Session(engine) as session:
        return session.exec(select(Meme)).one()


def test_worker_gives_up_after_max_attempts(tmp_path):
    app, engine, models = _app(tmp_path, "boom")

    results = [app._sync_and_process_impl() for _ in range(5)]

    assert models.calls == 3
    assert _meme(engine).attempts == 3
    assert [r["failed"] for r in results] == [1, 1, 1, 0, 0]
    assert [r["exhausted"] for r in results] == [0, 0, 0, 1, 1]


def test_a_forced_retry_resets_the_budget(tmp_path):
    app, engine, models = _app(tmp_path, "boom", max_attempts=1)
    app._sync_and_process_impl()
    assert app._sync_and_process_impl()["exhausted"] == 1

    with Session(engine) as session:  # what POST /memes/{filename}/force-description does first
        meme = session.exec(select(Meme)).one()
        meme.attempts, meme.last_error, meme.status = 0, None, "pending"
        session.add(meme)
        session.commit()

    assert app._sync_and_process_impl()["failed"] == 1
    assert models.calls == 2


def test_rate_limiting_does_not_use_up_attempts(tmp_path):
    app, engine, models = _app(tmp_path, "429 Too Many Requests (rate limit)")

    for _ in range(6):
        app._sync_and_process_impl()

    meme = _meme(engine)
    assert models.calls == 6
    assert meme.attempts == 0 and meme.last_error and "429" in meme.last_error


def test_empty_json_object_is_a_failed_attempt_not_a_success(tmp_path):
    app, engine, _ = _app(tmp_path, "unused")
    app.genai_client = SimpleNamespace(models=SimpleNamespace(generate_content=lambda **kw: SimpleNamespace(content="{}")))
    app._sync_and_process_impl()

    meme = _meme(engine)
    assert meme.last_error == "no_json_extracted" and meme.attempts == 1 and meme.status == "pending"


def test_overlapping_sync_returns_the_same_keys_as_a_real_one(tmp_path):
    app, _, _ = _app(tmp_path, "boom")
    real = set(app._sync_and_process_impl())
    app._sync_lock.acquire()

    assert set(app.sync_and_process()) == real


class MkvStorage:
    def __init__(self):
        self.transcoded = []
        self.deleted = []

    def list_files(self, path, recursive=False):
        return [{"name": n, "is_dir": False} for n in ("failing.mkv", "exhausted.mkv", "unsupported.mkv", "described.mkv")]

    def download_file(self, name):
        return b"x"

    def transcode_mkv_to_mp4(self, name):
        self.transcoded.append(name)
        return b"mp4", name.rsplit(".", 1)[0] + ".mp4"

    def upload_fileobj(self, name, data, overwrite=True):
        pass

    def delete_file(self, name):
        self.deleted.append(name)


def _mkv_app(tmp_path):
    app, engine, _ = _app(tmp_path, "boom")
    app.storage = MkvStorage()
    with Session(engine) as session:
        session.add(Meme(filename="failing.mkv", status="pending", attempts=1, last_error="x"))
        session.add(Meme(filename="exhausted.mkv", status="pending", attempts=3, last_error="x"))
        session.add(Meme(filename="unsupported.mkv", status="unsupported", attempts=1))
        session.add(Meme(filename="gone.mkv", status="removed"))
        session.add(Meme(filename="described.mkv", status="filled", attempts=5, description="d"))
        session.commit()
    return app, engine


def test_bulk_transcoding_only_touches_described_files(tmp_path):
    app, engine = _mkv_app(tmp_path)

    result = app.transcode_existing_mkvs()

    assert app.storage.transcoded == ["described.mkv"]   # undescribed ones go through _process_single_meme
    assert result["transcoded"] == 1


def test_a_failing_mkv_uses_one_attempt_per_sync_cycle(tmp_path):
    app, engine = _mkv_app(tmp_path)
    app.storage.transcode_mkv_to_mp4 = lambda name: (_ for _ in ()).throw(IOError("ffmpeg failed"))

    app.sync_and_process()

    with Session(engine) as session:
        assert session.exec(select(Meme).where(Meme.filename == "failing.mkv")).one().attempts == 2   # 1 before + this cycle; it used to be 3


def test_a_transcoded_file_starts_afresh_unless_it_is_already_described(tmp_path):
    app, engine = _mkv_app(tmp_path)
    assert app.transcode_and_replace_mkv("failing.mkv")["success"]
    assert app.transcode_and_replace_mkv("described.mkv")["success"]

    with Session(engine) as session:
        rows = {m.filename: m for m in session.exec(select(Meme)).all()}
    failing, described = rows["failing.mp4"], rows["described.mp4"]
    assert (failing.status, failing.attempts, failing.last_error) == ("pending", 0, None)
    assert (described.status, described.attempts, described.description) == ("filled", 5, "d")


def test_transcoding_an_unsupported_mkv_row_gives_a_pending_mp4(tmp_path):
    app, engine = _mkv_app(tmp_path)
    assert app.transcode_and_replace_mkv("unsupported.mkv")["success"]

    with Session(engine) as session:
        meme = session.exec(select(Meme).where(Meme.filename == "unsupported.mp4")).one()
    assert (meme.status, meme.attempts) == ("pending", 0)


def test_a_successful_description_does_not_use_up_an_attempt(tmp_path):
    app, engine, _ = _app(tmp_path, "unused")
    app.genai_client = SimpleNamespace(models=SimpleNamespace(generate_content=lambda **kw: SimpleNamespace(
        content='{"kategoria": "k", "opis": "o", "keywordy": "a", "tekst": "t"}')))
    with Session(engine) as session:
        session.add(Meme(filename="a.png", status="pending", attempts=2, last_error="old"))
        session.commit()

    app._sync_and_process_impl()

    meme = _meme(engine)
    assert (meme.status, meme.attempts, meme.last_error) == ("filled", 2, "")


def test_exclusive_conversion_refuses_while_a_sync_is_running_and_releases_the_lock(tmp_path):
    app, engine = _mkv_app(tmp_path)
    app._sync_lock.acquire()
    busy = app.transcode_mkv_exclusively("failing.mkv")
    app._sync_lock.release()

    assert busy["success"] is False and busy["busy"] is True and app.storage.transcoded == []
    assert app.transcode_mkv_exclusively("failing.mkv")["success"] is True
    assert app._sync_lock.acquire(blocking=False)   # released again after the conversion


def test_exclusive_conversion_releases_the_lock_when_the_conversion_raises(tmp_path):
    app, engine = _mkv_app(tmp_path)
    app.transcode_and_replace_mkv = lambda name: (_ for _ in ()).throw(RuntimeError("boom"))

    try:
        app.transcode_mkv_exclusively("failing.mkv")
    except RuntimeError:
        pass

    assert app._sync_lock.acquire(blocking=False)
