"""Worker (`main.App`) paths the other worker test files do not reach: lifecycle, error handling, parsing."""
import logging
import threading
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine
from sqlalchemy.exc import OperationalError, SQLAlchemyError
from sqlmodel import Session, select

from llm_memedescriber import main as main_module
from llm_memedescriber import search
from llm_memedescriber.main import App
from llm_memedescriber.models import Meme
from llm_memedescriber.object_store import StorageError
from tests._helpers import make_image, make_meme

DESCRIPTION = '{"kategoria": "k", "opis": "o", "keywordy": "a", "tekst": "t"}'


@pytest.fixture(autouse=True)
def index_dir(tmp_path, monkeypatch):
    monkeypatch.setattr(search, "INDEX_DIR", str(tmp_path / "index"))


class Models:
    """Stands in for `client.models`: returns `response` or raises `error`."""

    def __init__(self, response=None, error=None):
        self.response, self.error = response, error

    def generate_content(self, model, contents, config):
        if self.error:
            raise self.error
        return self.response


def make_app(engine=None, store=None, client=None, **settings):
    fields = dict(google_genai_model="m", sync_max_records=None, max_generation_attempts=3, inbox_settle_seconds=0)
    return App(SimpleNamespace(**{**fields, **settings}), store or SimpleNamespace(),
               genai_client=client or SimpleNamespace(models=Models()), engine=engine, interval_seconds=0)


def dead_engine():
    """An engine whose every connection attempt fails the way a lost database does."""
    return create_engine("postgresql+psycopg://u:p@127.0.0.1:1/none", connect_args={"connect_timeout": 1})


def add_meme(engine, store, name="a.png", content=True, **fields):
    row = make_meme(name, **fields)
    if content:
        store.put(row.storage_key, make_image(1))
    meme_id = row.id  # read before the commit expires the row
    with Session(engine) as session:
        session.add(row)
        session.commit()
    return meme_id


def meme(engine, meme_id):
    with Session(engine) as session:
        return session.get(Meme, meme_id)


# --- construction and lifecycle ---------------------------------------------------------------------------------

def test_a_client_that_cannot_be_created_leaves_the_app_without_one(monkeypatch):
    def broken(api_key):
        raise ValueError("bad key")
    monkeypatch.setattr(main_module, "get_client", broken)

    app = App(SimpleNamespace(google_genai_api_key="k"), SimpleNamespace(), engine=None)

    assert app.genai_client is None


def test_operation_status_is_reported_and_cleared():
    app = make_app()
    assert app.get_operation_status() == {"operation": None, "progress": {}}

    app.set_operation_status("syncing", {"phase": "x"})
    status = app.get_operation_status()
    status["progress"]["phase"] = "tampered"  # callers get a copy

    assert app.get_operation_status() == {"operation": "syncing", "progress": {"phase": "x"}}
    app.clear_operation_status()
    assert app.get_operation_status() == {"operation": None, "progress": {}}


def test_starting_twice_keeps_the_one_worker_thread():
    app = make_app()
    app.sync_and_process = lambda: {"added": 0, "removed": 0, "unfilled": 0}
    app.interval_seconds = 3600
    app.start()
    try:
        first = app.worker_thread
        app.start()
        assert app.worker_thread is first
    finally:
        app.stop()


def test_stop_is_idempotent_and_works_without_a_worker(caplog):
    app = make_app()
    caplog.set_level(logging.DEBUG, logger="llm_memedescriber.main")

    app.stop()
    app.stop()

    assert app.stop_event.is_set()
    assert caplog.text.count("Stopping App worker") == 1
    assert "stop() already called" in caplog.text


def test_stop_warns_when_the_worker_does_not_exit_in_time(caplog):
    class StuckThread:
        def is_alive(self):
            return True

        def join(self, timeout):
            self.timeout = timeout
    app = make_app()
    app.worker_thread = StuckThread()

    app.stop()

    assert app.worker_thread.timeout == 10
    assert "did not exit within timeout" in caplog.text


def test_run_blocks_until_stopped_then_stops_the_worker():
    app = make_app()
    cycle = threading.Event()

    def sync():
        cycle.set()
        return {"added": 0, "removed": 0, "unfilled": 0}
    app.sync_and_process = sync
    app.interval_seconds = 3600
    runner = threading.Thread(target=app.run)
    runner.start()
    try:
        assert cycle.wait(5)
        assert runner.is_alive()  # run() does not return on its own
    finally:
        app.stop_event.set()
        runner.join(5)

    assert not runner.is_alive()
    assert not app.worker_thread.is_alive()


def test_main_builds_the_store_and_engine_and_runs_the_app(monkeypatch, caplog):
    settings = SimpleNamespace(logging_level="INFO", timezone="UTC")
    store = SimpleNamespace(checked=False)
    store.check = lambda: setattr(store, "checked", True)
    ran = []

    class RecordingApp(App):
        def run(self):
            ran.append(self)

    monkeypatch.setattr(main_module, "load_settings", lambda: settings)
    monkeypatch.setattr(main_module, "configure_logging", lambda s: None)
    monkeypatch.setattr(main_module, "build_object_store", lambda s: store)
    monkeypatch.setattr(main_module, "init_db", lambda: "ENGINE")
    monkeypatch.setattr(main_module, "App", RecordingApp)
    caplog.set_level(logging.INFO)

    main_module.main()

    assert store.checked
    assert len(ran) == 1 and ran[0].store is store and ran[0].settings is settings and ran[0].engine == "ENGINE"
    assert "Settings loaded" in caplog.text


def test_main_does_not_start_when_the_store_check_fails(monkeypatch):
    def failing_check():
        raise StorageError("bucket missing")
    started = []
    monkeypatch.setattr(main_module, "load_settings", lambda: SimpleNamespace())
    monkeypatch.setattr(main_module, "configure_logging", lambda s: None)
    monkeypatch.setattr(main_module, "build_object_store", lambda s: SimpleNamespace(check=failing_check))
    monkeypatch.setattr(main_module, "init_db", lambda: started.append("db"))

    with pytest.raises(StorageError):
        main_module.main()

    assert started == []


# --- the worker loop ---------------------------------------------------------------------------------------------

def run_worker_over(app, outcomes):
    """Run `_worker` in this thread; each cycle yields the next outcome (a dict or an exception) and the last one stops it."""
    queue = list(outcomes)

    def sync():
        outcome = queue.pop(0)
        if not queue:
            app.stop_event.set()
        if isinstance(outcome, Exception):
            raise outcome
        return outcome
    app.sync_and_process = sync
    app._worker()


def test_worker_does_not_run_a_cycle_when_already_stopped():
    app = make_app()
    app.stop_event.set()
    app.sync_and_process = lambda: pytest.fail("a stopped worker must not sync")

    app._worker()


def test_worker_logs_what_was_generated(caplog):
    app = make_app()
    caplog.set_level(logging.INFO, logger="llm_memedescriber.main")

    run_worker_over(app, [{"added": 0, "removed": 0, "unfilled": 2, "saved": 1, "failed": 1, "unsupported": 0}])

    assert "Generated: saved=1, failed=1, unsupported=0" in caplog.text


@pytest.mark.parametrize("error", [TimeoutError("slow"), ConnectionError("reset")])
def test_worker_survives_a_storage_timeout_and_runs_the_next_cycle(error, caplog):
    app = make_app()
    summary = {"added": 0, "removed": 0, "unfilled": 0}

    run_worker_over(app, [error, summary])

    assert "will retry on next cycle" in caplog.text
    assert app.stop_event.is_set()  # the second cycle ran too


def test_worker_survives_an_unexpected_error(caplog):
    app = make_app()

    run_worker_over(app, [ValueError("boom"), {"added": 0, "removed": 0, "unfilled": 0}])

    assert "Worker error" in caplog.text


# --- per-meme bookkeeping ------------------------------------------------------------------------------------------

def test_updating_the_attempt_of_a_missing_meme_does_nothing(db_engine):
    app = make_app(db_engine)

    app._update_meme_attempt("0" * 64, error="x")

    with Session(db_engine) as session:
        assert session.exec(select(Meme)).all() == []


def test_an_attempt_without_an_error_keeps_the_previous_error(db_engine, store):
    meme_id = add_meme(db_engine, store, last_error="old", status="pending")
    app = make_app(db_engine, store)

    app._update_meme_attempt(meme_id, error=None, count_attempt=False)

    row = meme(db_engine, meme_id)
    assert row.last_error == "old" and row.attempts == 0 and row.status == "pending"
    assert row.last_attempt_at is not None


def test_an_empty_error_clears_the_previous_error(db_engine, store):
    meme_id = add_meme(db_engine, store, last_error="old", status="pending")

    make_app(db_engine, store)._update_meme_attempt(meme_id, error="")

    assert meme(db_engine, meme_id).last_error == ""


def test_a_database_failure_while_recording_an_attempt_is_logged_not_raised(caplog):
    make_app(dead_engine())._update_meme_attempt("0" * 64, error="x")

    assert "Failed to update meme attempt" in caplog.text


def test_unreadable_undescribed_list_is_empty_when_the_database_is_down(caplog):
    assert make_app(dead_engine())._load_unfilled() == []
    assert "Failed to load the undescribed memes" in caplog.text


# --- describing one meme -----------------------------------------------------------------------------------------

def test_describing_an_unknown_meme_returns_nothing(db_engine, caplog):
    assert make_app(db_engine).generate_description("f" * 64) == {}
    assert "no such meme" in caplog.text


def test_a_file_missing_from_the_store_counts_as_a_failed_attempt(db_engine, store):
    meme_id = add_meme(db_engine, store, content=False, status="pending")
    app = make_app(db_engine, store)

    assert app.generate_description(meme_id) == {}

    row = meme(db_engine, meme_id)
    assert row.attempts == 1 and row.last_error
    assert row.status == "pending"


def test_an_unsupported_mime_type_marks_the_meme_and_is_not_retried(db_engine, store):
    meme_id = add_meme(db_engine, store, status="pending")
    models = Models(error=ValueError("400 Unsupported MIME type: image/png"))
    app = make_app(db_engine, store, SimpleNamespace(models=models))

    assert app.generate_description(meme_id) == {}

    row = meme(db_engine, meme_id)
    assert row.status == "unsupported" and row.attempts == 1 and "Unsupported MIME type" in row.last_error


def test_a_failing_request_counts_as_an_attempt_and_leaves_the_status(db_engine, store):
    meme_id = add_meme(db_engine, store, status="pending")
    app = make_app(db_engine, store, SimpleNamespace(models=Models(error=ValueError("500 backend error"))))

    assert app.generate_description(meme_id) == {}

    row = meme(db_engine, meme_id)
    assert row.status == "pending" and row.attempts == 1 and row.last_error == "500 backend error"


def test_without_a_genai_client_nothing_is_generated(db_engine, store):
    meme_id = add_meme(db_engine, store, status="pending")
    app = make_app(db_engine, store)
    app.genai_client = None

    assert app.generate_description(meme_id) == {}
    assert meme(db_engine, meme_id).attempts == 0


def test_a_description_for_a_meme_deleted_meanwhile_is_dropped_quietly(db_engine, store):
    app = make_app(db_engine, store)
    app.generate_description = lambda meme_id: {"opis": "o"}

    result = app._process_single_meme("f" * 64)

    assert result == {"gone": True}  # neither saved nor failed
    with Session(db_engine) as session:
        assert session.exec(select(Meme)).all() == []


def test_a_description_that_cannot_be_saved_is_a_failure(db_engine, store, monkeypatch, caplog):
    app = make_app(db_engine, store)
    app.generate_description = lambda meme_id: {"opis": "o"}

    def lost_connection(engine):
        raise OperationalError("UPDATE meme", {}, Exception("server closed the connection"))
    monkeypatch.setattr(main_module, "session_scope", lost_connection)

    assert app._process_single_meme("a" * 64) == {"failed": True}
    assert "after retries" in caplog.text


def test_an_error_while_describing_is_a_failure(db_engine, store):
    app = make_app(db_engine, store)

    def boom(meme_id):
        raise OSError("disk")
    app.generate_description = boom

    assert app._process_single_meme("a" * 64) == {"failed": True}


# --- the generation batch ------------------------------------------------------------------------------------------

def test_a_stop_request_aborts_the_batch_before_any_meme_is_described(db_engine):
    app = make_app(db_engine)
    app._process_single_meme = lambda meme_id: pytest.fail("stopped batch must not describe")
    app.stop_event.set()

    result = app._generate_descriptions([("a" * 64, "pending", 0), ("b" * 64, "pending", 0)])

    assert result == (0, 0, 0, 0, False)


def test_a_worker_that_raises_is_counted_as_failed_and_the_batch_goes_on():
    app = make_app()

    def process(meme_id):
        if meme_id == "a" * 64:
            raise OSError("boom")
        return {"saved": True}
    app._process_single_meme = process

    saved, failed, *_ = app._generate_descriptions([("a" * 64, "pending", 0), ("b" * 64, "pending", 0)])

    assert (saved, failed) == (1, 1)


def test_a_meme_deleted_while_being_described_counts_as_neither_saved_nor_failed():
    app = make_app()
    app._process_single_meme = lambda meme_id: {"gone": True} if meme_id == "a" * 64 else {"saved": True}

    saved, failed, *_ = app._generate_descriptions([("a" * 64, "pending", 0), ("b" * 64, "pending", 0)])

    assert (saved, failed) == (1, 0)


def test_rate_limiting_ends_the_batch_and_is_reported():
    app = make_app()
    app._process_single_meme = lambda meme_id: {"rate_limited": True}

    saved, failed, unsupported, exhausted, rate_limited = app._generate_descriptions([("a" * 64, "pending", 0)])

    assert (saved, failed, rate_limited) == (0, 1, True)


def test_a_failed_description_is_counted_as_failed():
    app = make_app()
    app._process_single_meme = lambda meme_id: {"failed": True}

    assert app._generate_descriptions([("a" * 64, "pending", 0)])[:2] == (0, 1)


# --- steps after the batch: failures are logged, the cycle goes on ----------------------------------------------

def test_a_failing_duplicate_refresh_does_not_stop_the_cycle(db_engine, monkeypatch, caplog):
    def failing(session):
        raise SQLAlchemyError("deadlock")
    monkeypatch.setattr(main_module, "rebuild_duplicate_groups", failing)

    make_app(db_engine)._refresh_duplicate_groups()

    assert "Failed to run deduplication analysis" in caplog.text


def test_a_failing_preview_cleanup_does_not_stop_the_cycle(db_engine, monkeypatch, caplog):
    def failing(engine, store):
        raise StorageError("listing failed")
    monkeypatch.setattr(main_module, "delete_orphan_previews", failing)

    make_app(db_engine)._cleanup_orphaned_previews()

    assert "Failed to cleanup orphaned previews" in caplog.text


def test_cleaning_orphaned_previews_reports_how_many_were_removed(db_engine, store, caplog):
    store.put("previews/" + "e" * 64 + "_400.jpg", b"jpeg")
    caplog.set_level(logging.INFO, logger="llm_memedescriber.main")

    make_app(db_engine, store)._cleanup_orphaned_previews()

    assert "Cleaned up 1 orphaned preview" in caplog.text
    assert not store.exists("previews/" + "e" * 64 + "_400.jpg")


# --- media type detection ------------------------------------------------------------------------------------------

@pytest.mark.parametrize("name, mime, resolution", [
    ("a.JPG", "image/jpeg", "HIGH"),
    ("a.jpeg", "image/jpeg", "HIGH"),
    ("a.png", "image/png", "HIGH"),
    ("a.mp4", "video/mp4", "MEDIUM"),
    ("a.webm", "video/webm", "MEDIUM"),
    ("a.txt", "application/octet-stream", "HIGH"),
    ("noextension", "application/octet-stream", "HIGH"),
])
def test_detect_media(name, mime, resolution):
    detected_mime, detected_resolution = App._detect_media(name)

    assert detected_mime == mime
    assert detected_resolution.name == f"MEDIA_RESOLUTION_{resolution}"


# --- JSON extraction -----------------------------------------------------------------------------------------------

@pytest.mark.parametrize("text, expected", [
    ('```json\n{"a": 1}\n```', {"a": 1}),
    ('```JSON {"a": 2} ```', {"a": 2}),
    ('Here: ```\n{"a": 3}\n```', {"a": 3}),
    ('Sure! {"a": 4} Enjoy', {"a": 4}),
    ('{"a": [1, 2,], "b": 5,}', {"a": [1, 2], "b": 5}),  # trailing commas are repaired
    ('no json here', None),
    ('', None),
    ('{not json at all}', None),
    ('[1, 2, 3]', None),
])
def test_extract_json_from_text(text, expected):
    assert App._extract_json_from_text(text) == expected


# --- response text candidates --------------------------------------------------------------------------------------

class Text:
    def __init__(self, text):
        self.text = text


@pytest.mark.parametrize("response, expected", [
    (SimpleNamespace(outputs=[SimpleNamespace(content=["s", {"text": "d"}, Text("o"), {"text": ""}, {}])]),
     ["s", "d", "o"]),
    (SimpleNamespace(output=[SimpleNamespace(content=["s", {"text": "d"}, Text("o")])]), ["s", "d", "o"]),
    (SimpleNamespace(output=[SimpleNamespace(content=None)]), []),
    (SimpleNamespace(outputs=[SimpleNamespace(content=None)]), []),
    (SimpleNamespace(outputs=[SimpleNamespace(content=[5])]), []),
    (SimpleNamespace(output=[SimpleNamespace(content=[5])]), []),
    (SimpleNamespace(content="plain"), ["plain"]),
    (SimpleNamespace(content=["s", {"text": "d"}, {"text": ""}, 5]), ["s", "d"]),
    (SimpleNamespace(content=5), []),
    (SimpleNamespace(outputs=[], output=[], content=""), []),
])
def test_text_candidates_come_from_every_known_response_shape(response, expected):
    candidates = App._text_candidates_from_response(response)

    assert candidates[:-1] == expected
    assert candidates[-1] == str(response)  # the raw response is always the last resort


def test_text_candidates_survive_a_response_that_breaks_while_read():
    class Broken:
        @property
        def outputs(self):
            raise RuntimeError("gone")  # hasattr() would swallow an AttributeError

    broken = Broken()

    assert App._text_candidates_from_response(broken) == [str(broken)]


# --- end to end with the batch: rate limiting seen through generate_description ----------------------------------

def test_empty_text_candidates_are_skipped_when_looking_for_the_description(db_engine, store):
    meme_id = add_meme(db_engine, store, status="pending")
    response = SimpleNamespace(content=["", DESCRIPTION])
    app = make_app(db_engine, store, SimpleNamespace(models=Models(response)))

    assert app.generate_description(meme_id)["opis"] == "o"


def test_a_generated_description_is_saved_on_the_meme(db_engine, store):
    meme_id = add_meme(db_engine, store, status="pending")
    app = make_app(db_engine, store, SimpleNamespace(models=Models(SimpleNamespace(content=DESCRIPTION))))

    result = app._process_single_meme(meme_id)

    assert result["saved"] is True
    row = meme(db_engine, meme_id)
    assert row.status == "filled" and row.attempts == 0
