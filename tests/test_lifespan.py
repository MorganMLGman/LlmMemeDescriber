"""Application startup and shutdown (`lifespan.py`) against a real Postgres, a local store and a real certificate."""
import asyncio
import datetime
import logging
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from redis.exceptions import RedisError
from sqlalchemy import create_engine
from sqlmodel import Session, select

from llm_memedescriber import config, lifespan as lifespan_module, search
from llm_memedescriber.db import create_db_engine
from llm_memedescriber.layout import preview_key
from llm_memedescriber.lifespan import (_backfill_phashes, _delete_expired_tokens, _log_auth_mode, _log_sync_limit,
                                        _step, cleanup_sessions_periodically, lifespan)
from llm_memedescriber.models import FileShareToken, Meme, UserToken
from llm_memedescriber.object_store import LocalObjectStore
from tests._helpers import create_test_cert, make_image, make_meme, restore_logging, snapshot_logging


@pytest.fixture
def startup_env(monkeypatch, tmp_path, make_database):
    """Environment for a real startup: fresh database, local media directory, user-provided certificate, public mode."""
    cert, key = create_test_cert(str(tmp_path / "cert.pem"), str(tmp_path / "key.pem"))
    database_url = make_database()
    for name in ("BASIC_AUTH", "OIDC_ENABLED", "GOOGLE_GENAI_API_KEY", "SYNC_MAX_RECORDS", "REDIS_URL"):
        monkeypatch.delenv(name, raising=False)
    for name, value in {"PUBLIC_MODE": "true", "DATABASE_URL": database_url, "STORAGE_BACKEND": "local",
                        "MEDIA_DIR": str(tmp_path / "media"), "SSL_CERT_FILE": cert, "SSL_KEY_FILE": key,
                        "AUTO_START_WORKER": "true", "RUN_INTERVAL": "1h", "LOGGING_LEVEL": "INFO"}.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(config, "_settings_cache", None)
    monkeypatch.setattr(search, "INDEX_DIR", str(tmp_path / "index"))
    monkeypatch.setattr(lifespan_module, "initialize_gpu_detection", lambda: None)  # probes ffmpeg encoders
    snapshot = snapshot_logging()
    yield SimpleNamespace(database_url=database_url, media=str(tmp_path / "media"))
    restore_logging(snapshot)


def run_lifespan(during=None):
    """Enter and leave the lifespan of a fresh app; `during(app)` (sync or async) runs while it is up."""
    app = FastAPI()

    async def go():
        async with lifespan(app):
            if during:
                result = during(app)
                if asyncio.iscoroutine(result):
                    await result
    try:
        asyncio.run(go())
    finally:
        engine = getattr(app.state, "engine", None)
        if engine is not None:
            engine.dispose()
    return app


def seed(database_url, media, *memes_with_content):
    """Insert memes into the database and their bytes into the store; `None` content means the file is missing."""
    engine = create_db_engine(database_url)
    store = LocalObjectStore(media)
    with Session(engine, expire_on_commit=False) as session:  # the caller reads row.id afterwards
        for row, content in memes_with_content:
            if content is not None:
                store.put(row.storage_key, content)
            session.add(row)
        session.commit()
    engine.dispose()


# --- startup -------------------------------------------------------------------------------------------------------

def test_startup_wires_the_app_runs_maintenance_and_shutdown_stops_everything(startup_env):
    row = make_meme("a.png", status="filled", phash=None)
    seed(startup_env.database_url, startup_env.media, (row, make_image(3)))
    seen = {}

    def during(app):
        seen["worker_alive"] = app.state.app_instance.worker_thread.is_alive()
        seen["interval"] = app.state.app_instance.interval_seconds
        seen["cleanup_running"] = not app.state.cleanup_task.done()
        seen["client"] = app.state.app_instance.genai_client

    app = run_lifespan(during)

    assert seen == {"worker_alive": True, "interval": 3600, "cleanup_running": True, "client": None}
    assert not app.state.app_instance.worker_thread.is_alive()
    assert app.state.cleanup_task.cancelled()
    assert LocalObjectStore(startup_env.media).exists(preview_key(row.id, 400))  # pre-generated at startup
    engine = create_db_engine(startup_env.database_url)
    with Session(engine) as session:
        assert session.get(Meme, row.id).phash  # backfilled at startup
    engine.dispose()


def test_startup_without_the_auto_started_worker_starts_no_background_work(startup_env, monkeypatch):
    monkeypatch.setenv("AUTO_START_WORKER", "false")
    seen = {}

    def during(app):
        seen["worker"] = app.state.app_instance.worker_thread
        seen["cleanup"] = hasattr(app.state, "cleanup_task")

    app = run_lifespan(during)

    assert seen == {"worker": None, "cleanup": False}
    assert app.state.app_instance.stop_event.is_set()  # shutdown still stops the (idle) app


def test_a_configured_api_key_gives_the_worker_a_client(startup_env, monkeypatch):
    monkeypatch.setenv("AUTO_START_WORKER", "false")
    monkeypatch.setenv("GOOGLE_GENAI_API_KEY", "secret-key")
    client = object()
    monkeypatch.setattr(lifespan_module, "get_client", lambda key: client if key == "secret-key" else None)

    app = run_lifespan()

    assert app.state.app_instance.genai_client is client


def test_a_failing_gpu_probe_does_not_stop_the_startup(startup_env, monkeypatch, caplog):
    monkeypatch.setenv("AUTO_START_WORKER", "false")

    def probe():
        raise OSError("ffmpeg missing")
    monkeypatch.setattr(lifespan_module, "initialize_gpu_detection", probe)

    app = run_lifespan()

    assert "GPU detection failed" in caplog.text
    assert app.state.app_instance is not None


def test_an_unusable_run_interval_falls_back_to_a_minute(startup_env, monkeypatch, caplog):
    monkeypatch.setenv("AUTO_START_WORKER", "false")

    def refuse(interval):
        raise ValueError("bad interval")
    monkeypatch.setattr(lifespan_module, "parse_interval", refuse)

    app = run_lifespan()

    assert app.state.app_instance.interval_seconds == 60
    assert "Invalid run_interval" in caplog.text


def test_a_certificate_without_its_key_stops_the_startup(startup_env, monkeypatch, caplog):
    monkeypatch.delenv("SSL_KEY_FILE")

    with pytest.raises(ValueError):
        run_lifespan()

    assert "Failed to initialize SSL certificates" in caplog.text


def test_an_unusable_store_stops_the_startup_before_any_work(startup_env, monkeypatch, tmp_path):
    blocker = tmp_path / "not-a-directory"
    blocker.write_text("x")
    monkeypatch.setenv("MEDIA_DIR", str(blocker))

    with pytest.raises(OSError):
        run_lifespan()


def test_a_failing_startup_step_is_logged_and_the_worker_still_starts(startup_env, monkeypatch, caplog):
    def broken(engine):
        raise OSError("index directory is read-only")
    monkeypatch.setattr(lifespan_module, "rebuild_index", broken)
    seen = {}

    app = run_lifespan(lambda app: seen.update(alive=app.state.app_instance.worker_thread.is_alive()))

    assert seen == {"alive": True}
    assert "Failed: Building Whoosh search index" in caplog.text
    assert not app.state.app_instance.worker_thread.is_alive()


def test_an_error_while_stopping_the_app_is_logged_and_shutdown_completes(startup_env, monkeypatch, caplog):
    monkeypatch.setenv("AUTO_START_WORKER", "false")

    def failing_stop():
        raise RuntimeError("stuck")

    run_lifespan(lambda app: setattr(app.state.app_instance, "stop", failing_stop))

    assert "Error stopping app instance" in caplog.text
    assert "Shutdown event completed" in caplog.text


# --- one-line startup logging ----------------------------------------------------------------------------------------

@pytest.mark.parametrize("settings, expected", [
    (dict(public_mode=True, oidc_enabled=False), "PUBLIC_MODE enabled"),
    (dict(public_mode=False, oidc_enabled=True), "OIDC authentication enabled"),
])
def test_the_auth_mode_is_logged(settings, expected, caplog):
    caplog.set_level(logging.INFO, logger=lifespan_module.logger.name)

    _log_auth_mode(SimpleNamespace(**settings))

    assert expected in caplog.text


def test_basic_auth_mode_logs_nothing(caplog):
    caplog.set_level(logging.INFO, logger=lifespan_module.logger.name)

    _log_auth_mode(SimpleNamespace(public_mode=False, oidc_enabled=False))

    assert caplog.text == ""


@pytest.mark.parametrize("limit, logged", [(5, True), (0, False), (None, False)])
def test_the_sync_limit_is_logged_only_when_set(limit, logged, caplog):
    caplog.set_level(logging.INFO, logger=lifespan_module.logger.name)

    _log_sync_limit(SimpleNamespace(sync_max_records=limit))

    assert ("SYNC_MAX_RECORDS=5" in caplog.text) is logged


# --- one startup step ------------------------------------------------------------------------------------------------

def test_a_step_runs_a_plain_function_with_its_arguments():
    calls = []

    asyncio.run(_step("plain", lambda a, b: calls.append((a, b)), 1, 2))

    assert calls == [(1, 2)]


def test_a_step_awaits_a_coroutine_function():
    calls = []

    async def work():
        await asyncio.sleep(0)
        calls.append("done")

    asyncio.run(_step("async", work))

    assert calls == ["done"]


@pytest.mark.parametrize("fails", ["sync", "async"])
def test_a_failing_step_is_logged_and_swallowed(fails, caplog):
    def sync_work():
        raise OSError("boom")

    async def async_work():
        raise OSError("boom")

    asyncio.run(_step("the step", sync_work if fails == "sync" else async_work))

    assert "Failed: the step" in caplog.text


# --- perceptual hash backfill ------------------------------------------------------------------------------------------

def _engine_with(make_engine, store, rows):
    engine = make_engine()
    with Session(engine, expire_on_commit=False) as session:  # the caller reads row.id afterwards
        for row, content in rows:
            if content is not None:
                store.put(row.storage_key, content)
            session.add(row)
        session.commit()
    return engine


def phash_of_meme(engine, meme_id):
    with Session(engine) as session:
        return session.get(Meme, meme_id).phash


def test_backfill_with_nothing_to_do_says_so(make_engine, store, caplog):
    caplog.set_level(logging.INFO, logger=lifespan_module.logger.name)
    engine = _engine_with(make_engine, store, [(make_meme("a.png", phash="ab" * 8), None)])

    _backfill_phashes(engine, store)

    assert "All memes already have perceptual hashes" in caplog.text


def test_backfill_hashes_memes_that_have_none(make_engine, store, caplog):
    caplog.set_level(logging.INFO, logger=lifespan_module.logger.name)
    good, other = make_meme("a.png"), make_meme("b.png")
    engine = _engine_with(make_engine, store, [(good, make_image(1)), (other, make_image(2))])

    _backfill_phashes(engine, store)

    assert phash_of_meme(engine, good.id) and phash_of_meme(engine, other.id)
    assert "2/2 successful, 0 failed" in caplog.text
    assert "More than 50%" not in caplog.text


def test_backfill_exactly_half_failed_does_not_warn(make_engine, store, caplog):
    caplog.set_level(logging.INFO, logger=lifespan_module.logger.name)
    good, missing = make_meme("a.png"), make_meme("b.png")
    engine = _engine_with(make_engine, store, [(good, make_image(1)), (missing, None)])

    _backfill_phashes(engine, store)

    assert phash_of_meme(engine, good.id) and phash_of_meme(engine, missing.id) is None
    assert "1/2 successful, 1 failed" in caplog.text
    assert "More than 50%" not in caplog.text


def test_backfill_warns_when_more_than_half_failed(make_engine, store, caplog):
    good, gone, garbage = make_meme("a.png"), make_meme("b.png"), make_meme("c.png")
    engine = _engine_with(make_engine, store, [(good, make_image(1)), (gone, None), (garbage, b"not an image")])

    _backfill_phashes(engine, store)

    assert phash_of_meme(engine, good.id) and phash_of_meme(engine, garbage.id) is None
    assert "More than 50% memes failed phash calculation" in caplog.text


# --- token cleanup ------------------------------------------------------------------------------------------------

NOW = datetime.datetime.now(datetime.timezone.utc)


def seed_tokens(engine, store):
    """Two expired and one live share link, a long-revoked, a recently revoked and a live API token."""
    meme = make_meme("a.png")
    with Session(engine) as session:
        session.add(meme)
        session.commit()
        session.add_all([
            FileShareToken(meme_id=meme.id, token_hash="h", created_by="u", expires_at=NOW - datetime.timedelta(minutes=1)),
            FileShareToken(meme_id=meme.id, token_hash="h", created_by="u", expires_at=NOW - datetime.timedelta(days=9)),
            FileShareToken(meme_id=meme.id, token_hash="h", created_by="live", expires_at=NOW + datetime.timedelta(hours=1)),
            UserToken(user_id="u", name="old revoked", token_hash="h", revoked=True, created_at=NOW - datetime.timedelta(days=4)),
            UserToken(user_id="u", name="fresh revoked", token_hash="h", revoked=True, created_at=NOW - datetime.timedelta(days=2)),
            UserToken(user_id="u", name="old but live", token_hash="h", revoked=False, created_at=NOW - datetime.timedelta(days=40)),
        ])
        session.commit()


def survivors(engine):
    with Session(engine) as session:
        return ({t.created_by for t in session.exec(select(FileShareToken)).all()},
                {t.name for t in session.exec(select(UserToken)).all()})


def test_cleanup_deletes_expired_share_links_and_long_revoked_tokens_only(db_engine, store, caplog):
    caplog.set_level(logging.INFO, logger=lifespan_module.logger.name)
    seed_tokens(db_engine, store)

    _delete_expired_tokens(db_engine)

    assert survivors(db_engine) == ({"live"}, {"fresh revoked", "old but live"})
    assert "Cleaned up 2 expired share tokens" in caplog.text
    assert "Cleaned up 1 old revoked API tokens" in caplog.text


def test_cleanup_with_nothing_expired_changes_nothing_and_logs_nothing(db_engine, caplog):
    caplog.set_level(logging.INFO, logger=lifespan_module.logger.name)

    _delete_expired_tokens(db_engine)

    assert "Cleaned up" not in caplog.text


def test_cleanup_survives_a_database_failure(caplog):
    engine = create_engine("postgresql+psycopg://u:p@127.0.0.1:1/none", connect_args={"connect_timeout": 1})

    _delete_expired_tokens(engine)

    assert "Failed to cleanup database tokens" in caplog.text


# --- the periodic task -----------------------------------------------------------------------------------------------

class FakeSessionManager:
    def __init__(self, errors=()):
        self.calls = 0
        self.errors = list(errors)

    def cleanup_expired(self):
        self.calls += 1
        if self.errors:
            raise self.errors.pop(0)


def fake_context(session_manager):
    return lambda: SimpleNamespace(session_manager=session_manager)


def run_cleanup_task(engine, sessions, wanted_calls):
    """Run the periodic task until the session cleanup was called `wanted_calls` times, then cancel it."""
    async def go():
        task = asyncio.create_task(cleanup_sessions_periodically(engine))
        for _ in range(500):
            if sessions.calls >= wanted_calls:
                break
            await asyncio.sleep(0.01)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    asyncio.run(go())


def test_the_periodic_task_cleans_sessions_and_tokens_every_round(db_engine, store, monkeypatch):
    seed_tokens(db_engine, store)
    sessions = FakeSessionManager()
    monkeypatch.setattr(lifespan_module, "SESSION_CLEANUP_INTERVAL_SECONDS", 0.01)
    monkeypatch.setattr(lifespan_module, "OIDCAuthContext", fake_context(sessions))

    run_cleanup_task(db_engine, sessions, wanted_calls=2)

    assert sessions.calls >= 2
    assert survivors(db_engine) == ({"live"}, {"fresh revoked", "old but live"})


def test_the_periodic_task_keeps_running_after_a_failed_round(db_engine, monkeypatch, caplog):
    sessions = FakeSessionManager(errors=[RedisError("redis down")])
    monkeypatch.setattr(lifespan_module, "SESSION_CLEANUP_INTERVAL_SECONDS", 0.01)
    monkeypatch.setattr(lifespan_module, "OIDCAuthContext", fake_context(sessions))

    run_cleanup_task(db_engine, sessions, wanted_calls=2)

    assert sessions.calls >= 2
    assert "Failed to cleanup sessions/states" in caplog.text
