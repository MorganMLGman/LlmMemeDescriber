"""Application startup/shutdown: wiring, one-time maintenance and background tasks."""
import asyncio
import datetime
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from sqlmodel import select

from .auth import OIDCAuthContext
from .config import Settings, configure_logging, parse_interval
from .db import init_db
from .db_helpers import session_scope
from .genai_client import get_client
from .main import App
from .deduplication import compute_and_persist_phash
from .models import FileShareToken, Meme, UserToken
from .object_store import build_object_store
from .previews import pregenerate_previews
from .routes.deps import get_settings
from .search import rebuild_index
from .ssl_helpers import validate_certificate_files
from .media_tools import initialize_gpu_detection

logger = logging.getLogger(__name__)

SESSION_CLEANUP_INTERVAL_SECONDS = 3600
REVOKED_TOKEN_RETENTION = datetime.timedelta(days=3)


def _log_sync_limit(settings: Settings) -> None:
    if settings.sync_max_records:
        logger.info("SYNC_MAX_RECORDS=%d: each sync cycle adds and describes at most that many files", settings.sync_max_records)


def _log_auth_mode(settings: Settings) -> None:
    if settings.public_mode:
        logger.info("PUBLIC_MODE enabled - all authentication disabled")
    elif settings.oidc_enabled:
        logger.info("OIDC authentication enabled")


def _backfill_phashes(engine, store) -> None:
    """Compute perceptual hashes for memes that have none (ingest normally sets one, so these are rare)."""
    with session_scope(engine) as session:
        ids = list(session.exec(select(Meme.id).where(Meme.phash.is_(None))).all())
    if not ids:
        logger.info("All memes already have perceptual hashes")
        return

    successful = sum(1 for meme_id in ids if compute_and_persist_phash(engine, store, meme_id) is not None)
    failed = len(ids) - successful
    logger.info("Perceptual hashes initialized: %d/%d successful, %d failed", successful, len(ids), failed)
    if failed > len(ids) * 0.5:
        logger.warning("More than 50% memes failed phash calculation. Check storage and image formats.")


async def _step(description: str, coro_or_fn, *args) -> None:
    """Run one startup step; log and continue on failure so a single broken step does not block startup."""
    try:
        logger.info("%s...", description)
        result = coro_or_fn(*args)
        if asyncio.iscoroutine(result):
            await result
    except Exception:
        logger.exception("Failed: %s", description)


async def _bootstrap(app: FastAPI, settings: Settings, store) -> None:
    """Initial sync, search index, phash backfill, thumbnails, then the worker thread and housekeeping task."""
    worker: App = app.state.app_instance
    engine = app.state.engine

    await _step("Running initial sync to populate database", worker.sync_and_process)
    await _step("Building Whoosh search index", rebuild_index, engine)
    await _step("Initializing perceptual hashes for deduplication", asyncio.to_thread, _backfill_phashes, engine, store)
    await _step("Pre-generating preview thumbnails", asyncio.to_thread, pregenerate_previews, engine, store, settings.preview_workers)
    await _step("Starting background worker thread", worker.start)
    await _step("Starting session cleanup task", _start_cleanup_task, app)


def _start_cleanup_task(app: FastAPI) -> None:
    # Keep a reference: the loop only holds weak references to tasks.
    app.state.cleanup_task = asyncio.create_task(cleanup_sessions_periodically(app.state.engine))


async def cleanup_sessions_periodically(engine) -> None:
    """Hourly: expire sessions/OAuth states, delete expired share tokens and long-revoked API tokens."""
    while True:
        try:
            await asyncio.sleep(SESSION_CLEANUP_INTERVAL_SECONDS)
            OIDCAuthContext().session_manager.cleanup_expired()
            _delete_expired_tokens(engine)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.exception(f"Failed to cleanup sessions/states: {e}")


def _delete_expired_tokens(engine) -> None:
    try:
        with session_scope(engine) as session:
            now = datetime.datetime.now(datetime.timezone.utc)
            expired = session.exec(select(FileShareToken).where(FileShareToken.expires_at < now)).all()
            old_revoked = session.exec(select(UserToken).where(
                UserToken.revoked == True,  # noqa: E712
                UserToken.created_at < now - REVOKED_TOKEN_RETENTION)).all()
            for token in (*expired, *old_revoked):
                session.delete(token)
            session.commit()
            if expired:
                logger.info(f"Cleaned up {len(expired)} expired share tokens")
            if old_revoked:
                logger.info(f"Cleaned up {len(old_revoked)} old revoked API tokens")
    except Exception as e:
        logger.exception(f"Failed to cleanup database tokens: {e}")


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = get_settings()
    configure_logging(settings)
    _log_auth_mode(settings)
    _log_sync_limit(settings)

    try:
        initialize_gpu_detection()
    except Exception as e:
        logger.warning("GPU detection failed, will use CPU encoding/decoding: %s", e)

    try:
        cert_path, _ = validate_certificate_files(settings.ssl_cert_file, settings.ssl_key_file)
        logger.info("SSL certificates configured: %s", cert_path)
    except Exception as exc:
        logger.error("Failed to initialize SSL certificates: %s", exc)
        raise

    app.state.engine = init_db()

    store = build_object_store(settings)
    store.check()  # a mistyped bucket or an unwritable media directory should stop the start, not fail later
    logger.info("Storage backend: %s", settings.storage_backend)
    genai_client = get_client(settings.google_genai_api_key.get_secret_value()) if settings.google_genai_api_key else None

    interval = 60
    try:
        interval = parse_interval(settings.run_interval)
    except Exception:
        logger.exception("Invalid run_interval; defaulting to 60s")

    app.state.app_instance = App(settings=settings, store=store, genai_client=genai_client,
                                 engine=app.state.engine, interval_seconds=interval)

    if settings.auto_start_worker:
        logger.info("auto_start_worker enabled")
        await _bootstrap(app, settings, store)

    yield

    logger.info("Shutting down llm_memedescriber FastAPI app")
    cleanup_task = getattr(app.state, 'cleanup_task', None)
    if cleanup_task:
        cleanup_task.cancel()
    try:
        app.state.app_instance.stop()
    except Exception:
        logger.exception("Error stopping app instance")
    logger.info("Shutdown event completed")
