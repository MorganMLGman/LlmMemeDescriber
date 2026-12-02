"""Application startup/shutdown: wiring, one-time maintenance and background tasks."""
import asyncio
import datetime
import logging
import os
from contextlib import asynccontextmanager

from fastapi import FastAPI
from sqlmodel import select

from .auth import OIDCAuthContext
from .config import Settings, configure_logging, parse_interval
from .constants import PREVIEW_SIZE, VIDEO_EXTENSIONS, is_supported
from .db import init_db
from .db_helpers import session_scope
from .genai_client import get_client
from .main import App
from .media import aget_or_generate_preview
from .models import FileShareToken, Meme, UserToken
from .preview_helpers import cleanup_orphaned_cache, get_cache_path, restore_preview_cache, save_preview_cache
from .routes.deps import get_settings
from .search import rebuild_index
from .ssl_helpers import validate_certificate_files
from .media_tools import initialize_gpu_detection
from .storage_helpers import compute_and_persist_phash
from .storage_workers import build_storage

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


def _purge_stale_memes(engine) -> None:
    """Drop memes marked 'removed' and rows whose file type is no longer supported."""
    try:
        with session_scope(engine) as session:
            removed = session.exec(select(Meme).where(Meme.status == 'removed')).all()
            for meme in removed:
                session.delete(meme)
            if removed:
                session.commit()
                logger.info("Cleaned up %d removed memes from database", len(removed))
                cleanup_orphaned_cache(set(session.exec(select(Meme.filename)).all()))

            unsupported = [m for m in session.exec(select(Meme)).all() if not is_supported(m.filename)]
            for meme in unsupported:
                session.delete(meme)
            if unsupported:
                session.commit()
                logger.info("Cleaned up %d unsupported files from database: %s", len(unsupported), [m.filename for m in unsupported])
    except Exception:
        logger.exception("Failed to clean up removed/unsupported memes from database")


async def _initialize_phashes(engine, storage) -> None:
    """Backfill perceptual hashes for memes that have none."""
    with session_scope(engine) as session:
        filenames = [m.filename for m in session.exec(select(Meme).where(Meme.phash.is_(None))).all() if is_supported(m.filename)]
    if not filenames:
        logger.info("All memes already have perceptual hashes")
        return

    async def one(filename: str) -> bool:
        try:
            return await compute_and_persist_phash(filename, storage, engine, timestamp=1.0) is not None
        except Exception:
            logger.exception("Exception while processing phash for %s", filename)
            return False

    results = await asyncio.gather(*(one(fn) for fn in filenames))
    successful = sum(results)
    failed = len(results) - successful
    logger.info("Perceptual hashes initialized: %d/%d successful, %d failed", successful, len(filenames), failed)
    if failed > len(filenames) * 0.5:
        logger.warning("More than 50% memes failed phash calculation. Check storage and image formats.")


async def _pregenerate_previews(engine, storage, workers: int) -> None:
    """Generate thumbnails that are not cached yet, at most `workers` at a time."""
    with session_scope(engine) as session:
        missing = [m.filename for m in session.exec(select(Meme)).all()
                   if is_supported(m.filename) and not _is_cached(m.filename)]
    if not missing:
        logger.info("No previews needed pre-generation; cache already populated")
        return

    semaphore = asyncio.Semaphore(workers)

    async def one(filename: str) -> bool:
        async with semaphore:
            try:
                await aget_or_generate_preview(filename, filename.lower().rsplit('.', 1)[-1] in VIDEO_EXTENSIONS, storage, PREVIEW_SIZE)
                return True
            except Exception:
                return False

    results = await asyncio.gather(*(one(fn) for fn in missing))
    logger.info("Preview generation complete: %d succeeded, %d failed", sum(results), len(results) - sum(results))


def _is_cached(filename: str) -> bool:
    return os.path.isfile(get_cache_path(filename))


async def _step(description: str, coro_or_fn, *args) -> None:
    """Run one startup step; log and continue on failure so a single broken step does not block startup."""
    try:
        logger.info("%s...", description)
        result = coro_or_fn(*args)
        if asyncio.iscoroutine(result):
            await result
    except Exception:
        logger.exception("Failed: %s", description)


async def _bootstrap(app: FastAPI, settings: Settings, storage) -> None:
    """Initial sync, search index, phash backfill, thumbnails, then the worker thread and housekeeping task."""
    worker: App = app.state.app_instance
    engine = app.state.engine

    await _step("Running initial sync to populate database", worker.sync_and_process)
    await _step("Building Whoosh search index", rebuild_index, engine)
    if storage:
        await _step("Initializing perceptual hashes for deduplication", _initialize_phashes, engine, storage)
        await _step("Pre-generating preview thumbnails", _pregenerate_previews, engine, storage, settings.preview_workers)
    else:
        logger.warning("Storage not configured, skipping phash initialization and preview pre-generation")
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

    try:
        logger.info("Preview cache restored: %d entries", restore_preview_cache())
    except Exception:
        logger.exception("Failed to restore preview cache, continuing with empty cache")

    app.state.engine = init_db()
    _purge_stale_memes(app.state.engine)

    storage = build_storage(settings)
    genai_client = get_client(settings.google_genai_api_key.get_secret_value()) if settings.google_genai_api_key else None

    interval = 60
    try:
        interval = parse_interval(settings.run_interval)
    except Exception:
        logger.exception("Invalid run_interval; defaulting to 60s")

    app.state.app_instance = App(settings=settings, storage=storage, genai_client=genai_client,
                                 engine=app.state.engine, interval_seconds=interval)

    if settings.auto_start_worker:
        logger.info("auto_start_worker enabled")
        await _bootstrap(app, settings, storage)

    yield

    logger.info("Shutting down llm_memedescriber FastAPI app")
    cleanup_task = getattr(app.state, 'cleanup_task', None)
    if cleanup_task:
        cleanup_task.cancel()
    try:
        logger.info("Preview cache saved: %d entries", save_preview_cache())
    except Exception:
        logger.exception("Failed to save preview cache on shutdown")
    try:
        app.state.app_instance.stop()
    except Exception:
        logger.exception("Error stopping app instance")
    logger.info("Shutdown event completed")
