import datetime
import json
import logging
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from typing import Any, Dict, List, Optional, Tuple

from google.genai import types
from sqlalchemy import create_engine, text
from sqlalchemy.exc import OperationalError
from sqlalchemy.pool import NullPool
from sqlmodel import select

from .config import configure_logging, load_settings
from .constants import (BATCH_PROCESS_WORKERS, IMAGE_EXTENSIONS, INBOX_SETTLE_SECONDS, INITIAL_DB_BACKOFF,
                        MAX_DB_RETRY_ATTEMPTS, SYNC_LOCK_KEY, VIDEO_EXTENSIONS)
from .db import init_db
from .db_helpers import session_scope
from .deduplication import rebuild_duplicate_groups
from .genai_client import get_client
from .ingest import delete_orphan_previews, drop_memes_without_files, scan_inbox
from .models import Meme
from .object_store import build_object_store
from .prompt import load_prompt
from .search import add_meme_to_index

logger = logging.getLogger(__name__)

def main():
    settings = load_settings()
    configure_logging(settings)
    global logger
    logger = logging.getLogger(__name__)

    logger.info("Settings loaded")

    store = build_object_store(settings)
    store.check()

    App(settings, store, engine=init_db()).run()


class App:
    """Encapsulates app state, the object store and the worker loop.

    start() will start worker (non-blocking). Use run() to start and block until stopped.
    """
    def __init__(self, settings, store: Any, genai_client = None, engine=None, interval_seconds: int = 60):
        self.settings = settings
        self.store = store
        
        if genai_client is not None:
            self.genai_client = genai_client
        else:
            try:
                self.genai_client = get_client(getattr(settings, 'google_genai_api_key', None))
            except Exception:
                self.genai_client = None
        self.engine = engine
        self.interval_seconds = interval_seconds
        self.stop_event = threading.Event()
        self._wake = threading.Event()  # set to run the next cycle now instead of at the interval
        self.worker_thread: Optional[threading.Thread] = None
        self._shutdown_done: bool = False
        self._sync_lock = threading.Lock()
        self._sync_in_progress: bool = False
        self._current_operation: Optional[str] = None  # Current operation name (syncing, completed, ...)
        self._operation_progress: Dict[str, Any] = {}  # Progress details for current operation
        self._operation_lock = threading.Lock()  # Lock for operation status access

    def set_operation_status(self, operation: Optional[str], progress: Optional[Dict[str, Any]] = None) -> None:
        """Set current operation status for progress tracking.

        Args:
            operation: Current operation name ('syncing', 'completed', or None)
            progress: Progress details dict (e.g., {'phase': 'Describing memes'})
        """
        with self._operation_lock:
            self._current_operation = operation
            self._operation_progress = progress or {}

    def get_operation_status(self) -> Dict[str, Any]:
        """Get current operation status.

        Returns:
            Dict with 'operation' (str or None) and 'progress' (dict) keys
        """
        with self._operation_lock:
            return {
                'operation': self._current_operation,
                'progress': self._operation_progress.copy()
            }

    def clear_operation_status(self) -> None:
        """Clear operation status."""
        with self._operation_lock:
            self._current_operation = None
            self._operation_progress = {}

    def start(self):
        """Start the worker thread (non-blocking)."""
        if self.worker_thread and self.worker_thread.is_alive():
            logger.debug("Worker already running")
            return
        logger.info("App starting worker thread (interval=%s)", self.interval_seconds)
        self.worker_thread = threading.Thread(target=self._worker, daemon=True, name="SyncWorker")
        self.worker_thread.start()

    def run(self):
        """Start and block until stopped; intended for CLI/foreground use."""
        self.start()
        try:
            self.stop_event.wait()
        finally:
            logger.info("App shutdown requested")
            self.stop()

    def stop(self):
        if self._shutdown_done:
            logger.debug("stop() already called; skipping")
            return
        logger.info("Stopping App worker")
        self._shutdown_done = True
        self.stop_event.set()
        self._wake.set()
        if self.worker_thread and self.worker_thread.is_alive():
            self.worker_thread.join(timeout=10)
            if self.worker_thread.is_alive():
                logger.warning("Worker thread did not exit within timeout; it may still be processing ongoing operations")

    def request_sync(self) -> None:
        """Ask the worker to run its next cycle now (e.g. after an upload) rather than at the end of the interval."""
        self._wake.set()

    def _worker(self):
        logger.info("Worker started")
        while not self.stop_event.is_set():
            try:
                summary = self.sync_and_process()
                logger.debug("Sync: added=%d, removed=%d, unfilled=%d", summary['added'], summary['removed'], summary['unfilled'])
                if summary.get('saved') or summary.get('failed'):
                    logger.info("Generated: saved=%d, failed=%d, unsupported=%d", summary.get('saved'), summary.get('failed'), summary.get('unsupported'))
            except (TimeoutError, ConnectionError) as e:
                logger.warning("Storage connection timeout/error (will retry on next cycle): %s", str(e))
            except Exception:
                logger.exception("Worker error")
            self._wake.wait(self.interval_seconds)
            if self.stop_event.is_set():
                break
            self._wake.clear()


    def _db_operation_with_retry(self, operation, max_retries: int = MAX_DB_RETRY_ATTEMPTS, initial_backoff: float = INITIAL_DB_BACKOFF) -> bool:
        """Execute a DB operation, retrying transient errors (lost connection, deadlock, serialization failure) with exponential backoff.
        
        operation: callable that performs DB operation, should raise Exception on failure
        max_retries: maximum number of retry attempts (including initial)
        initial_backoff: initial backoff in seconds
        
        Returns True if successful, False otherwise.
        """
        last_exc = None
        for attempt in range(max_retries):
            try:
                operation()
                return True
            except OperationalError as exc:
                last_exc = exc
                if attempt < max_retries - 1:
                    backoff = initial_backoff * (2 ** attempt)
                    logger.debug("Transient DB error on attempt %d; retrying after %.2fs: %s", attempt + 1, backoff, exc)
                    time.sleep(backoff)
                    continue
            except Exception as exc:
                logger.exception("DB operation failed (non-transient error): %s", exc)
                return False
        
        logger.exception("DB operation failed after %d attempts: %s", max_retries, last_exc)
        return False

    def _update_meme_attempt(
        self,
        meme_id: str,
        error: Optional[str] = None,
        status: Optional[str] = None,
        count_attempt: bool = True,
    ) -> None:
        """Update meme record with attempt counter, timestamp, and error info.

        Args:
            meme_id: The meme id
            error: Error message to set (None to keep existing, empty string to clear)
            status: Optional status to set (e.g., 'unsupported')
            count_attempt: False for failures that say nothing about the file (rate limiting),
                so they cannot use up its MAX_GENERATION_ATTEMPTS
        """
        try:
            with session_scope(self.engine) as session:
                m = session.get(Meme, meme_id)
                if m:
                    if count_attempt:
                        m.attempts = (m.attempts or 0) + 1
                    m.last_attempt_at = datetime.datetime.now(datetime.timezone.utc)
                    if error is not None:
                        m.last_error = error
                    if status is not None:
                        m.status = status
                    session.add(m)
                    session.commit()
                    if status is not None:
                        add_meme_to_index(m)  # the index stores the status
        except Exception:
            logger.exception("Failed to update meme attempt for %s", meme_id)

    def _process_single_meme(self, meme_id: str) -> Dict[str, Any]:
        """Generate a description for one meme and save it to the DB.

        Returns a dict with 'saved' (plus 'desc' and 'name'), 'rate_limited', 'failed' or 'gone' (the meme was deleted meanwhile).
        """
        try:
            desc = self.generate_description(meme_id)

            if desc.get('rate_limited'):
                logger.warning("Rate limited while processing %s", meme_id)
                return {'rate_limited': True}
            if not desc:
                return {'failed': True}

            stored = []

            def save_to_db():
                with session_scope(self.engine) as session:
                    m = session.get(Meme, meme_id)
                    if m is None:  # deleted while it was being described
                        return
                    m.apply_description(desc)
                    session.add(m)
                    session.commit()
                    add_meme_to_index(m)
                    stored.append(meme_id)

            if not self._db_operation_with_retry(save_to_db, max_retries=3):
                logger.error("Failed to save description to DB for %s after retries", meme_id)
                return {'failed': True}
            if not stored:
                logger.info("Meme %s was deleted while it was being described; nothing saved", meme_id)
                return {'gone': True}

            logger.debug("Successfully processed %s", meme_id)
            return {'saved': True, 'desc': desc, 'name': meme_id}
        except Exception as exc:
            logger.exception("Failed to process meme %s: %s", meme_id, exc)
            return {'failed': True}

    def generate_description(self, meme_id: str) -> Dict[str, Any]:
        """Generate a description for the meme using the instance genai client and object store.

        Returns the description dict, `{'rate_limited': True, ...}` on a 429, or `{}` on any other failure.
        Records the outcome on the meme; only failures other than rate limiting count as an attempt.
        """
        with session_scope(self.engine) as session:
            meme = session.get(Meme, meme_id)
            if meme is None:
                logger.warning("Cannot describe %s: no such meme", meme_id)
                return {}
            storage_key, filename = meme.storage_key, meme.filename

        error_info = ""
        try:
            file_bytes = self.store.get(storage_key)
        except Exception as exc:
            error_info = str(exc)
            logger.error("Error reading %s (%s) from the store: %s", filename, meme_id, exc)
            self._update_meme_attempt(meme_id, error=error_info)
            return {}

        mime_type, media_res = self._detect_media(storage_key)

        if not self.genai_client:
            logger.warning("GenAI client is not configured; skipping generation for %s", meme_id)
            return {}
        try:
            part = types.Part.from_bytes(data=file_bytes, mime_type=mime_type, media_resolution=media_res)
            response = self.genai_client.models.generate_content(
                model=self.settings.google_genai_model,
                contents=[part, load_prompt(self.engine)[0].strip()],
                config=types.GenerateContentConfig(
                    safety_settings=[
                        types.SafetySetting(
                            category=types.HarmCategory.HARM_CATEGORY_HARASSMENT,
                            threshold=types.HarmBlockThreshold.BLOCK_NONE,
                        ),
                        types.SafetySetting(
                            category=types.HarmCategory.HARM_CATEGORY_HATE_SPEECH,
                            threshold=types.HarmBlockThreshold.BLOCK_NONE,
                        ),
                        types.SafetySetting(
                            category=types.HarmCategory.HARM_CATEGORY_SEXUALLY_EXPLICIT,
                            threshold=types.HarmBlockThreshold.BLOCK_NONE,
                        ),
                        types.SafetySetting(
                            category=types.HarmCategory.HARM_CATEGORY_DANGEROUS_CONTENT,
                            threshold=types.HarmBlockThreshold.BLOCK_NONE,
                        ),
                    ]
                )
            )

        except Exception as exc:
            error_info = str(exc)
            logger.error("GenAI request failed for %s (%s): %s", filename, meme_id, exc)

            is_unsupported = 'Unsupported MIME type' in error_info
            is_rate_limited = '429' in error_info or 'rate limit' in error_info.lower()

            status = 'unsupported' if is_unsupported else None
            if is_unsupported:
                logger.info("Marked %s as unsupported MIME type; will not retry", meme_id)
            self._update_meme_attempt(meme_id, error=error_info, status=status, count_attempt=not is_rate_limited)

            if is_rate_limited:
                return {'rate_limited': True, 'error': 'Rate limit exceeded'}
            return {}

        for txt in self._text_candidates_from_response(response):
            if not txt:
                continue
            parsed = self._extract_json_from_text(txt)
            if parsed:
                logger.debug("Generated JSON for %s", meme_id)
                self._update_meme_attempt(meme_id, error="", count_attempt=False)  # a success is not a failed attempt
                return parsed

        logger.warning("Failed to extract JSON description for %s", meme_id)
        self._update_meme_attempt(meme_id, error="no_json_extracted")
        return {}

    def sync_and_process(self) -> Dict[str, Any]:
        """One cycle: ingest the inbox, drop memes whose file is gone, describe what is undescribed."""

        skipped = {
            'added': 0, 'removed': 0, 'rejected': 0, 'unfilled': 0,
            'saved': 0, 'failed': 0, 'unsupported': 0, 'exhausted': 0, 'rate_limited': False
        }
        if not self._sync_lock.acquire(blocking=False):
            logger.warning("Previous sync job still in progress; skipping this cycle")
            return skipped

        try:
            with self._cluster_lock() as is_leader:
                if not is_leader:
                    logger.info("Another instance is syncing; skipping this cycle")
                    return skipped
                self.set_operation_status('syncing', {'phase': 'Syncing the library'})
                logger.info("Starting manual sync and process...")

                result = self._sync_and_process_impl()

                self.set_operation_status('completed', {'result': result})
                logger.info("Sync and process complete")
                return result
        finally:
            self._sync_lock.release()
            # Clear status after a delay to allow final poll
            threading.Timer(5.0, self.clear_operation_status).start()

    @contextmanager
    def _cluster_lock(self):
        """Yield True when this instance may run the sync, False when another instance (same database) is running it.

        A session-level advisory lock on a connection of its own: it is released here, and by the server if this
        process dies, so a crashed instance never blocks the others for long.
        """
        if self.engine is None:
            yield True
            return
        # NullPool: the connection lives for the whole cycle and must not take a slot from the application's pool.
        lock_engine = create_engine(self.engine.url, poolclass=NullPool)
        connection = lock_engine.connect().execution_options(isolation_level="AUTOCOMMIT")
        acquired = False
        try:
            acquired = bool(connection.execute(text("SELECT pg_try_advisory_lock(:key)"), {"key": SYNC_LOCK_KEY}).scalar())
            yield acquired
        finally:
            try:
                if acquired:
                    connection.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": SYNC_LOCK_KEY})
            finally:
                connection.close()
                lock_engine.dispose()

    def _sync_and_process_impl(self) -> Dict[str, Any]:
        """Implementation of sync and process (called with lock held)."""
        limit = self.settings.sync_max_records

        inbox = scan_inbox(self.engine, self.store, limit,
                           settle_seconds=getattr(self.settings, 'inbox_settle_seconds', INBOX_SETTLE_SECONDS))
        removed = drop_memes_without_files(self.engine, self.store)
        unfilled = self._load_unfilled()

        saved, failed, unsupported, exhausted, rate_limited = self._generate_descriptions(unfilled, limit)
        if exhausted:
            logger.warning("%d file(s) used all %d generation attempts and are skipped; retry them from the UI (force description)",
                           exhausted, self.settings.max_generation_attempts)

        self._refresh_duplicate_groups()
        self._cleanup_orphaned_previews()

        result = {
            'added': inbox.added,
            'removed': removed,
            'rejected': inbox.rejected,
            'saved': saved,
            'failed': failed,
            'unsupported': unsupported,
            'exhausted': exhausted,
            'unfilled': len(unfilled),
            'rate_limited': rate_limited,
        }
        if result['added'] > 0:
            logger.info("Sync job completed: %d memes added", result['added'])
        return result

    def _load_unfilled(self) -> List[Tuple[str, str, int]]:
        """(id, status, attempts) of every meme that has no description yet, oldest first (empty when the DB cannot be read)."""
        try:
            with session_scope(self.engine) as session:
                rows = session.exec(select(Meme.id, Meme.status, Meme.attempts)
                                    .where(Meme.status != 'filled').order_by(Meme.created_at, Meme.id)).all()
                return [(meme_id, status, attempts or 0) for meme_id, status, attempts in rows]
        except Exception:
            logger.exception("Failed to load the undescribed memes")
            return []

    def _generate_descriptions(self, unfilled: List[Tuple[str, str, int]], limit: Optional[int] = None) -> Tuple[int, int, int, int, bool]:
        """Describe `unfilled` memes in parallel; returns (saved, failed, unsupported, exhausted, rate_limited).

        Memes that already used MAX_GENERATION_ATTEMPTS are left alone (`exhausted`) until someone forces a
        retry. With a `limit`, at most that many are attempted, least-tried first, so memes that keep
        failing cannot starve the rest.
        """
        saved = failed = 0
        rate_limited = False

        attempts = {meme_id: tries for meme_id, _, tries in unfilled}
        marked_unsupported = {meme_id for meme_id, status, _ in unfilled if status == 'unsupported'}
        ids = [meme_id for meme_id, _, _ in unfilled]

        unsupported = len(marked_unsupported)
        queue = [meme_id for meme_id in ids if meme_id not in marked_unsupported
                 and attempts.get(meme_id, 0) < self.settings.max_generation_attempts]
        exhausted = len(ids) - unsupported - len(queue)
        if limit:
            queue = sorted(queue, key=lambda meme_id: attempts.get(meme_id, 0))[:limit]  # stable: ties keep age order

        with ThreadPoolExecutor(max_workers=BATCH_PROCESS_WORKERS) as executor:
            futures = {}
            for meme_id in queue:
                if self.stop_event.is_set():
                    logger.info("Stop requested; aborting generation loop")
                    break
                futures[executor.submit(self._process_single_meme, meme_id)] = meme_id

            for future, meme_id in futures.items():
                try:
                    result = future.result()
                except Exception as exc:
                    logger.exception("Exception in batch processing for %s: %s", meme_id, exc)
                    failed += 1
                    continue
                if result.get('rate_limited'):
                    logger.warning("Rate limit exceeded; pausing batch processing. Will retry on next sync cycle.")
                    rate_limited = True
                    failed += 1
                    break
                if result.get('saved'):
                    saved += 1
                elif not result.get('gone'):
                    failed += 1
        return saved, failed, unsupported, exhausted, rate_limited

    def _refresh_duplicate_groups(self) -> None:
        try:
            with session_scope(self.engine) as session:
                groups = rebuild_duplicate_groups(session)
            logger.debug("Deduplication analysis completed after sync: %d groups persisted", len(groups))
        except Exception:
            logger.exception("Failed to run deduplication analysis after sync_and_process")

    def _cleanup_orphaned_previews(self) -> None:
        try:
            removed = delete_orphan_previews(self.engine, self.store)
            if removed > 0:
                logger.info("Cleaned up %d orphaned preview files after sync", removed)
        except Exception:
            logger.exception("Failed to cleanup orphaned previews after sync_and_process")

    @staticmethod
    def _detect_media(filename: str) -> Tuple[str, types.MediaResolution]:
        ext = str(filename).lower().split('.')[-1] if '.' in filename else ''
        if ext in IMAGE_EXTENSIONS:
            mime_type = "image/jpeg" if ext in {"jpg", "jpeg"} else f"image/{ext}"
            return mime_type, types.MediaResolution.MEDIA_RESOLUTION_HIGH
        if ext in VIDEO_EXTENSIONS:
            mime_type = "video/mp4" if ext == "mp4" else f"video/{ext}"
            return mime_type, types.MediaResolution.MEDIA_RESOLUTION_MEDIUM
        return "application/octet-stream", types.MediaResolution.MEDIA_RESOLUTION_HIGH

    @staticmethod
    def _extract_json_from_text(text: str) -> Optional[Dict[str, Any]]:
        m = re.search(r"```json\s*(\{.*?\})\s*```", text, flags=re.DOTALL | re.IGNORECASE)
        if not m:
            m = re.search(r"```\s*(\{.*?\})\s*```", text, flags=re.DOTALL)
        if not m:
            m = re.search(r"(\{.*\})", text, flags=re.DOTALL)
        if not m:
            return None
        candidate = m.group(1)
        try:
            return json.loads(candidate)
        except Exception:
            try:
                cleaned = re.sub(r",\s*([}\]])", r"\1", candidate)
                return json.loads(cleaned)
            except Exception:
                return None

    @staticmethod
    def _text_candidates_from_response(response: Any) -> List[str]:
        texts: List[str] = []
        try:
            if hasattr(response, "outputs") and response.outputs:
                for out in response.outputs:
                    if hasattr(out, "content") and out.content:
                        for c in out.content:
                            if isinstance(c, str):
                                texts.append(c)
                            elif isinstance(c, dict) and c.get("text"):
                                texts.append(c.get("text"))
                            elif hasattr(c, "text"):
                                texts.append(getattr(c, "text"))
            if hasattr(response, "output") and response.output:
                for out in response.output:
                    if hasattr(out, "content") and out.content:
                        for c in out.content:
                            if isinstance(c, str):
                                texts.append(c)
                            elif isinstance(c, dict) and c.get("text"):
                                texts.append(c.get("text"))
                            elif hasattr(c, "text"):
                                texts.append(getattr(c, "text"))
            if hasattr(response, "content") and response.content:
                if isinstance(response.content, str):
                    texts.append(response.content)
                elif isinstance(response.content, list):
                    for c in response.content:
                        if isinstance(c, str):
                            texts.append(c)
                        elif isinstance(c, dict) and c.get("text"):
                            texts.append(c.get("text"))
        except Exception as e:
            logger.debug("Failed to extract text candidates from response: %s", e)
        texts.append(str(response))
        return texts


if __name__ == "__main__":
    main()

