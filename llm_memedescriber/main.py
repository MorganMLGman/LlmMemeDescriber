import asyncio
import datetime
import email.utils
import json
import logging
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any, Dict, List, Optional, Tuple

from google.genai import types
from sqlmodel import select

from .config import configure_logging, load_settings
from .constants import BATCH_PROCESS_WORKERS, IMAGE_EXTENSIONS, INITIAL_DB_BACKOFF, MAX_DB_RETRY_ATTEMPTS, TRANSCODE_TIMEOUT, VIDEO_EXTENSIONS, is_supported
from .db import init_db
from .db_helpers import session_scope
from .deduplication import rebuild_duplicate_groups
from .genai_client import get_client
from .models import Meme
from .preview_helpers import cleanup_orphaned_cache
from .prompt import load_prompt
from .search import add_meme_to_index, apply_index_update, prepare_index_update, remove_meme_from_index
from .storage_helpers import compute_and_persist_phash
from .storage_workers import build_storage

logger = logging.getLogger(__name__)

def main():
    settings = load_settings()
    configure_logging(settings)
    global logger
    logger = logging.getLogger(__name__)

    logger.info("Settings loaded")

    storage = build_storage(settings)
    if storage is None:
        raise SystemExit("WEBDAV_URL is not configured")

    App(settings, storage, engine=init_db()).run()


class App:
    """Encapsulates app state, storage adapter and the worker loop.

    start() will start worker (non-blocking). Use run() to start and block until stopped.
    """
    def __init__(self, settings, storage: Any, genai_client = None, engine=None, interval_seconds: int = 60):
        self.settings = settings
        self.storage = storage
        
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
        self.worker_thread: Optional[threading.Thread] = None
        self.needs_description: List[str] = []
        self._needs_description_lock = threading.Lock()
        self._shutdown_done: bool = False
        self._sync_lock = threading.Lock()
        self._sync_in_progress: bool = False
        self._current_operation: Optional[str] = None  # Current operation name (syncing, transcoding, etc)
        self._operation_progress: Dict[str, Any] = {}  # Progress details for current operation
        self._operation_lock = threading.Lock()  # Lock for operation status access

    def set_operation_status(self, operation: Optional[str], progress: Optional[Dict[str, Any]] = None) -> None:
        """Set current operation status for progress tracking.

        Args:
            operation: Current operation name ('syncing', 'transcoding', 'completed', or None)
            progress: Progress details dict (e.g., {'transcoded': 3, 'total': 10})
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
        if self.worker_thread and self.worker_thread.is_alive():
            self.worker_thread.join(timeout=10)
            if self.worker_thread.is_alive():
                logger.warning("Worker thread did not exit within timeout; it may still be processing ongoing operations")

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
            if self.stop_event.wait(self.interval_seconds):
                break


    def _db_operation_with_retry(self, operation, max_retries: int = MAX_DB_RETRY_ATTEMPTS, initial_backoff: float = INITIAL_DB_BACKOFF) -> bool:
        """Execute a DB operation with exponential backoff retry for SQLite locked errors.
        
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
            except Exception as exc:
                last_exc = exc
                
                exc_str = str(exc).lower()
                if 'locked' in exc_str or 'database is locked' in exc_str:
                    if attempt < max_retries - 1:
                        backoff = initial_backoff * (2 ** attempt)
                        logger.debug("DB locked on attempt %d; retrying after %.2fs", attempt + 1, backoff)
                        time.sleep(backoff)
                        continue
                
                logger.exception("DB operation failed (non-locked error): %s", exc)
                return False
        
        logger.exception("DB operation failed after %d attempts: %s", max_retries, last_exc)
        return False

    def _update_meme_attempt(
        self,
        filename: str,
        error: Optional[str] = None,
        status: Optional[str] = None,
        count_attempt: bool = True,
    ) -> None:
        """Update meme record with attempt counter, timestamp, and error info.
        
        Args:
            filename: The meme filename
            error: Error message to set (None to keep existing, empty string to clear)
            status: Optional status to set (e.g., 'unsupported')
            count_attempt: False for failures that say nothing about the file (rate limiting),
                so they cannot use up its MAX_GENERATION_ATTEMPTS
        """
        try:
            with session_scope(self.engine) as session:
                m = session.exec(select(Meme).where(Meme.filename == filename)).first()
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
            logger.exception("Failed to update meme attempt for %s", filename)

    def _process_single_meme(self, name: str) -> Dict[str, Any]:
        """Process a single meme: transcode if MKV, generate description and save to DB only.
        Returns dict with 'saved', 'unsupported', 'rate_limited', or 'failed' keys, and 'desc' with description.
        """
        if not is_supported(name):
            logger.debug("Skipping %s: file type not supported", name)
            return {'unsupported': True}

        # Check if file is MKV and needs transcoding
        if name.lower().endswith('.mkv'):
            try:
                transcode_result = self.transcode_and_replace_mkv(name)
                if not transcode_result['success']:
                    logger.error("Failed to transcode %s: %s", name, transcode_result.get('error'))
                    return {'failed': True}

                # Update name to new MP4 filename for description generation
                name = transcode_result['new_filename']
                logger.info("Transcoded to %s, proceeding with description generation", name)

            except Exception as exc:
                logger.exception("Exception during MKV transcoding for %s: %s", name, exc)
                self._update_meme_attempt(name, error=f"Transcode failed: {str(exc)}")
                return {'failed': True}

        try:
            desc = self.generate_description(name)
            
            if desc.get('rate_limited'):
                logger.warning("Rate limited while processing %s", name)
                return {'rate_limited': True}
            
            if desc:
                
                def save_to_db():
                    with session_scope(self.engine) as session:
                        m = session.exec(select(Meme).where(Meme.filename == name)).first() or Meme(filename=name)
                        m.apply_description(desc)
                        session.add(m)
                        session.commit()
                        add_meme_to_index(m)

                if not self._db_operation_with_retry(save_to_db, max_retries=3):
                    logger.error("Failed to save description to DB for %s after retries", name)
                    return {'failed': True}
                
                with self._needs_description_lock:
                    self.needs_description = [k for k in self.needs_description if k != name]
                logger.debug("Successfully processed %s", name)
                return {'saved': True, 'desc': desc, 'name': name}
            else:
                return {'failed': True}
        except Exception as exc:
            logger.exception("Failed to process meme %s: %s", name, exc)
            return {'failed': True}

    def transcode_and_replace_mkv(self, mkv_filename: str) -> Dict[str, Any]:
        """Transcode MKV to MP4, upload to WebDAV, delete MKV, update database.

        Returns:
            Dict with 'success' (bool), 'new_filename' (str), and 'error' (str) keys
        """
        try:
            logger.info("Starting MKV transcoding workflow for %s", mkv_filename)

            # Step 1: Transcode MKV to MP4
            mp4_bytes, new_filename = self.storage.transcode_mkv_to_mp4(mkv_filename)
            logger.info("Transcoded %s to %s (%d bytes)", mkv_filename, new_filename, len(mp4_bytes))

            # Step 2: Upload MP4 to WebDAV
            self.storage.upload_fileobj(new_filename, mp4_bytes, overwrite=True)
            logger.info("Uploaded MP4: %s", new_filename)

            # Step 3: Update database filename (.mkv → .mp4)
            def update_db_filename():
                with session_scope(self.engine) as session:
                    m = session.exec(select(Meme).where(Meme.filename == mkv_filename)).first()
                    if not m:
                        raise Exception(f"Database record not found for {mkv_filename}")

                    # Check if MP4 record already exists (due to duplicate processing or manual upload)
                    existing_mp4 = session.exec(select(Meme).where(Meme.filename == new_filename)).first()

                    if existing_mp4:
                        # MP4 already in DB - delete the MKV record, keep MP4
                        logger.info(f"MP4 {new_filename} already exists in DB - deleting duplicate MKV record")
                        dropped_id = m.id
                        session.delete(m)
                    else:
                        # Update MKV record with new MP4 filename
                        m.filename = new_filename
                        if m.source_url:
                            m.source_url = m.source_url.replace(mkv_filename, new_filename)
                        if m.status != 'filled':
                            # The failures (e.g. 'unsupported' video/mkv) belonged to the mkv, not to the new mp4.
                            m.status, m.attempts, m.last_error = 'pending', 0, None
                        m.updated_at = datetime.datetime.now(datetime.timezone.utc)
                        session.add(m)

                    session.commit()
                    if existing_mp4:
                        remove_meme_from_index(dropped_id)
                    else:
                        add_meme_to_index(m)  # same id, new filename: replaces the stale document

            if not self._db_operation_with_retry(update_db_filename, max_retries=3):
                logger.error("Failed to update database filename")
                return {'success': False, 'error': "Database update failed"}

            logger.info("Updated database: %s -> %s", mkv_filename, new_filename)

            # Step 4: Delete original MKV from WebDAV
            try:
                self.storage.delete_file(mkv_filename)
                logger.info("Deleted original MKV: %s", mkv_filename)
            except Exception as delete_exc:
                logger.warning("Failed to delete MKV %s: %s", mkv_filename, delete_exc)
                # Non-critical - MP4 is already uploaded and DB updated

            return {'success': True, 'new_filename': new_filename}

        except Exception as exc:
            logger.exception("Transcoding workflow failed for %s: %s", mkv_filename, exc)
            self._update_meme_attempt(mkv_filename, error=f"Transcode failed: {str(exc)}")
            return {'success': False, 'error': str(exc)}

    def transcode_mkv_exclusively(self, mkv_filename: str) -> Dict[str, Any]:
        """transcode_and_replace_mkv for callers outside a sync run (the force-description route).

        A running sync may be converting the same file, so this refuses instead of racing it.
        """
        if not self._sync_lock.acquire(blocking=False):
            return {'success': False, 'busy': True, 'error': "A sync is in progress; try again when it has finished"}
        try:
            return self.transcode_and_replace_mkv(mkv_filename)
        finally:
            self._sync_lock.release()

    def generate_description(self, filename: str) -> Dict[str, Any]:
        """Generate a description for `filename` using the instance genai client and webdav client.

        Returns the description dict, `{'rate_limited': True, ...}` on a 429, or `{}` on any other failure.
        Records the outcome on the meme; only failures other than rate limiting count as an attempt.
        """
        error_info = ""
        try:
            file_bytes = self.storage.download_file(filename)
        except Exception as exc:
            error_info = str(exc)
            logger.error("Error reading file %s from WebDAV: %s", filename, exc)
            self._update_meme_attempt(filename, error=error_info)
            return {}

        mime_type, media_res = self._detect_media(filename)

        if not self.genai_client:
            logger.warning("GenAI client is not configured; skipping generation for %s", filename)
            return {}
        try:
            part = types.Part.from_bytes(data=file_bytes, mime_type=mime_type, media_resolution=media_res)
            response = self.genai_client.models.generate_content(
                model=self.settings.google_genai_model,
                contents=[part, load_prompt()[0].strip()],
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
            logger.error("GenAI request failed for %s: %s", filename, exc)
            
            is_unsupported = 'Unsupported MIME type' in error_info
            is_rate_limited = '429' in error_info or 'rate limit' in error_info.lower()
            
            status = 'unsupported' if is_unsupported else None
            if is_unsupported:
                logger.info("Marked %s as unsupported MIME type; will not retry", filename)
            self._update_meme_attempt(filename, error=error_info, status=status, count_attempt=not is_rate_limited)
            
            if is_rate_limited:
                return {'rate_limited': True, 'error': 'Rate limit exceeded'}
            return {}

        
        for txt in self._text_candidates_from_response(response):
            if not txt:
                continue
            parsed = self._extract_json_from_text(txt)
            if parsed:
                logger.debug("Generated JSON for %s", filename)
                self._update_meme_attempt(filename, error="", count_attempt=False)  # a success is not a failed attempt
                return parsed

        logger.warning("Failed to extract JSON description for %s", filename)
        self._update_meme_attempt(filename, error="no_json_extracted")
        return {}


    def sync_and_process(self) -> Dict[str, Any]:
        """Run a single sync and generate descriptions for unfilled files, then transcode existing MKVs."""

        if not self._sync_lock.acquire(blocking=False):
            logger.warning("Previous sync job still in progress; skipping this cycle")
            return {
                'added': 0, 'removed': 0, 'unfilled': 0,
                'saved': 0, 'failed': 0, 'unsupported': 0, 'exhausted': 0, 'rate_limited': False
            }

        try:
            # Set status to syncing
            self.set_operation_status('syncing', {'phase': 'WebDAV sync'})
            logger.info("Starting manual sync and process...")

            # Run main sync workflow
            sync_result = self._sync_and_process_impl()

            # After main sync, transcode existing MKVs
            self.set_operation_status('transcoding', {'phase': 'Scanning for MKVs'})
            logger.info("Main sync complete, now scanning for existing MKVs to transcode")
            transcode_result = self.transcode_existing_mkvs()

            # Combine results
            combined_result = {**sync_result, 'mkv_transcoding': transcode_result}
            self.set_operation_status('completed', {'result': combined_result})
            logger.info("Sync and MKV transcoding workflow complete")
            return combined_result
        finally:
            self._sync_lock.release()
            # Clear status after a delay to allow final poll
            threading.Timer(5.0, self.clear_operation_status).start()

    def transcode_existing_mkvs(self) -> Dict[str, Any]:
        """Scan database for existing MKV files and transcode them to MP4.

        This handles already-processed MKV files that were added before transcoding
        was implemented. Runs as part of manual sync operation.

        Returns:
            Dict with 'total_found', 'transcoded', 'failed', 'skipped' counts
        """
        try:
            logger.info("Scanning for existing MKV files to transcode")

            # Query database for all MKV files
            def get_mkv_files():
                with session_scope(self.engine) as session:
                    # Only described files: undescribed ones are converted by _process_single_meme, which also
                    # counts the attempt against MAX_GENERATION_ATTEMPTS (doing it here too would count it twice).
                    all_memes = session.exec(select(Meme).where(Meme.status == 'filled')).all()
                    return [m.filename for m in all_memes if m.filename.lower().endswith('.mkv')]

            mkv_files = get_mkv_files() if self._db_operation_with_retry(get_mkv_files) else []

            if not mkv_files:
                logger.info("No MKV files found to transcode")
                return {'total_found': 0, 'transcoded': 0, 'failed': 0, 'skipped': 0}

            logger.info("Found %d MKV files to transcode", len(mkv_files))

            # Set initial progress
            self.set_operation_status('transcoding', {
                'phase': 'Transcoding MKVs',
                'transcoded': 0,
                'total': len(mkv_files)
            })

            # Transcode each MKV in parallel using thread pool
            results = []
            completed = 0
            with ThreadPoolExecutor(max_workers=BATCH_PROCESS_WORKERS) as executor:
                futures = {executor.submit(self.transcode_and_replace_mkv, mkv): mkv
                          for mkv in mkv_files}

                for future in as_completed(futures):
                    mkv_name = futures[future]
                    try:
                        result = future.result(timeout=TRANSCODE_TIMEOUT + 30)  # Extra buffer
                        results.append(result)
                        completed += 1

                        # Update progress
                        self.set_operation_status('transcoding', {
                            'phase': 'Transcoding MKVs',
                            'transcoded': completed,
                            'total': len(mkv_files),
                            'current_file': mkv_name if completed < len(mkv_files) else None
                        })
                    except Exception as exc:
                        logger.exception("Exception transcoding %s: %s", mkv_name, exc)
                        results.append({'success': False, 'error': str(exc)})
                        completed += 1
                        self.set_operation_status('transcoding', {
                            'phase': 'Transcoding MKVs',
                            'transcoded': completed,
                            'total': len(mkv_files)
                        })

            # Calculate statistics
            transcoded = sum(1 for r in results if r.get('success'))
            failed = sum(1 for r in results if not r.get('success'))

            logger.info("Transcoding complete: %d succeeded, %d failed out of %d total",
                       transcoded, failed, len(mkv_files))

            return {
                'total_found': len(mkv_files),
                'transcoded': transcoded,
                'failed': failed,
                'skipped': 0
            }

        except Exception as exc:
            logger.exception("Failed to transcode existing MKVs: %s", exc)
            return {
                'total_found': 0,
                'transcoded': 0,
                'failed': 0,
                'skipped': 0,
                'error': str(exc)
            }

    def _sync_and_process_impl(self) -> Dict[str, Any]:
        """Implementation of sync and process (called with lock held)."""
        known = self._load_known_filenames()
        entries = self.storage.list_files('/', recursive=False)
        on_server = {e['name'] for e in entries if not e['is_dir'] and is_supported(e['name'])}

        to_add = sorted(on_server - {self._basename(k) for k in known})
        limit = self.settings.sync_max_records
        if limit:
            to_add = to_add[:limit]
        to_remove = [k for k in known if self._basename(k) not in on_server]
        logger.debug("Sync summary: server_count=%d, listing_count=%d, to_add=%d, to_remove=%d",
                     len(on_server), len(known), len(to_add), len(to_remove))

        removed = set(to_remove)
        unfilled = self._find_unfilled([k for k in known if k not in removed] + to_add)
        with self._needs_description_lock:
            self.needs_description = unfilled

        self._persist_listing(entries, to_add, to_remove)

        saved, failed, unsupported, exhausted, rate_limited = self._generate_descriptions(unfilled, limit)
        if exhausted:
            logger.warning("%d file(s) used all %d generation attempts and are skipped; retry them from the UI (force description)",
                           exhausted, self.settings.max_generation_attempts)

        self._refresh_duplicate_groups()
        self._cleanup_orphaned_previews()

        result = {
            'added': len(to_add),
            'removed': len(to_remove),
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

    @staticmethod
    def _basename(name: str) -> str:
        return str(name).rstrip('/').split('/')[-1]

    def _load_known_filenames(self) -> List[str]:
        """Filenames of all non-removed memes in the DB (empty when the DB cannot be read)."""
        try:
            with session_scope(self.engine) as session:
                return list(session.exec(select(Meme.filename).where(Meme.status != 'removed')).all())
        except Exception as e:
            logger.warning("Failed to load existing memes from database: %s", e)
            return []

    def _find_unfilled(self, filenames: List[str]) -> List[str]:
        """Subset of `filenames` that has no DB row yet or is not 'filled'."""
        if not filenames:
            return []
        try:
            with session_scope(self.engine) as session:
                rows = session.exec(select(Meme).where(Meme.filename.in_(filenames))).all()
                status_by_name = {m.filename: m.status for m in rows}
            return [k for k in filenames if status_by_name.get(k) != 'filled']
        except Exception:
            logger.exception("Failed to check DB status for unfilled detection")
            return []

    @staticmethod
    def _parse_entry_date(entry: Dict[str, Any]) -> Optional[datetime.datetime]:
        """Best-effort modification time of a WebDAV listing entry."""
        date = entry.get('getlastmodified') or entry.get('modified') or entry.get('creationdate') or entry.get('getcreationdate')
        if not date:
            return None
        if isinstance(date, datetime.datetime):
            return date
        for parse in (email.utils.parsedate_to_datetime, datetime.datetime.fromisoformat):
            try:
                return parse(date)
            except Exception:
                continue
        logger.debug("Failed to parse date %s", date)
        return None

    def _persist_listing(self, entries: List[Dict[str, Any]], to_add: List[str], to_remove: List[str]) -> None:
        """Insert rows for `to_add`, mark `to_remove` as 'removed', then hash the new ones."""
        try:
            entry_by_name = {e['name']: e for e in entries if not e.get('is_dir')}
            added: List[str] = []
            changed: List[Meme] = []  # rows whose search-index entry must follow
            with session_scope(self.engine) as session:
                rows = session.exec(select(Meme).where(Meme.filename.in_(to_add + to_remove))).all() if (to_add or to_remove) else []
                row_by_name = {m.filename: m for m in rows}

                for name in to_add:
                    existing = row_by_name.get(name)
                    if existing is not None:
                        if existing.status == 'removed':
                            # Re-uploaded after being marked 'removed': bring it back right away.
                            existing.status, existing.attempts, existing.last_error = 'pending', 0, None
                            session.add(existing)
                            added.append(name)
                            changed.append(existing)
                        continue
                    meme = Meme(filename=name, status='pending',
                                source_url=f"{self.settings.webdav_url.rstrip('/')}/{self.settings.webdav_path.lstrip('/')}/{name}")
                    created = self._parse_entry_date(entry_by_name.get(name) or {})
                    if created:
                        meme.created_at = created
                    session.add(meme)
                    added.append(name)
                    changed.append(meme)

                for name in to_remove:
                    if name in row_by_name:
                        row_by_name[name].status = 'removed'
                        session.add(row_by_name[name])
                        changed.append(row_by_name[name])
                session.flush()  # new rows get their ids
                index_update = prepare_index_update(changed)  # read now: commit() expires the objects
                session.commit()
            apply_index_update(index_update)  # after the session: no DB connection is held while Whoosh writes

            self._compute_phashes(added)
        except Exception:
            logger.exception("Failed to persist listing changes to DB")

    def _compute_phashes(self, names: List[str]) -> None:
        if not names:
            return
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            pass
        else:
            # Called from inside the app's event loop (startup): asyncio.run() is not possible here,
            # the startup sequence backfills missing hashes afterwards.
            logger.debug("Running loop detected, skipping phash calculation for %d memes", len(names))
            return
        logger.info("Calculating phash for %d newly added memes", len(names))
        for name in names:
            try:
                phash = asyncio.run(compute_and_persist_phash(name, self.storage, self.engine, timestamp=1.0))
                logger.debug("Calculated phash for %s: %s", name, phash or "failed (likely unsupported format)")
            except Exception as e:
                logger.debug("Error calculating phash for %s: %s", name, e)

    def _generate_descriptions(self, unfilled: List[str], limit: Optional[int] = None) -> Tuple[int, int, int, int, bool]:
        """Describe `unfilled` files in parallel; returns (saved, failed, unsupported, exhausted, rate_limited).

        Files that already used MAX_GENERATION_ATTEMPTS are left alone (`exhausted`) until someone forces a
        retry. With a `limit`, at most that many files are attempted, least-tried first, so files that keep
        failing cannot starve the rest.
        """
        saved = failed = 0
        rate_limited = False

        attempts: Dict[str, int] = {}
        marked_unsupported = set()
        if unfilled:
            try:
                with session_scope(self.engine) as session:
                    for name, status, tries in session.exec(
                            select(Meme.filename, Meme.status, Meme.attempts).where(Meme.filename.in_(unfilled))).all():
                        attempts[name] = tries or 0
                        if status == 'unsupported':
                            marked_unsupported.add(name)
            except Exception:
                logger.exception("Failed to load unsupported memes")

        unsupported = sum(1 for name in unfilled if name in marked_unsupported)
        queue = [name for name in unfilled if name not in marked_unsupported
                 and attempts.get(name, 0) < self.settings.max_generation_attempts]
        exhausted = len(unfilled) - unsupported - len(queue)
        if limit:
            queue = sorted(queue, key=lambda name: attempts.get(name, 0))[:limit]  # stable: ties keep listing order

        with ThreadPoolExecutor(max_workers=BATCH_PROCESS_WORKERS) as executor:
            futures = {}
            for name in queue:
                if self.stop_event.is_set():
                    logger.info("Stop requested; aborting generation loop")
                    break
                futures[executor.submit(self._process_single_meme, name)] = name

            for future, name in futures.items():
                try:
                    result = future.result()
                except Exception as exc:
                    logger.exception("Exception in batch processing for %s: %s", name, exc)
                    failed += 1
                    continue
                if result.get('rate_limited'):
                    logger.warning("Rate limit exceeded; pausing batch processing. Will retry on next sync cycle.")
                    rate_limited = True
                    failed += 1
                    break
                if result.get('saved'):
                    saved += 1
                elif result.get('unsupported'):
                    unsupported += 1
                else:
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
            with session_scope(self.engine) as session:
                removed = cleanup_orphaned_cache(set(session.exec(select(Meme.filename)).all()))
            if removed > 0:
                logger.info("Cleaned up %d orphaned cache files after sync", removed)
        except Exception:
            logger.exception("Failed to cleanup orphaned cache after sync_and_process")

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

