"""Putting files into the library and keeping the object store and the database in step.

A meme is identified by the SHA-256 of the file as stored. Files arrive either through `ingest` directly or by being
dropped into the store's `inbox/` folder, which the worker empties with `scan_inbox`. Everything the store holds
lives under one of four prefixes: inbox/ (waiting), originals/ (the library), previews/ (thumbnails, disposable),
rejected/ (inbox files that could not be ingested, kept for the operator to look at).
"""
import datetime
import hashlib
import logging
from dataclasses import dataclass
from typing import Optional, Set

from sqlmodel import select

from . import media_tools
from .constants import INBOX_SETTLE_SECONDS, MAX_FILENAME_LENGTH, get_extension, get_mime_type, is_supported, is_video, sanitize_filename
from .db_helpers import meme_locks, session_scope
from .deduplication import phash_of
from .layout import (INBOX_PREFIX, ORIGINALS_PREFIX, PREVIEWS_PREFIX, REJECTED_PREFIX, UPLOADS_PREFIX,
                     delete_meme_files, original_key)
from .models import Meme
from .object_store import ObjectStore, StorageError
from .search import apply_index_update, prepare_index_update, remove_memes_from_index

logger = logging.getLogger(__name__)

class IngestError(Exception):
    """The file cannot become a meme (wrong type, undecodable, unconvertible); retrying will not help."""


@dataclass(frozen=True)
class IngestResult:
    meme_id: str
    created: bool  # False: this exact file was already in the library


def ingest(engine, store: ObjectStore, data: bytes, filename: str) -> IngestResult:
    """Add one file to the library. `filename` becomes the display name.

    An .mkv is converted to mp4 first (the AI service does not take mkv), so what is stored and hashed is the mp4.
    Raises IngestError for a file that can never be a meme. A file that is already in the library is not stored
    again: its existing id comes back with `created=False`.
    """
    try:
        name = sanitize_filename(filename)
    except ValueError as exc:
        raise IngestError(str(exc)) from exc
    if not is_supported(name):
        raise IngestError(f"Unsupported file type: {name}")

    if get_extension(name) == "mkv":
        try:
            data = media_tools.transcode_mkv_to_mp4(data, label=name)
        except IOError as exc:
            raise IngestError(f"Could not convert {name} to mp4: {exc}") from exc
        name = name.rsplit(".", 1)[0][: MAX_FILENAME_LENGTH - 4] + ".mp4"

    # Decoding a frame doubles as validation: a file that has none is not an image or video we can describe.
    phash = phash_of(data, is_video(name), label=name)
    if phash is None:
        raise IngestError(f"{name} is not a readable image or video")

    extension = get_extension(name)
    content_type = get_mime_type(extension)
    meme_id = hashlib.sha256(data).hexdigest()
    key = original_key(meme_id, extension)

    with meme_locks(engine, [meme_id]):  # a concurrent ingest, delete or merge of this file waits here
        with session_scope(engine) as session:
            existing = session.get(Meme, meme_id)
            existing_key = existing.storage_key if existing is not None else None
        if existing_key is not None:
            if not store.exists(existing_key):  # the row outlived its file: the file coming in again restores it
                store.put(existing_key, data, content_type=content_type)
                logger.info("Restored the missing file of %s", meme_id)
            return IngestResult(meme_id, created=False)

        store.put(key, data, content_type=content_type)
        meme = Meme(id=meme_id, filename=name, storage_key=key, content_type=content_type, size=len(data),
                    phash=phash, status="pending")
        with session_scope(engine) as session:
            session.add(meme)
            session.flush()
            index_update = prepare_index_update([meme])  # read before commit() expires the object
            session.commit()
    apply_index_update(index_update)
    logger.info("Ingested %s as %s (%d bytes)", name, meme_id, len(data))
    return IngestResult(meme_id, created=True)


@dataclass(frozen=True)
class DeletedMeme:
    id: str
    filename: str


def delete_meme(engine, store: ObjectStore, meme_id: str) -> Optional[DeletedMeme]:
    """Delete a meme: its files, its row (with group links, pairs and share tokens) and its search entry.

    Files go first, under the meme's lock: if the files cannot be removed (OSError) nothing else changes and the
    call can simply be repeated. Returns None when there is no such meme.
    """
    with meme_locks(engine, [meme_id]):
        with session_scope(engine) as session:
            meme = session.get(Meme, meme_id)
            if meme is None:
                return None
            deleted, key = DeletedMeme(meme.id, meme.filename), meme.storage_key
        delete_meme_files(store, meme_id, key)
        with session_scope(engine) as session:
            row = session.get(Meme, meme_id)
            if row is not None:
                session.delete(row)  # links, pairs and share tokens go with it
                session.commit()
    remove_memes_from_index([meme_id])
    return deleted


@dataclass
class InboxResult:
    added: int = 0
    duplicates: int = 0
    rejected: int = 0
    failed: int = 0  # left in the inbox for the next cycle (storage trouble)
    waiting: int = 0  # still being written, or beyond this cycle's limit


def scan_inbox(engine, store: ObjectStore, limit: Optional[int] = None, settle_seconds: float = INBOX_SETTLE_SECONDS,
               now: Optional[datetime.datetime] = None) -> InboxResult:
    """Ingest the files waiting in `inbox/` and remove them from it; at most `limit` new memes per call.

    Files that can never be memes move to `rejected/`; a transient storage failure leaves the file where it is.
    """
    now = now or datetime.datetime.now(datetime.timezone.utc)
    result = InboxResult()
    for info in sorted(store.list(INBOX_PREFIX), key=lambda o: o.key):
        if not info.key.startswith(UPLOADS_PREFIX) and (now - info.last_modified).total_seconds() < settle_seconds:
            result.waiting += 1
            continue
        if limit and result.added >= limit:
            result.waiting += 1
            continue
        name = info.key[len(INBOX_PREFIX):].rsplit("/", 1)[-1]
        try:
            outcome = ingest(engine, store, store.get(info.key), name)
        except IngestError as exc:
            logger.warning("Rejecting %s: %s", info.key, exc)
            try:
                store.put(REJECTED_PREFIX + info.key[len(INBOX_PREFIX):], store.get(info.key))
                store.delete(info.key)
                result.rejected += 1
            except (OSError, StorageError):
                logger.exception("Could not move %s to rejected/", info.key)
                result.failed += 1
            continue
        except Exception:
            logger.exception("Could not ingest %s; it stays in the inbox", info.key)
            result.failed += 1
            continue
        if outcome.created:
            result.added += 1
        else:
            result.duplicates += 1
        try:
            store.delete(info.key)
        except OSError:
            # The meme exists, so it is counted above; the leftover is retried (as a duplicate) by the next scan.
            logger.exception("Ingested %s but could not remove it from the inbox", info.key)
            result.failed += 1
    return result


def drop_memes_without_files(engine, store: ObjectStore) -> int:
    """Delete the rows of memes whose file is gone from `originals/`; returns how many.

    An empty `originals/` while rows exist is taken to mean a misconfigured or unmounted store, not a deleted
    library, so nothing is touched then.
    """
    # Rows first, files second: a meme ingested in between is missing from `rows`, so it cannot be mistaken for lost.
    with session_scope(engine) as session:
        rows = session.exec(select(Meme.id, Meme.storage_key)).all()
    present: Set[str] = {o.key for o in store.list(ORIGINALS_PREFIX)}
    if rows and not present:
        logger.error("originals/ is empty but the database lists %d memes; not removing anything. "
                     "Is the media volume mounted / the bucket correct?", len(rows))
        return 0
    gone = [meme_id for meme_id, key in rows if key not in present]
    removed = []
    for meme_id in sorted(gone):
        with meme_locks(engine, [meme_id]):
            with session_scope(engine) as session:
                row = session.get(Meme, meme_id)
                key = row.storage_key if row is not None else None
            if key is None or store.exists(key):  # re-checked under the lock: an ingest may have restored it
                continue
            with session_scope(engine) as session:
                row = session.get(Meme, meme_id)
                if row is not None:
                    session.delete(row)  # links, pairs and share tokens go with it
                    session.commit()
                    removed.append(meme_id)
    if removed:
        remove_memes_from_index(removed)
        logger.warning("Removed %d meme(s) whose file is no longer in the store", len(removed))
    return len(removed)


def delete_orphan_previews(engine, store: ObjectStore) -> int:
    """Delete thumbnails of memes that no longer exist; returns how many."""
    with session_scope(engine) as session:
        known = set(session.exec(select(Meme.id)).all())
    removed = 0
    for info in store.list(PREVIEWS_PREFIX):
        meme_id = info.key[len(PREVIEWS_PREFIX):].split("_", 1)[0]
        if meme_id not in known:
            store.delete(info.key)
            removed += 1
    return removed
