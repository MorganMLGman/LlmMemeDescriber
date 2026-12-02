"""Deduplication module for finding and merging duplicate memes using perceptual hashing."""

import logging
import datetime
import time
from io import BytesIO
from typing import List, Optional, Set, FrozenSet

import imagehash
from PIL import Image
from sqlalchemy import delete
from sqlalchemy.exc import OperationalError, SQLAlchemyError
from sqlmodel import Session, select

from . import media_tools
from .constants import DUPLICATE_THRESHOLD, INITIAL_DB_BACKOFF, MAX_DB_RETRY_ATTEMPTS, VIDEO_FRAME_TIMESTAMP
from .db_helpers import meme_locks, session_scope
from .models import Meme, Duplicate, DuplicateGroup, MemeDuplicateGroup
from .layout import delete_meme_files
from .object_store import ObjectStore, StorageError
from .search import apply_index_update, prepare_index_update, remove_memes_from_index

logger = logging.getLogger(__name__)


def calculate_phash(data: bytes) -> Optional[str]:
    """Calculate perceptual hash for image data.
    
    Args:
        data: Image bytes to hash
        
    Returns:
        Hex string of perceptual hash, or None on failure
    """
    try:
        if not data:
            logger.warning("Cannot calculate phash: empty data")
            return None
            
        if len(data) < 100:  # Suspiciously small, likely corrupted
            logger.warning("Cannot calculate phash: data too small (%d bytes)", len(data))
            return None
            
        img = Image.open(BytesIO(data))
        
        if img.mode in ('RGBA', 'LA', 'P'):
            background = Image.new('RGB', img.size, (255, 255, 255))
            if img.mode in ('RGBA', 'LA'):
                background.paste(img, mask=img.split()[-1])
            else:
                background.paste(img)
            img = background
        elif img.mode != 'RGB':
            img = img.convert('RGB')
        
        phash = imagehash.phash(img)
        return str(phash)
    except Exception as e:
        logger.debug("Failed to calculate phash: %s", str(e))
        return None


def compute_and_persist_phash(engine, store: ObjectStore, meme_id: str) -> Optional[str]:
    """(Re)compute the perceptual hash of a stored meme and save it; None when the meme or its file is unusable."""
    with session_scope(engine) as session:
        meme = session.get(Meme, meme_id)
        if meme is None:
            return None
        key, content_type, filename = meme.storage_key, meme.content_type, meme.filename
    try:
        phash = phash_of(store.get(key), content_type.startswith("video/"), label=filename)
    except OSError as exc:
        logger.warning("Could not read %s to hash it: %s", meme_id, exc)
        return None
    if phash is None:
        return None
    with session_scope(engine) as session:
        meme = session.get(Meme, meme_id)
        if meme is None:
            return None
        meme.phash = phash
        meme.updated_at = datetime.datetime.now(datetime.timezone.utc)
        session.add(meme)
        session.commit()
    return phash


def hamming_distance(hash1: str, hash2: str) -> int:
    """Calculate Hamming distance between two hash strings (hex format)."""

    if not hash1 or not hash2:
        return 999
    if not isinstance(hash1, str) or not isinstance(hash2, str):
        return 999

    if len(hash1) != 16 or len(hash2) != 16:
        return 999

    try:
        int(hash1, 16)
        int(hash2, 16)
    except ValueError:
        return 999

    try:
        h1 = imagehash.hex_to_hash(hash1)
        h2 = imagehash.hex_to_hash(hash2)
        return h1 - h2
    except (ValueError, TypeError) as e:
        logger.debug(f"Failed to calculate hamming distance for {hash1} and {hash2}: {e}")
        return 999


def phash_of(data: bytes, video: bool, label: str = "media") -> Optional[str]:
    """Perceptual hash of an image, or of one frame of a video; None when nothing can be decoded from `data`."""
    if video:
        try:
            data = media_tools.extract_video_frame(data, VIDEO_FRAME_TIMESTAMP, label=label)
        except IOError as exc:
            logger.debug("Could not extract a frame from %s: %s", label, exc)
            return None
    return calculate_phash(data)


def find_duplicate_groups(session: Session) -> List[List[Meme]]:
    """Find groups of duplicate memes based on perceptual hash."""
    memes = session.exec(
        select(Meme).where(Meme.phash.isnot(None)).order_by(Meme.created_at, Meme.id)
    ).all()

    # Pairs the user marked as "not duplicates"
    exceptions: Set[FrozenSet[str]] = set()
    try:
        for pair in session.exec(select(Duplicate).where(Duplicate.is_false_positive == True)).all():
            exceptions.add(frozenset({pair.meme_a, pair.meme_b}))
    except SQLAlchemyError:
        logger.debug("Failed to load Duplicate exceptions table")

    logger.debug("find_duplicate_groups: Loaded %d memes with phash", len(memes))

    groups: List[List[Meme]] = []
    assigned = set()
    for i, meme1 in enumerate(memes):
        if i in assigned:
            continue

        group = [meme1]
        assigned.add(i)
        for j, meme2 in enumerate(memes[i + 1:], start=i + 1):
            if j in assigned:
                continue
            if frozenset({meme1.id, meme2.id}) in exceptions:
                logger.debug("Skipping pair due to user exception: %s <-> %s", meme1.id, meme2.id)
                continue
            distance = hamming_distance(meme1.phash, meme2.phash)
            if distance <= DUPLICATE_THRESHOLD:
                group.append(meme2)
                assigned.add(j)

        if len(group) > 1:
            groups.append(group)

    logger.debug("find_duplicate_groups: Found %d groups total", len(groups))
    return groups


def rebuild_duplicate_groups(session: Session) -> List[List[Meme]]:
    """Replace the persisted duplicate groups with a fresh analysis; returns the groups (primary first)."""
    session.execute(delete(DuplicateGroup))  # its links go with it
    session.commit()

    groups = [g for g in find_duplicate_groups(session) if g]
    for group in groups:
        db_group = DuplicateGroup()
        session.add(db_group)
        session.flush()  # the group gets its id
        for meme in group:
            session.add(MemeDuplicateGroup(group_id=db_group.id, meme_id=meme.id))
    session.commit()
    return groups


def mark_false_positive(session: Session, meme_id: str) -> bool:
    """Mark a meme as false positive (not a duplicate despite similar hash)."""
    meme = session.get(Meme, meme_id)
    if not meme:
        return False

    meme.is_false_positive = True
    meme.updated_at = datetime.datetime.now(datetime.timezone.utc)
    session.add(meme)
    session.execute(delete(MemeDuplicateGroup).where(MemeDuplicateGroup.meme_id == meme_id))
    session.commit()
    logger.info("Marked %s as false positive and cleared group links", meme_id)
    return True


def _pair_filter(a: str, b: str):
    return ((Duplicate.meme_a == a) & (Duplicate.meme_b == b)) | ((Duplicate.meme_a == b) & (Duplicate.meme_b == a))


def add_pair_exception(session: Session, meme_a: str, meme_b: str) -> Duplicate:
    """Create or return a Duplicate record marking the pair as false positive (either order finds the same row)."""
    existing = session.exec(select(Duplicate).where(_pair_filter(meme_a, meme_b))).first()
    if existing:
        if not existing.is_false_positive:
            existing.is_false_positive = True
            session.add(existing)
            session.commit()
        return existing

    dup = Duplicate(meme_a=meme_a, meme_b=meme_b, is_false_positive=True)
    session.add(dup)
    session.commit()
    session.refresh(dup)
    return dup


def remove_pair_exception(session: Session, meme_a: str, meme_b: str) -> bool:
    existing = session.exec(select(Duplicate).where(_pair_filter(meme_a, meme_b))).first()
    if not existing:
        return False
    session.delete(existing)
    session.commit()
    return True


def list_pair_exceptions(session: Session) -> List[Duplicate]:
    return session.exec(select(Duplicate)).all()


def merge_duplicates(
    engine,
    store: ObjectStore,
    primary_id: str,
    duplicate_ids: List[str],
    merge_metadata: bool = True,
    metadata_sources: Optional[List[str]] = None
) -> int:
    """Merge duplicate memes, keeping the primary and deleting the others (rows and files).

    With `merge_metadata`, keywords and descriptions of the duplicates (only those in `metadata_sources` when
    given) are merged into the primary. The primary is never deleted, even if it is listed among the duplicates.
    Returns how many memes were deleted: 0 when nothing was merged (unknown primary, no listed duplicate exists).
    Everything runs under the memes' locks, on short pooled sessions that are never held while the store is slow.
    Files go before the rows. A duplicate whose files cannot be deleted is left as it was (and contributes no
    metadata); after the others are done a StorageError names it and the call can be repeated. Database errors
    propagate.
    """
    with meme_locks(engine, {primary_id, *duplicate_ids}):
        with session_scope(engine) as session:
            if session.get(Meme, primary_id) is None:
                logger.error("Primary meme %s not found", primary_id)
                return 0
            duplicates = session.exec(
                select(Meme).where(Meme.id.in_([i for i in duplicate_ids if i != primary_id]))
            ).all()
            if not duplicates:
                logger.warning("No duplicate memes found for merge")
                return 0
            doomed = [(dup.id, dup.storage_key) for dup in duplicates]

        # Files first, per duplicate: one whose files cannot be deleted stays untouched (row and metadata) and can be
        # retried, while the others are merged and removed as asked.
        deleted_ids, failed = [], []
        for dup_id, key in doomed:
            try:
                delete_meme_files(store, dup_id, key)
                deleted_ids.append(dup_id)
            except OSError as e:
                logger.error("Failed to delete the files of %s: %s", dup_id, e)
                failed.append(dup_id)

        # The files are gone, so the rows must follow even through a transient database error: retry it here, still
        # under the locks (otherwise the next sync would drop the rows and the metadata with them).
        for attempt in range(MAX_DB_RETRY_ATTEMPTS):
            try:
                index_update = _merge_rows(engine, primary_id, deleted_ids, merge_metadata, metadata_sources)
                break
            except OperationalError:
                if attempt == MAX_DB_RETRY_ATTEMPTS - 1:
                    raise
                time.sleep(INITIAL_DB_BACKOFF * 2 ** attempt)

    remove_memes_from_index(deleted_ids)
    apply_index_update(index_update)
    logger.info("Merged %d duplicates into %s", len(deleted_ids), primary_id)
    if failed:
        raise StorageError(f"Merged {len(deleted_ids)} of {len(deleted_ids) + len(failed)} duplicates; "
                           f"the files of {', '.join(failed)} could not be deleted, try again")
    return len(deleted_ids)


def _merge_rows(engine, primary_id: str, deleted_ids: List[str], merge_metadata: bool,
                metadata_sources: Optional[List[str]]):
    """Merge the metadata of the already-deleted duplicates into the primary and drop their rows, in one transaction.

    Returns the search-index update for the primary.
    """
    with session_scope(engine) as session:
        primary = session.get(Meme, primary_id)
        deleted = session.exec(select(Meme).where(Meme.id.in_(deleted_ids))).all() if deleted_ids else []
        if merge_metadata:
            all_keywords = set()
            all_descriptions = []

            if primary.keywords:
                all_keywords.update(k.strip() for k in primary.keywords.split(','))

            sources_set = set(metadata_sources) if metadata_sources else None
            for dup in deleted:
                if sources_set is not None and dup.id not in sources_set:
                    continue
                if dup.keywords:
                    all_keywords.update(k.strip() for k in dup.keywords.split(','))
                if dup.description and dup.description not in all_descriptions:
                    all_descriptions.append(dup.description)

            if all_keywords:
                primary.keywords = ', '.join(sorted(all_keywords))
            if all_descriptions:
                if primary.description:
                    primary.description = primary.description + '\n---\n' + '\n---\n'.join(all_descriptions)
                else:
                    primary.description = all_descriptions[0]
        session.add(primary)

        for dup in deleted:
            session.delete(dup)  # its group links, pairs and share tokens go with it
        session.flush()

        # A group left with fewer than two members is no group
        for group in session.exec(select(DuplicateGroup)).all():
            members = session.exec(select(MemeDuplicateGroup).where(MemeDuplicateGroup.group_id == group.id)).all()
            if len(members) <= 1:
                session.delete(group)
        index_update = prepare_index_update([primary])  # read before commit() expires the object
        session.commit()
        return index_update


