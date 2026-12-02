"""Perceptual-hash deduplication endpoints."""
import logging
from typing import Any, Dict, Optional

from fastapi import APIRouter, Depends, HTTPException, Request
from sqlalchemy.engine import Engine
from sqlmodel import select

from ..constants import sanitize_filename
from ..db import get_meme_by_filename
from ..db_helpers import session_scope
from ..deduplication import (add_pair_exception, hamming_distance, list_pair_exceptions, mark_false_positive,
                             merge_duplicates, rebuild_duplicate_groups, remove_pair_exception)
from ..dup_helpers import get_group_members, get_groups_for_filename
from ..models import (DuplicateGroup as DBDuplicateGroup, Meme, MemeDuplicateGroup as DBDupeLink)
from ..storage_helpers import compute_and_persist_phash
from .deps import (audit, clean_filename, get_engine, get_storage, limiter, require_auth)
from .schemas import DuplicateGroup, DuplicateInfo, MergeDuplicatesRequest, PairDTO

logger = logging.getLogger(__name__)
router = APIRouter()



def _duplicate_info(filename: str, primary_phash: Optional[str] = None, phash: Optional[str] = None) -> DuplicateInfo:
    """Describe a duplicate relative to its primary (hamming distance; 64 = unknown when a hash is missing)."""
    similarity = hamming_distance(primary_phash, phash) if primary_phash and phash else 64
    return DuplicateInfo(filename=filename, similarity=similarity, preview_url=f"/memes/{filename}/preview")


def _primary_info(filename: str) -> DuplicateInfo:
    return DuplicateInfo(filename=filename, similarity=0, preview_url=f"/memes/{filename}/preview")


@router.get("/memes/phash-status", tags=["deduplication"])
def get_phash_status(user_info: Dict = Depends(require_auth), engine: Engine = Depends(get_engine)):
    """Get status of perceptual hash initialization. REQUIRES AUTHENTICATION.
    
    Returns count of memes with/without phash and success rate.
    """
    try:
        with session_scope(engine) as session:
            total = session.exec(select(Meme)).all()
            total_count = len(total)
            
            with_hash = session.exec(select(Meme).where(Meme.phash != None)).all()
            with_hash_count = len(with_hash)
            
            without_hash_count = total_count - with_hash_count
            success_rate = (with_hash_count / total_count * 100) if total_count > 0 else 0
            
            return {
                "total_memes": total_count,
                "with_phash": with_hash_count,
                "without_phash": without_hash_count,
                "success_rate": round(success_rate, 1),
                "status": "ok"
            }
    except Exception:
        logger.exception("Failed to get phash status")
        raise HTTPException(status_code=500, detail="Failed to get phash status")


@router.post("/memes/deduplication/analyze", tags=["deduplication"])
@limiter.limit("10/minute")
def analyze_duplicates(request: Request, user_info: Dict = Depends(require_auth), engine: Engine = Depends(get_engine)):
    """Analyze all memes and find duplicate groups using perceptual hashing. REQUIRES AUTHENTICATION.

    Calculates phash for all memes and groups visually similar ones.
    Persists groups in `DuplicateGroup` and membership via `MemeDuplicateGroup`.
    Returns dict with total_groups, total_duplicates, and list of duplicate groups.
    """
    try:
        with session_scope(engine) as session:
            result = []
            total_duplicates = 0
            for group in rebuild_duplicate_groups(session):
                primary_meme, duplicates = group[0], group[1:]
                total_duplicates += len(duplicates)
                result.append(DuplicateGroup(
                    primary=_primary_info(primary_meme.filename),
                    duplicates=[_duplicate_info(dup.filename, primary_meme.phash, dup.phash) for dup in duplicates],
                ))

            logger.info(f"Found {len(result)} duplicate groups with {total_duplicates} duplicates, saved to database")
            
            return {
                "total_groups": len(result),
                "total_duplicates": total_duplicates,
                "groups": result
            }
            
    except Exception:
        logger.exception("Failed to analyze duplicates")
        raise HTTPException(status_code=500, detail="Duplicate analysis failed")


def _file_size(storage: Any, filename: str) -> int:
    """Size in bytes from the WebDAV listing, falling back to downloading the file; 0 when unknown."""
    if not storage:
        return 0
    size = 0
    try:
        entries = storage.client.ls(filename)
        if entries and isinstance(entries[0], dict):
            for field in ('getcontentlength', 'size'):
                if field in entries[0]:
                    try:
                        size = int(entries[0][field])
                        break
                    except (ValueError, TypeError) as e:
                        logger.exception(f"Failed to parse file size for {filename}: {e}")
    except Exception as e:
        logger.exception(f"WebDAV ls failed for {filename}: {e}")

    if size == 0:
        try:
            data = storage.download_file(filename)
            size = len(data) if data else 0
        except Exception as e:
            logger.debug(f"Download fallback failed for {filename}: {e}")
    return size


@router.get("/memes/duplicates-by-group", tags=["deduplication"])
def get_duplicates_by_group(user_info: Dict = Depends(require_auth), engine: Engine = Depends(get_engine), storage: Any = Depends(get_storage)):
    """Get all memes grouped by duplicate_group_id. REQUIRES AUTHENTICATION.
    
    Returns list of duplicate groups with all memes in each group.
    Primary is automatically selected as the file with largest size.
    Only includes groups with duplicate_group_id != None and at least 2 memes.
    """
    try:
        with session_scope(engine) as session:
            groups_out = []
            groups = session.exec(select(DBDuplicateGroup)).all()
            for g in groups:
                links = session.exec(select(DBDupeLink).where(DBDupeLink.group_id == g.id)).all()
                filenames = [l.filename for l in links]
                meme_map = {}
                if filenames:
                    rows = session.exec(select(Meme).where(Meme.filename.in_(filenames))).all()
                    meme_map = {m.filename: m for m in rows}

                memes = []
                for l in links:
                    m = meme_map.get(l.filename)
                    file_size = _file_size(storage, l.filename)
                    memes.append({
                        "filename": l.filename,
                        "phash": m.phash if m else None,
                        "preview_url": f"/memes/{l.filename}/preview",
                        "size": file_size,
                    })
                
                if len(memes) >= 2:
                    primary_meme = max(memes, key=lambda x: x['size']) if memes else memes[0]
                    
                    groups_out.append({
                        "group_id": g.id,
                        "count": len(memes),
                        "primary_filename": primary_meme['filename'],
                        "memes": memes
                    })

            logger.debug(f"Returning {len(groups_out)} duplicate groups")
            return {"total_groups": len(groups_out), "groups": groups_out}
    except Exception:
        logger.exception("Failed to get duplicates by group")
        raise HTTPException(status_code=500, detail="Failed to get duplicates")


@router.get("/memes/{filename}/duplicates", tags=["deduplication"])
def get_meme_duplicates(filename: str, user_info: Dict = Depends(require_auth), engine: Engine = Depends(get_engine)):
    """Get duplicate memes for a specific meme. REQUIRES AUTHENTICATION.
    
    Returns list of memes that are visually similar to the given meme.
    Includes hamming distance scores.
    """
    filename = clean_filename(filename)
    
    try:
        with session_scope(engine) as session:
            primary_meme = get_meme_by_filename(session, filename)
            if not primary_meme:
                raise HTTPException(status_code=404, detail="Meme not found")
            
            if primary_meme.is_false_positive or not primary_meme.phash:
                return {"primary": None, "duplicates": []}
            
            group_ids = get_groups_for_filename(session, filename)
            if not group_ids:
                return {"primary": None, "duplicates": []}

            duplicates_info = []
            seen = set()
            for gid in group_ids:
                members = get_group_members(session, gid)
                for mem_fn in members:
                    if mem_fn == filename or mem_fn in seen:
                        continue
                    seen.add(mem_fn)
                    mem = session.exec(select(Meme).where(Meme.filename == mem_fn)).first()
                    duplicates_info.append(_duplicate_info(mem_fn, primary_meme.phash, mem.phash if mem else None))

            return {
                "primary": _primary_info(primary_meme.filename),
                "duplicates": duplicates_info,
            }
    except HTTPException:
        raise
    except Exception:
        logger.exception(f"Failed to get duplicates for {filename}")
        raise HTTPException(status_code=500, detail="Failed to get duplicates")


@router.post("/memes/{filename}/recalculate-phash", tags=["deduplication"])
@limiter.limit("20/minute")
async def recalculate_meme_phash(filename: str, request: Request, user_info: Dict = Depends(require_auth), engine: Engine = Depends(get_engine), storage: Any = Depends(get_storage)):
    """Manually recalculate perceptual hash for a meme. REQUIRES AUTHENTICATION.
    
    Useful for memes that failed during initialization.
    Returns details about the calculation attempt.
    """
    filename = clean_filename(filename)
    
    if not storage:
        raise HTTPException(status_code=503, detail='Storage not configured')
    
    try:
        with session_scope(engine) as session:
            meme = get_meme_by_filename(session, filename)
            if not meme:
                raise HTTPException(status_code=404, detail="Meme not found")
            
            try:
                result = await compute_and_persist_phash(filename, storage, engine, timestamp=1.0)
                if result:
                    logger.info(f"Successfully recalculated phash for {filename} by user {user_info.get('sub')}")
                    
                    # Audit log
                    audit(engine, user_info, "RECALCULATE_PHASH", request=request, resource=filename, details={"phash": result})
                    
                    return {
                        "status": "ok",
                        "message": "Phash calculated successfully",
                        "filename": filename,
                        "phash": result
                    }
                else:
                    return {
                        "status": "error",
                        "message": "Failed to calculate phash from image data or persist it",
                        "filename": filename
                    }
            except Exception as e:
                logger.exception(f"Failed to recalculate phash for {filename}: {e}")
                return {
                    "status": "error",
                    "message": f"Error: {str(e)}",
                    "filename": filename,
                    "error_type": type(e).__name__
                }
    except HTTPException:
        raise
    except Exception:
        logger.exception(f"Failed to recalculate phash for {filename}")
        raise HTTPException(status_code=500, detail="Failed to recalculate phash")


@router.post("/memes/{filename}/mark-not-duplicate", tags=["deduplication"])
def mark_meme_not_duplicate(filename: str, user_info: Dict = Depends(require_auth), engine: Engine = Depends(get_engine)):
    """Mark a meme as not a duplicate (false positive). REQUIRES AUTHENTICATION.
    
    Prevents the meme from appearing in duplicate groups in future analyses.
    """
    filename = clean_filename(filename)
    
    try:
        with session_scope(engine) as session:
            group_ids = get_groups_for_filename(session, filename)
            if not group_ids:
                success = mark_false_positive(session, filename)
                if not success:
                    raise HTTPException(status_code=404, detail="Meme not found")
                meme = session.exec(select(Meme).where(Meme.filename == filename)).first()
                logger.info(f"Marked {filename} as not duplicate by user {user_info.get('sub')}")
                
                # Audit log
                audit(engine, user_info, "MARK_NOT_DUPLICATE", resource=filename, details={})
                if meme:
                    session.refresh(meme)
                    return {"status": "ok", "message": "Meme marked as not duplicate", "meme": meme.model_dump()}
                return {"status": "ok", "message": "Meme marked as not duplicate"}

            created = []
            for gid in group_ids:
                for mem_fn in get_group_members(session, gid):
                    if mem_fn == filename:
                        continue
                    dup = add_pair_exception(session, filename, mem_fn)
                    created.append({"id": dup.id, "a": dup.filename_a, "b": dup.filename_b, "is_false_positive": dup.is_false_positive})

            # Take the meme out of its groups, then drop groups that no longer have two members.
            for link in session.exec(select(DBDupeLink).where(DBDupeLink.filename == filename, DBDupeLink.group_id.in_(group_ids))).all():
                session.delete(link)
            session.commit()
            for gid in group_ids:
                remaining = session.exec(select(DBDupeLink).where(DBDupeLink.group_id == gid)).all()
                if len(remaining) <= 1:
                    for link in remaining:
                        session.delete(link)
                    group = session.exec(select(DBDuplicateGroup).where(DBDuplicateGroup.id == gid)).first()
                    if group:
                        session.delete(group)
            session.commit()

            logger.info(f"Created {len(created)} pairwise exceptions for {filename}")
            return {"status": "ok", "message": "Pairwise exceptions created", "created": created}
    except HTTPException:
        raise
    except Exception:
        logger.exception(f"Failed to mark {filename} as not duplicate")
        raise HTTPException(status_code=500, detail="Failed to mark as not duplicate")


@router.post("/memes/merge-duplicates", tags=["deduplication"])
@limiter.limit("30/minute")
def merge_duplicate_memes(request: Request, merge_request: MergeDuplicatesRequest, user_info: Dict = Depends(require_auth), engine: Engine = Depends(get_engine), storage: Any = Depends(get_storage)):
    """Merge duplicate memes into the primary meme. REQUIRES AUTHENTICATION.
    
    Combines metadata (keywords, description) from duplicates into primary.
    Deletes duplicate files from storage and database.
    Primary meme is preserved with merged metadata.
    """
    if not merge_request.primary_filename or not merge_request.duplicate_filenames:
        raise HTTPException(status_code=400, detail="primary_filename and duplicate_filenames are required")
    
    try:
        merge_request.primary_filename = sanitize_filename(merge_request.primary_filename)
        merge_request.duplicate_filenames = [sanitize_filename(f) for f in merge_request.duplicate_filenames]
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    
    if not storage:
        raise HTTPException(status_code=503, detail='Storage not configured')
    
    try:
        with session_scope(engine) as session:
            success = merge_duplicates(
                session,
                storage,
                merge_request.primary_filename,
                merge_request.duplicate_filenames,
                merge_metadata=merge_request.merge_metadata,
                metadata_sources=merge_request.metadata_sources
            )
            
            if not success:
                raise HTTPException(status_code=404, detail="Primary meme or duplicates not found")
            
            logger.info(f"Merged {len(merge_request.duplicate_filenames)} duplicates into {merge_request.primary_filename} by user {user_info.get('sub')}")
            
            # Audit log
            audit(engine, user_info, "MERGE_DUPLICATES", request=request, resource=merge_request.primary_filename, resource_type="meme_group", details=f"Merged {len(merge_request.duplicate_filenames)} duplicates: {','.join(merge_request.duplicate_filenames)}")
            
            return {
                "status": "ok",
                "message": f"Merged {len(merge_request.duplicate_filenames)} duplicates into {merge_request.primary_filename}",
                "primary_filename": merge_request.primary_filename
            }
    except HTTPException:
        raise
    except Exception:
        logger.exception(f"Failed to merge duplicates into {merge_request.primary_filename}")
        raise HTTPException(status_code=500, detail="Failed to merge duplicates")


@router.post("/duplicates/pairs", tags=["deduplication"])
@limiter.limit("10/minute")
def create_duplicate_pair(request: Request, pair: PairDTO, user_info: Dict = Depends(require_auth), engine: Engine = Depends(get_engine)):
    try:
        a = sanitize_filename(pair.filename_a)
        b = sanitize_filename(pair.filename_b)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))

    try:
        with session_scope(engine) as session:
            dup = add_pair_exception(session, a, b)
            logger.info(f"Created duplicate pair {a}-{b} by user {user_info.get('sub')}")
            return {"status": "ok", "pair": {"id": dup.id, "a": dup.filename_a, "b": dup.filename_b, "is_false_positive": dup.is_false_positive}}
    except Exception:
        logger.exception("Failed to create duplicate pair")
        raise HTTPException(status_code=500, detail="Failed to create duplicate pair")


@router.get("/duplicates/pairs", tags=["deduplication"])
def list_duplicate_pairs(user_info: Dict = Depends(require_auth), engine: Engine = Depends(get_engine)):
    try:
        with session_scope(engine) as session:
            rows = list_pair_exceptions(session)
            out = [{"id": r.id, "a": r.filename_a, "b": r.filename_b, "is_false_positive": r.is_false_positive} for r in rows]
            return {"total": len(out), "pairs": out}
    except Exception:
        logger.exception("Failed to list duplicate pairs")
        raise HTTPException(status_code=500, detail="Failed to list duplicate pairs")


@router.delete("/duplicates/pairs", tags=["deduplication"])
@limiter.limit("10/minute")
def delete_duplicate_pair(request: Request, pair: PairDTO, user_info: Dict = Depends(require_auth), engine: Engine = Depends(get_engine)):
    try:
        a = sanitize_filename(pair.filename_a)
        b = sanitize_filename(pair.filename_b)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))

    try:
        with session_scope(engine) as session:
            ok = remove_pair_exception(session, a, b)
            if not ok:
                raise HTTPException(status_code=404, detail="Pair not found")
            logger.info(f"Deleted duplicate pair {a}-{b} by user {user_info.get('sub')}")
            return {"status": "ok", "deleted": {"a": a, "b": b}}
    except HTTPException:
        raise
    except Exception:
        logger.exception("Failed to delete duplicate pair")
        raise HTTPException(status_code=500, detail="Failed to delete duplicate pair")


@router.post("/memes/duplicates/delete-group", tags=["deduplication"])
@limiter.limit("10/minute")
def delete_duplicate_group(request: Request, merge_request: MergeDuplicatesRequest, user_info: Dict = Depends(require_auth), engine: Engine = Depends(get_engine), storage: Any = Depends(get_storage)):
    """Delete all duplicates in a group except the primary meme. REQUIRES AUTHENTICATION.
    
    Does not merge metadata - simply deletes all duplicates and keeps the primary.
    """
    if not merge_request.primary_filename or not merge_request.duplicate_filenames:
        raise HTTPException(status_code=400, detail="primary_filename and duplicate_filenames are required")
    
    try:
        merge_request.primary_filename = sanitize_filename(merge_request.primary_filename)
        merge_request.duplicate_filenames = [sanitize_filename(f) for f in merge_request.duplicate_filenames]
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    
    if not storage:
        raise HTTPException(status_code=503, detail='Storage not configured')
    
    try:
        with session_scope(engine) as session:
            # Delete all duplicates without merging metadata
            success = merge_duplicates(
                session,
                storage,
                merge_request.primary_filename,
                merge_request.duplicate_filenames,
                merge_metadata=False  # Don't merge metadata, just delete
            )
            
            if not success:
                raise HTTPException(status_code=404, detail="Primary meme or duplicates not found")
            
            logger.info(f"Deleted {len(merge_request.duplicate_filenames)} duplicates from group, keeping {merge_request.primary_filename}")
            
            # Audit log
            audit(engine, user_info, "DELETE_DUPLICATE_GROUP", request=request, resource=merge_request.primary_filename, resource_type="meme_group", details=f"Deleted {len(merge_request.duplicate_filenames)} duplicates: {','.join(merge_request.duplicate_filenames)}")
            
            return {
                "status": "ok",
                "message": f"Deleted {len(merge_request.duplicate_filenames)} duplicate(s), kept primary: {merge_request.primary_filename}",
                "primary_filename": merge_request.primary_filename,
                "deleted_count": len(merge_request.duplicate_filenames)
            }
    except HTTPException:
        raise
    except Exception:
        logger.exception("Failed to delete duplicate group")
        raise HTTPException(status_code=500, detail="Failed to delete duplicate group")
