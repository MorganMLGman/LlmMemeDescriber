"""Perceptual-hash deduplication endpoints. Memes are addressed by `id` (the SHA-256 of the file)."""
import asyncio
import logging
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Depends, HTTPException, Request
from sqlalchemy import func
from sqlalchemy.engine import Engine
from sqlmodel import select

from ..db_helpers import session_scope
from ..deduplication import (add_pair_exception, compute_and_persist_phash, hamming_distance, list_pair_exceptions,
                             mark_false_positive, merge_duplicates, rebuild_duplicate_groups, remove_pair_exception)
from ..dup_helpers import get_group_members, get_groups_for_meme
from ..models import (DuplicateGroup as DBDuplicateGroup, Meme, MemeDuplicateGroup as DBDupeLink)
from .deps import audit, clean_meme_id, get_engine, get_store, limiter, require_auth
from .schemas import DuplicateGroup, DuplicateInfo, MergeDuplicatesRequest, PairDTO

logger = logging.getLogger(__name__)
router = APIRouter()


def _duplicate_info(meme: Meme, primary_phash: Optional[str] = None) -> DuplicateInfo:
    """Describe a duplicate relative to its primary (hamming distance; 64 = unknown when a hash is missing)."""
    similarity = hamming_distance(primary_phash, meme.phash) if primary_phash and meme.phash else 64
    return DuplicateInfo(id=meme.id, filename=meme.filename, similarity=similarity, preview_url=f"/memes/{meme.id}/preview")


def _primary_info(meme: Meme) -> DuplicateInfo:
    return DuplicateInfo(id=meme.id, filename=meme.filename, similarity=0, preview_url=f"/memes/{meme.id}/preview")


def _pair_json(pair) -> Dict[str, Any]:
    return {"id": pair.id, "a": pair.meme_a, "b": pair.meme_b, "is_false_positive": pair.is_false_positive}


@router.get("/memes/phash-status", tags=["deduplication"])
def get_phash_status(user_info: Dict = Depends(require_auth), engine: Engine = Depends(get_engine)):
    """Get status of perceptual hash initialization. REQUIRES AUTHENTICATION.

    Returns count of memes with/without phash and success rate.
    """
    with session_scope(engine) as session:
        total_count = session.exec(select(func.count()).select_from(Meme)).one()
        with_hash_count = session.exec(select(func.count()).select_from(Meme).where(Meme.phash != None)).one()  # noqa: E711
    success_rate = (with_hash_count / total_count * 100) if total_count > 0 else 0
    return {
        "total_memes": total_count,
        "with_phash": with_hash_count,
        "without_phash": total_count - with_hash_count,
        "success_rate": round(success_rate, 1),
        "status": "ok"
    }


@router.post("/memes/deduplication/analyze", tags=["deduplication"])
@limiter.limit("10/minute")
def analyze_duplicates(request: Request, user_info: Dict = Depends(require_auth), engine: Engine = Depends(get_engine)):
    """Analyze all memes and find duplicate groups using perceptual hashing. REQUIRES AUTHENTICATION.

    Persists groups in `DuplicateGroup` and membership via `MemeDuplicateGroup`.
    Returns dict with total_groups, total_duplicates, and list of duplicate groups.
    """
    with session_scope(engine) as session:
        result = []
        total_duplicates = 0
        for group in rebuild_duplicate_groups(session):
            primary_meme, duplicates = group[0], group[1:]
            total_duplicates += len(duplicates)
            result.append(DuplicateGroup(
                primary=_primary_info(primary_meme),
                duplicates=[_duplicate_info(dup, primary_meme.phash) for dup in duplicates],
            ))

    logger.info("Found %d duplicate groups with %d duplicates, saved to database", len(result), total_duplicates)
    return {"total_groups": len(result), "total_duplicates": total_duplicates, "groups": result}


@router.get("/memes/duplicates-by-group", tags=["deduplication"])
def get_duplicates_by_group(user_info: Dict = Depends(require_auth), engine: Engine = Depends(get_engine)):
    """Get all duplicate groups with their memes. REQUIRES AUTHENTICATION.

    The primary of each group is its largest file. Only groups with at least two memes are returned.
    """
    with session_scope(engine) as session:
        members: Dict[int, List[Meme]] = {}
        for group_id, meme in session.exec(select(DBDupeLink.group_id, Meme).join(Meme, Meme.id == DBDupeLink.meme_id)
                                           .order_by(DBDupeLink.group_id, Meme.filename)).all():
            members.setdefault(group_id, []).append(meme)

        groups_out = []
        for group_id, memes in members.items():
            if len(memes) < 2:
                continue
            groups_out.append({
                "group_id": group_id,
                "count": len(memes),
                "primary_id": max(memes, key=lambda m: m.size).id,
                "memes": [{
                    "id": m.id,
                    "filename": m.filename,
                    "content_type": m.content_type,
                    "phash": m.phash,
                    "preview_url": f"/memes/{m.id}/preview",
                    "size": m.size,
                } for m in memes],
            })

    logger.debug("Returning %d duplicate groups", len(groups_out))
    return {"total_groups": len(groups_out), "groups": groups_out}


@router.get("/memes/{meme_id}/duplicates", tags=["deduplication"])
def get_meme_duplicates(meme_id: str, user_info: Dict = Depends(require_auth), engine: Engine = Depends(get_engine)):
    """Get duplicate memes for a specific meme. REQUIRES AUTHENTICATION.

    Returns list of memes that are visually similar to the given meme.
    Includes hamming distance scores.
    """
    meme_id = clean_meme_id(meme_id)

    with session_scope(engine) as session:
        primary_meme = session.get(Meme, meme_id)
        if not primary_meme:
            raise HTTPException(status_code=404, detail="Meme not found")

        if primary_meme.is_false_positive or not primary_meme.phash:
            return {"primary": None, "duplicates": []}

        other_ids = {other for gid in get_groups_for_meme(session, meme_id)
                     for other in get_group_members(session, gid) if other != meme_id}
        if not other_ids:
            return {"primary": None, "duplicates": []}

        others = session.exec(select(Meme).where(Meme.id.in_(other_ids)).order_by(Meme.filename, Meme.id)).all()
        return {
            "primary": _primary_info(primary_meme),
            "duplicates": [_duplicate_info(other, primary_meme.phash) for other in others],
        }


@router.post("/memes/{meme_id}/recalculate-phash", tags=["deduplication"])
@limiter.limit("20/minute")
async def recalculate_meme_phash(meme_id: str, request: Request, user_info: Dict = Depends(require_auth), engine: Engine = Depends(get_engine), store: Any = Depends(get_store)):
    """Manually recalculate perceptual hash for a meme. REQUIRES AUTHENTICATION.

    Useful for memes whose hash could not be computed at ingest.
    Returns details about the calculation attempt.
    """
    meme_id = clean_meme_id(meme_id)
    if store is None:
        raise HTTPException(status_code=503, detail='Storage is not available')

    with session_scope(engine) as session:
        if session.get(Meme, meme_id) is None:
            raise HTTPException(status_code=404, detail="Meme not found")

    try:
        result = await asyncio.to_thread(compute_and_persist_phash, engine, store, meme_id)
    except Exception as e:
        logger.exception("Failed to recalculate phash for %s: %s", meme_id, e)
        return {"status": "error", "message": f"Error: {str(e)}", "id": meme_id, "error_type": type(e).__name__}

    if not result:
        return {"status": "error", "message": "Failed to calculate phash from the file or persist it", "id": meme_id}

    logger.info("Successfully recalculated phash for %s by user %s", meme_id, user_info.get('sub'))
    audit(engine, user_info, "RECALCULATE_PHASH", request=request, resource=meme_id, details={"phash": result})
    return {"status": "ok", "message": "Phash calculated successfully", "id": meme_id, "phash": result}


@router.post("/memes/{meme_id}/mark-not-duplicate", tags=["deduplication"])
def mark_meme_not_duplicate(meme_id: str, request: Request, user_info: Dict = Depends(require_auth), engine: Engine = Depends(get_engine)):
    """Mark a meme as not a duplicate (false positive). REQUIRES AUTHENTICATION.

    Prevents the meme from appearing in duplicate groups in future analyses.
    """
    meme_id = clean_meme_id(meme_id)

    with session_scope(engine) as session:
        group_ids = get_groups_for_meme(session, meme_id)
        if not group_ids:
            if not mark_false_positive(session, meme_id):
                raise HTTPException(status_code=404, detail="Meme not found")
            meme = session.get(Meme, meme_id)
            response = {"status": "ok", "message": "Meme marked as not duplicate", "meme": meme.to_api()}
        else:
            created = []
            for gid in group_ids:
                for other in get_group_members(session, gid):
                    if other != meme_id:
                        created.append(_pair_json(add_pair_exception(session, meme_id, other)))

            # Take the meme out of its groups, then drop groups that no longer have two members.
            for link in session.exec(select(DBDupeLink).where(DBDupeLink.meme_id == meme_id, DBDupeLink.group_id.in_(group_ids))).all():
                session.delete(link)
            session.commit()
            for gid in group_ids:
                if len(get_group_members(session, gid)) <= 1:
                    group = session.get(DBDuplicateGroup, gid)
                    if group:
                        session.delete(group)  # its remaining link goes with it
            session.commit()
            logger.info("Created %d pairwise exceptions for %s", len(created), meme_id)
            response = {"status": "ok", "message": "Pairwise exceptions created", "created": created}

    logger.info("Marked %s as not duplicate by user %s", meme_id, user_info.get('sub'))
    audit(engine, user_info, "MARK_NOT_DUPLICATE", request=request, resource=meme_id, details={})
    return response


def _merge_request_ids(merge_request: MergeDuplicatesRequest) -> None:
    if not merge_request.duplicate_ids:
        raise HTTPException(status_code=400, detail="primary_id and duplicate_ids are required")


@router.post("/memes/merge-duplicates", tags=["deduplication"])
@limiter.limit("30/minute")
def merge_duplicate_memes(request: Request, merge_request: MergeDuplicatesRequest, user_info: Dict = Depends(require_auth), engine: Engine = Depends(get_engine), store: Any = Depends(get_store)):
    """Merge duplicate memes into the primary meme. REQUIRES AUTHENTICATION.

    Combines metadata (keywords, description) from duplicates into primary.
    Deletes duplicate files from storage and database.
    Primary meme is preserved with merged metadata.
    """
    _merge_request_ids(merge_request)
    if store is None:
        raise HTTPException(status_code=503, detail='Storage is not available')

    with session_scope(engine) as session:
        try:
            merged = merge_duplicates(session, store, merge_request.primary_id, merge_request.duplicate_ids,
                                      merge_metadata=merge_request.merge_metadata,
                                      metadata_sources=merge_request.metadata_sources)
        except OSError as exc:
            raise HTTPException(status_code=500, detail=f"Failed to delete from storage: {exc}")
    if not merged:
        raise HTTPException(status_code=404, detail="Primary meme or duplicates not found")

    logger.info("Merged %d duplicates into %s by user %s", merged, merge_request.primary_id, user_info.get('sub'))
    audit(engine, user_info, "MERGE_DUPLICATES", request=request, resource=merge_request.primary_id, resource_type="meme_group",
          details=f"Merged {merged} duplicates: {','.join(merge_request.duplicate_ids)}")
    return {
        "status": "ok",
        "message": f"Merged {merged} duplicates into {merge_request.primary_id}",
        "primary_id": merge_request.primary_id,
    }


@router.post("/duplicates/pairs", tags=["deduplication"])
@limiter.limit("10/minute")
def create_duplicate_pair(request: Request, pair: PairDTO, user_info: Dict = Depends(require_auth), engine: Engine = Depends(get_engine)):
    with session_scope(engine) as session:
        for meme_id in (pair.meme_a, pair.meme_b):
            if session.get(Meme, meme_id) is None:
                raise HTTPException(status_code=404, detail="Meme not found")
        dup = add_pair_exception(session, pair.meme_a, pair.meme_b)
        result = {"status": "ok", "pair": _pair_json(dup)}
    logger.info("Created duplicate pair %s-%s by user %s", pair.meme_a, pair.meme_b, user_info.get('sub'))
    return result


@router.get("/duplicates/pairs", tags=["deduplication"])
def list_duplicate_pairs(user_info: Dict = Depends(require_auth), engine: Engine = Depends(get_engine)):
    with session_scope(engine) as session:
        out = [_pair_json(r) for r in list_pair_exceptions(session)]
    return {"total": len(out), "pairs": out}


@router.delete("/duplicates/pairs", tags=["deduplication"])
@limiter.limit("10/minute")
def delete_duplicate_pair(request: Request, pair: PairDTO, user_info: Dict = Depends(require_auth), engine: Engine = Depends(get_engine)):
    with session_scope(engine) as session:
        if not remove_pair_exception(session, pair.meme_a, pair.meme_b):
            raise HTTPException(status_code=404, detail="Pair not found")
    logger.info("Deleted duplicate pair %s-%s by user %s", pair.meme_a, pair.meme_b, user_info.get('sub'))
    return {"status": "ok", "deleted": {"a": pair.meme_a, "b": pair.meme_b}}


@router.post("/memes/duplicates/delete-group", tags=["deduplication"])
@limiter.limit("10/minute")
def delete_duplicate_group(request: Request, merge_request: MergeDuplicatesRequest, user_info: Dict = Depends(require_auth), engine: Engine = Depends(get_engine), store: Any = Depends(get_store)):
    """Delete all duplicates in a group except the primary meme. REQUIRES AUTHENTICATION.

    Does not merge metadata - simply deletes all duplicates and keeps the primary.
    """
    _merge_request_ids(merge_request)
    if store is None:
        raise HTTPException(status_code=503, detail='Storage is not available')

    with session_scope(engine) as session:
        try:
            deleted = merge_duplicates(session, store, merge_request.primary_id, merge_request.duplicate_ids, merge_metadata=False)
        except OSError as exc:
            raise HTTPException(status_code=500, detail=f"Failed to delete from storage: {exc}")
    if not deleted:
        raise HTTPException(status_code=404, detail="Primary meme or duplicates not found")

    logger.info("Deleted %d duplicates from group, keeping %s", deleted, merge_request.primary_id)
    audit(engine, user_info, "DELETE_DUPLICATE_GROUP", request=request, resource=merge_request.primary_id, resource_type="meme_group",
          details=f"Deleted {deleted} duplicates: {','.join(merge_request.duplicate_ids)}")
    return {
        "status": "ok",
        "message": f"Deleted {deleted} duplicate(s), kept primary: {merge_request.primary_id}",
        "primary_id": merge_request.primary_id,
        "deleted_count": deleted,
    }
