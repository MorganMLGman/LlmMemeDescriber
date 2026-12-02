"""Meme CRUD, search and previews."""
import datetime
import logging
from io import BytesIO
from typing import Any, Dict, Optional

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import StreamingResponse
from sqlalchemy import desc
from sqlalchemy.engine import Engine
from sqlmodel import select

from ..constants import DEFAULT_LIST_LIMIT, DEFAULT_OFFSET, DEFAULT_SEARCH_LIMIT, MAX_FILENAME_LENGTH, MIN_SEARCH_QUERY_LENGTH, PREVIEW_SIZE, is_image, is_video
from ..db import get_meme_by_filename
from ..db_helpers import session_scope
from ..media import aget_or_generate_preview
from ..models import Meme
from ..search import add_meme_to_index, remove_meme_from_index, search_memes as whoosh_search
from .deps import (audit, clean_filename, get_app_instance, get_engine, get_storage, limiter,
                   require_auth)
from .schemas import UpdateMemeRequest

logger = logging.getLogger(__name__)
router = APIRouter()


@router.get("/memes", tags=["memes"])
def list_memes(limit: int = DEFAULT_LIST_LIMIT, offset: int = DEFAULT_OFFSET, status: Optional[str] = None, sort: str = "-created_at", user_info: Dict = Depends(require_auth), request: Request = None, engine: Engine = Depends(get_engine)):
    """List memes with optional filtering and sorting (excludes removed). REQUIRES AUTHENTICATION."""
    logger.debug(f"list_memes called: limit={limit}, offset={offset}, status={status}, sort={sort}")
    
    # Audit log
    audit(engine, user_info, "LIST_MEMES", request=request, details={"limit": limit, "offset": offset, "status": status, "sort": sort})
    
    try:
        with session_scope(engine) as session:
            q = select(Meme).where(Meme.status != 'removed')
            
            if status:
                q = q.where(Meme.status == status)

            _ALLOWED_SORT_FIELDS = {"created_at", "updated_at", "status", "filename", "category", "description"}
            sort_field = sort[1:] if sort.startswith("-") else sort
            if sort_field not in _ALLOWED_SORT_FIELDS:
                raise HTTPException(status_code=400, detail=f"Invalid sort field: {sort_field}. Allowed: {', '.join(sorted(_ALLOWED_SORT_FIELDS))}")
            if sort.startswith("-"):
                q = q.order_by(desc(getattr(Meme, sort_field)))
            else:
                q = q.order_by(getattr(Meme, sort_field))
            
            q = q.limit(limit).offset(offset)
            rows = session.exec(q).all()
            
            logger.debug(f"Query returned {len(rows)} rows")
            
            result = []
            for r in rows:
                meme_dict = r.to_api()
                if len(result) == 0:
                    logger.debug(f"First meme keys: {meme_dict.keys()}")
                    logger.debug(f"First meme phash: {meme_dict.get('phash')}")
                result.append(meme_dict)
            
            logger.debug(f"Returning {len(result)} memes")
            return result
    except Exception as e:
        logger.exception("Error in list_memes")
        raise HTTPException(status_code=500, detail=f"List memes failed: {str(e)}")


@router.get("/memes/search/by-keywords", tags=["memes"])
def search_memes(q: str = "", limit: int = DEFAULT_SEARCH_LIMIT, offset: int = DEFAULT_OFFSET, user_info: Dict = Depends(require_auth)):
    """Full-text search memes using Whoosh. REQUIRES AUTHENTICATION.
    
    Searches across: filename, keywords, description, category, text_in_image (OCR)
    Results ordered by relevance (Whoosh score).
    Pagination with limit and offset.
    """
    if not q or len(q) < MIN_SEARCH_QUERY_LENGTH:
        return []
    
    results = whoosh_search(q, limit=limit + offset, offset=0)
    
    paginated_results = results[offset : offset + limit]
    
    return paginated_results


@router.get("/memes/{filename}", tags=["memes"])
def get_meme_detail(filename: str, user_info: Dict = Depends(require_auth), engine: Engine = Depends(get_engine)):
    """Get detailed info about a specific meme. REQUIRES AUTHENTICATION."""
    if not filename or len(filename) > MAX_FILENAME_LENGTH:
        raise HTTPException(status_code=400, detail="Invalid filename")
    
    with session_scope(engine) as session:
        m = get_meme_by_filename(session, filename)
        if not m:
            raise HTTPException(status_code=404, detail="Meme not found")
        meme_dict = m.to_api()
        return meme_dict


@router.post("/memes/{filename}/force-description", tags=["memes"])
def force_description_generation(filename: str, request: Request, user_info: Dict = Depends(require_auth), engine: Engine = Depends(get_engine), app_instance: Any = Depends(get_app_instance)):
    """Force generation of description for a meme, bypassing attempt limits.
    
    Resets attempts counter and triggers immediate generation.
    """
    filename = clean_filename(filename)
    
    if app_instance is None:
        raise HTTPException(status_code=503, detail="Application not fully initialized")
    
    try:
        converted_from = None
        if filename.lower().endswith('.mkv'):
            # Gemini rejects video/mkv: convert first, exactly as the worker does (the row becomes the .mp4).
            # This happens before anything is reset or audited, so a refused request (409) changes nothing.
            with session_scope(engine) as session:
                if not get_meme_by_filename(session, filename):
                    raise HTTPException(status_code=404, detail="Meme not found")
            converted = app_instance.transcode_mkv_exclusively(filename)
            if not converted['success']:
                raise HTTPException(status_code=409 if converted.get('busy') else 500,
                                    detail=f"Transcoding failed: {converted.get('error')}")
            converted_from, filename = filename, converted['new_filename']

        with session_scope(engine) as session:
            m = get_meme_by_filename(session, filename)
            if not m:
                raise HTTPException(status_code=404, detail="Meme not found")
            
            m.attempts = 0
            m.last_error = None
            m.status = 'pending'
            m.updated_at = datetime.datetime.now(datetime.timezone.utc)
            session.add(m)
            session.commit()
            logger.info("Reset attempts for %s; forcing description generation", filename)
            
            # Audit log
            audit(engine, user_info, "FORCE_DESCRIPTION_GENERATION", request=request, resource=filename,
                  details={"converted_from": converted_from} if converted_from else {})

        result = app_instance.generate_description(filename)
        
        if result.get('rate_limited'):
            with session_scope(engine) as session:
                m = get_meme_by_filename(session, filename)
                if m:
                    m.last_error = "rate_limited"  # not an attempt: generate_description already recorded it without counting
                    m.updated_at = datetime.datetime.now(datetime.timezone.utc)
                    session.add(m)
                    session.commit()
            
            raise HTTPException(status_code=429, detail="Rate limit exceeded; will retry on next sync cycle")
        
        if result and not result.get('rate_limited'):
            try:
                with session_scope(engine) as session:
                    m = get_meme_by_filename(session, filename)
                    if m:
                        m.apply_description(result)
                        session.add(m)
                        session.commit()
                        session.refresh(m)
                        logger.info("Saved forced description for %s", filename)
                        
                        try:
                            add_meme_to_index(m)
                        except Exception:
                            logger.exception("Failed to update search index for %s", filename)
                        
                        meme_dict = m.to_api()
                        return meme_dict
            except Exception as e:
                logger.exception("Failed to save forced description for %s: %s", filename, e)
                raise HTTPException(status_code=500, detail=f"Failed to save description: {str(e)}")
        
        with session_scope(engine) as session:
            m = get_meme_by_filename(session, filename)
            if m:
                meme_dict = m.to_api()
                meme_dict['force_generation_attempted'] = True
                return meme_dict
        
        raise HTTPException(status_code=500, detail="Failed to generate description")
    except HTTPException:
        raise
    except Exception as e:
        logger.exception("Error during forced description generation for %s: %s", filename, e)
        raise HTTPException(status_code=500, detail=f"Force generation failed: {str(e)}")


@router.patch("/memes/{filename}", tags=["memes"])
def update_meme(filename: str, request_body: UpdateMemeRequest, http_request: Request, user_info: Dict = Depends(require_auth), engine: Engine = Depends(get_engine)):
    """Update meme metadata (category, keywords, description). REQUIRES AUTHENTICATION and CSRF token. Only provided fields are updated."""
    filename = clean_filename(filename)

    with session_scope(engine) as session:
        m = get_meme_by_filename(session, filename)
        if not m:
            raise HTTPException(status_code=404, detail="Meme not found")

        if request_body.category is not None:
            m.category = request_body.category
        if request_body.keywords is not None:
            m.keywords = request_body.keywords
        if request_body.description is not None:
            m.description = request_body.description

        m.updated_at = datetime.datetime.now(datetime.timezone.utc)

        session.add(m)
        session.commit()
        session.refresh(m)
        logger.info("Updated meme %s by user %s", filename, user_info.get('sub'))

        # Audit log
        audit(engine, user_info, "PATCH_MEME", request=http_request, resource=filename, resource_type="meme", details=str(request_body.model_dump()))
        
        try:
            add_meme_to_index(m)
        except Exception:
            logger.exception("Failed to update search index for %s", filename)
        
        meme_dict = m.to_api()
        return meme_dict


@router.delete("/memes/{filename}", tags=["memes"])
@limiter.limit("10/hour")
async def remove_meme(filename: str, request: Request, user_info: Dict = Depends(require_auth), engine: Engine = Depends(get_engine), storage: Any = Depends(get_storage)):
    """Delete a meme from database and WebDAV storage. REQUIRES AUTHENTICATION and CSRF token."""
    filename = clean_filename(filename)
    
    
    with session_scope(engine) as session:
        m = get_meme_by_filename(session, filename)
        if not m:
            raise HTTPException(status_code=404, detail="Meme not found")
    
    if storage:
        try:
            await getattr(storage, 'async_delete_file', storage.delete_file)(filename)
            logger.info("Deleted %s from WebDAV storage by user %s", filename, user_info.get('sub'))
        except Exception as exc:
            logger.exception("Failed to delete %s from WebDAV: %s", filename, exc)
            raise HTTPException(status_code=500, detail=f"Failed to delete from storage: {exc}")
    
    try:
        with session_scope(engine) as session:
            m = session.exec(select(Meme).where(Meme.filename == filename)).first()
            if m:
                meme_id = m.id
                session.delete(m)
                session.commit()
                remove_meme_from_index(meme_id)
                logger.info("Deleted %s from database by user %s", filename, user_info.get('sub'))
                # Audit log
                audit(engine, user_info, "DELETE_MEME", request=request, resource=filename, resource_type="meme")
    except Exception as exc:
        logger.exception("Failed to delete %s from database: %s", filename, exc)
        raise HTTPException(status_code=500, detail=f"Failed to delete from database: {exc}")
    
    return {"status": "deleted", "filename": filename}


@router.get("/memes/{filename}/preview", tags=["memes"])
async def preview_meme(filename: str, size: int = PREVIEW_SIZE, user_info: Dict = Depends(require_auth), storage: Any = Depends(get_storage)):
    """Get a thumbnail preview of a meme (resized). Supports images and videos (extracts first frame). REQUIRES AUTHENTICATION.
    
    For videos, extracts the first frame at 1 second mark and returns as JPEG.
    For images, resizes and returns as JPEG.
    Previews are cached to /data/previews for fast repeated access.
    """
    filename = clean_filename(filename)
    
    if not storage:
        raise HTTPException(status_code=503, detail='Storage not configured')
    
    if not (is_image(filename) or is_video(filename)):
        raise HTTPException(status_code=400, detail='File type is not supported for preview')
    
    is_vid = is_video(filename)
    preview_bytes = await aget_or_generate_preview(filename, is_vid, storage, size)
    ctype = 'image/jpeg'
    logger.debug('Served preview for %s', filename)
    return StreamingResponse(BytesIO(preview_bytes), media_type=ctype)
