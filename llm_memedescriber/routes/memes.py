"""Meme CRUD, search and previews. Memes are addressed by `id` (the SHA-256 of the file), never by file name."""
import asyncio
import datetime
import logging
import uuid
from io import BytesIO
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Depends, File, HTTPException, Query, Request, UploadFile
from fastapi.responses import StreamingResponse
from PIL import UnidentifiedImageError
from sqlalchemy import desc
from sqlalchemy.engine import Engine
from sqlmodel import select

from ..config import Settings
from ..constants import (DEFAULT_LIST_LIMIT, DEFAULT_OFFSET, DEFAULT_SEARCH_LIMIT, MIN_SEARCH_QUERY_LENGTH,
                         PREVIEW_SIZE, MAX_UPLOAD_FILES, get_extension, is_supported, sanitize_filename)
from ..db_helpers import session_scope
from ..ingest import IngestError, delete_meme, ingest
from ..layout import UPLOADS_PREFIX
from ..models import Meme
from ..object_store import StorageError
from ..previews import get_preview
from ..search import add_meme_to_index, search_memes as whoosh_search
from .deps import (audit, clean_meme_id, get_app_instance, get_engine, get_settings, get_store, limiter,
                   require_auth)
from .schemas import UpdateMemeRequest

logger = logging.getLogger(__name__)
router = APIRouter()

_ALLOWED_SORT_FIELDS = {"created_at", "updated_at", "status", "filename", "category", "description", "size"}


def _load_meme(engine: Engine, meme_id: str) -> Meme:
    """The meme row, detached from its session; 404 when there is none."""
    with session_scope(engine) as session:
        meme = session.get(Meme, clean_meme_id(meme_id))
        if meme is None:
            raise HTTPException(status_code=404, detail="Meme not found")
        session.expunge(meme)
        return meme


@router.get("/memes", tags=["memes"])
def list_memes(limit: int = Query(DEFAULT_LIST_LIMIT, ge=0), offset: int = Query(DEFAULT_OFFSET, ge=0), status: Optional[str] = None, sort: str = "-created_at", user_info: Dict = Depends(require_auth), request: Request = None, engine: Engine = Depends(get_engine)):
    """List memes with optional filtering and sorting. REQUIRES AUTHENTICATION."""
    sort_field = sort[1:] if sort.startswith("-") else sort
    if sort_field not in _ALLOWED_SORT_FIELDS:
        raise HTTPException(status_code=400, detail=f"Invalid sort field: {sort_field}. Allowed: {', '.join(sorted(_ALLOWED_SORT_FIELDS))}")

    audit(engine, user_info, "LIST_MEMES", request=request, details={"limit": limit, "offset": offset, "status": status, "sort": sort})

    with session_scope(engine) as session:
        q = select(Meme)
        if status:
            q = q.where(Meme.status == status)
        column = getattr(Meme, sort_field)
        q = q.order_by(desc(column) if sort.startswith("-") else column, Meme.id).limit(limit).offset(offset)
        return [m.to_api() for m in session.exec(q).all()]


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
    return results[offset : offset + limit]


@router.post("/memes", tags=["memes"])
@limiter.limit("30/minute")
async def upload_memes(request: Request, files: Optional[List[UploadFile]] = File(None), user_info: Dict = Depends(require_auth), engine: Engine = Depends(get_engine), store: Any = Depends(get_store), settings: Settings = Depends(get_settings), app_instance: Any = Depends(get_app_instance)):
    """Add files to the library (multipart, one `files` part per file). REQUIRES AUTHENTICATION and CSRF token.

    Per file: `created` (new meme), `exists` (the identical file is already in the library), `queued` (an .mkv: converting
    takes long, so it waits in the inbox for the next sync), `rejected` with the reason, or `failed` (the storage had
    trouble: send it again). One file failing does not stop the others.
    """
    if not files:
        raise HTTPException(status_code=400, detail="No file was sent (field name: files)")
    if len(files) > MAX_UPLOAD_FILES:
        raise HTTPException(status_code=413, detail=f"Too many files in one request (limit {MAX_UPLOAD_FILES})")
    if store is None:
        raise HTTPException(status_code=503, detail='Storage is not available')

    results = []
    try:
        for upload in files:
            results.append(await _add_upload(upload, engine, store, settings))
    finally:  # whatever was added before an unexpected error is still audited and still gets described
        tally = {status: sum(r["status"] == status for r in results)
                 for status in ("created", "exists", "queued", "rejected", "failed")}
        logger.info("Upload by %s: %s", user_info.get('sub'), tally)
        audit(engine, user_info, "UPLOAD_MEMES", request=request, resource_type="meme", details=tally)
        if (tally["created"] or tally["queued"]) and hasattr(app_instance, "request_sync"):
            app_instance.request_sync()  # describe the new memes now, not at the end of the interval
    return {"results": results}


async def _add_upload(upload: UploadFile, engine: Engine, store: Any, settings: Settings) -> Dict[str, Any]:
    """The outcome of adding one uploaded file (see `upload_memes` for the statuses)."""
    shown = upload.filename or "unnamed"
    try:
        name = sanitize_filename(shown)
    except ValueError as exc:
        return {"filename": shown, "status": "rejected", "error": str(exc)}
    if not is_supported(name):
        return {"filename": shown, "status": "rejected", "error": f"Unsupported file type: {name}"}
    if upload.size is not None and upload.size > settings.max_upload_bytes:
        return {"filename": shown, "status": "rejected",
                "error": f"File too large (limit {settings.max_upload_bytes // (1024 * 1024)} MB)"}
    data = await upload.read()
    try:
        if get_extension(name) == "mkv":
            await asyncio.to_thread(store.put, f"{UPLOADS_PREFIX}{uuid.uuid4().hex}/{name}", data)
            return {"filename": shown, "status": "queued"}
        outcome = await asyncio.to_thread(ingest, engine, store, data, name)
        return {"filename": shown, "status": "created" if outcome.created else "exists", "id": outcome.meme_id}
    except IngestError as exc:
        return {"filename": shown, "status": "rejected", "error": str(exc)}
    except OSError as exc:
        logger.error("Storage error while adding %s: %s", name, exc)
        return {"filename": shown, "status": "failed", "error": "Storage error, try again"}


@router.get("/memes/{meme_id}", tags=["memes"])
def get_meme_detail(meme_id: str, user_info: Dict = Depends(require_auth), engine: Engine = Depends(get_engine)):
    """Get detailed info about a specific meme. REQUIRES AUTHENTICATION."""
    return _load_meme(engine, meme_id).to_api()


@router.post("/memes/{meme_id}/force-description", tags=["memes"])
def force_description_generation(meme_id: str, request: Request, user_info: Dict = Depends(require_auth), engine: Engine = Depends(get_engine), app_instance: Any = Depends(get_app_instance)):
    """Force generation of description for a meme, bypassing attempt limits.

    Resets attempts counter and triggers immediate generation.
    """
    meme_id = clean_meme_id(meme_id)
    if app_instance is None:
        raise HTTPException(status_code=503, detail="Application not fully initialized")

    with session_scope(engine) as session:
        m = session.get(Meme, meme_id)
        if not m:
            raise HTTPException(status_code=404, detail="Meme not found")
        m.attempts = 0
        m.last_error = None
        m.status = 'pending'
        m.updated_at = datetime.datetime.now(datetime.timezone.utc)
        session.add(m)
        session.commit()
    logger.info("Reset attempts for %s; forcing description generation", meme_id)
    audit(engine, user_info, "FORCE_DESCRIPTION_GENERATION", request=request, resource=meme_id)

    try:
        result = app_instance.generate_description(meme_id)
    except Exception as e:
        logger.exception("Error during forced description generation for %s: %s", meme_id, e)
        raise HTTPException(status_code=500, detail=f"Force generation failed: {str(e)}")

    if result.get('rate_limited'):
        # generate_description already recorded it without counting an attempt
        raise HTTPException(status_code=429, detail="Rate limit exceeded; will retry on next sync cycle")

    with session_scope(engine) as session:
        m = session.get(Meme, meme_id)
        if m is None:
            raise HTTPException(status_code=404, detail="Meme not found")
        if result:
            try:
                m.apply_description(result)
                session.add(m)
                session.commit()
                session.refresh(m)
            except Exception as e:
                logger.exception("Failed to save forced description for %s: %s", meme_id, e)
                raise HTTPException(status_code=500, detail=f"Failed to save description: {str(e)}")
            logger.info("Saved forced description for %s", meme_id)
            add_meme_to_index(m)
            return m.to_api()

        meme_dict = m.to_api()
        meme_dict['force_generation_attempted'] = True
        return meme_dict


@router.patch("/memes/{meme_id}", tags=["memes"])
def update_meme(meme_id: str, request_body: UpdateMemeRequest, http_request: Request, user_info: Dict = Depends(require_auth), engine: Engine = Depends(get_engine)):
    """Update meme metadata (category, keywords, description). REQUIRES AUTHENTICATION and CSRF token. Only provided fields are updated."""
    meme_id = clean_meme_id(meme_id)

    with session_scope(engine) as session:
        m = session.get(Meme, meme_id)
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
        meme_dict = m.to_api()
        add_meme_to_index(m)
    logger.info("Updated meme %s by user %s", meme_id, user_info.get('sub'))
    audit(engine, user_info, "PATCH_MEME", request=http_request, resource=meme_id, resource_type="meme", details=str(request_body.model_dump()))
    return meme_dict


@router.delete("/memes/{meme_id}", tags=["memes"])
@limiter.limit("10/hour")
async def remove_meme(meme_id: str, request: Request, user_info: Dict = Depends(require_auth), engine: Engine = Depends(get_engine), store: Any = Depends(get_store)):
    """Delete a meme: its files, its database row (with share links and duplicate links) and its search entry. REQUIRES AUTHENTICATION and CSRF token."""
    meme_id = clean_meme_id(meme_id)
    if store is None:
        raise HTTPException(status_code=503, detail='Storage is not available')

    try:
        deleted = await asyncio.to_thread(delete_meme, engine, store, meme_id)
    except OSError as exc:
        logger.exception("Failed to delete the files of %s: %s", meme_id, exc)
        raise HTTPException(status_code=500, detail=f"Failed to delete from storage: {exc}")
    except Exception as exc:
        logger.exception("Failed to delete %s: %s", meme_id, exc)
        raise HTTPException(status_code=500, detail=f"Failed to delete from database: {exc}")
    if deleted is None:
        raise HTTPException(status_code=404, detail="Meme not found")

    logger.info("Deleted %s by user %s", deleted.id, user_info.get('sub'))
    audit(engine, user_info, "DELETE_MEME", request=request, resource=deleted.id, resource_type="meme", details={"filename": deleted.filename})
    return {"status": "deleted", "id": deleted.id, "filename": deleted.filename}


@router.get("/memes/{meme_id}/preview", tags=["memes"])
async def preview_meme(meme_id: str, size: int = Query(PREVIEW_SIZE, ge=1, le=10000), user_info: Dict = Depends(require_auth), engine: Engine = Depends(get_engine), store: Any = Depends(get_store)):
    """Thumbnail of a meme as JPEG (the first frame for videos). REQUIRES AUTHENTICATION.

    The size is rounded up to one of the allowed widths. Thumbnails are made on first use and kept in the object store.
    """
    meme = _load_meme(engine, meme_id)
    if store is None:
        raise HTTPException(status_code=503, detail='Storage is not available')

    try:
        preview_bytes = await asyncio.to_thread(get_preview, store, meme, size)
    except FileNotFoundError:
        logger.warning("The file of meme %s is missing from the store", meme.id)
        raise HTTPException(status_code=404, detail='File not found in storage')
    except UnidentifiedImageError as exc:  # an OSError subclass, but the object was read fine: the bytes are the problem
        logger.error("Could not decode %s to make a preview: %s", meme.id, exc)
        raise HTTPException(status_code=503, detail='Preview generation failed')
    except (StorageError, OSError) as exc:
        logger.error("Storage error making a preview of %s: %s", meme.id, exc)
        raise HTTPException(status_code=503, detail='Storage error')
    except Exception as exc:
        logger.exception("Could not make a preview of %s: %s", meme.id, exc)
        raise HTTPException(status_code=503, detail='Preview generation failed')
    return StreamingResponse(BytesIO(preview_bytes), media_type='image/jpeg')
