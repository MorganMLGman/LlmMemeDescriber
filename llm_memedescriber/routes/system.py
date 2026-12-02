"""Health, sync, stats and prompt endpoints."""
import logging
from typing import Any, Dict

from fastapi import APIRouter, Depends, HTTPException, Request
from sqlalchemy.engine import Engine
from sqlmodel import select

from ..config import Settings
from ..db import get_stats
from ..db_helpers import session_scope
from ..models import Meme
from ..prompt import load_prompt, save_custom_prompt
from .deps import (audit, get_app_instance, get_engine, get_settings, limiter, require_auth)

logger = logging.getLogger(__name__)
router = APIRouter()


@router.get("/health", tags=["health"])
def health_check():
    """Health check endpoint."""
    return {"status": "ok", "message": "App is running"}


@router.post("/sync", tags=["sync"])
@limiter.limit("5/minute")
def trigger_sync(request: Request, user_info: Dict = Depends(require_auth), engine: Engine = Depends(get_engine), app_instance: Any = Depends(get_app_instance)):
    """Manually trigger a sync job to check for new/removed memes from WebDAV and transcode existing MKVs. REQUIRES AUTHENTICATION.

    Returns dict with added, removed, saved, failed, unfilled, unsupported counts, plus mkv_transcoding stats.
    """
    try:
        if app_instance is None:
            raise HTTPException(status_code=503, detail="Application not fully initialized")

        # Audit log
        audit(engine, user_info, "MANUAL_SYNC", request=request, details={})

        result = app_instance.sync_and_process()

        # Extract MKV transcoding stats if present
        mkv_stats = result.get('mkv_transcoding', {})
        mkv_found = mkv_stats.get('total_found', 0)
        mkv_transcoded = mkv_stats.get('transcoded', 0)
        mkv_failed = mkv_stats.get('failed', 0)

        # Build response message
        message_parts = ["Sync completed"]
        if mkv_found > 0:
            message_parts.append(
                f"Transcoded {mkv_transcoded}/{mkv_found} MKV files"
            )
            if mkv_failed > 0:
                message_parts.append(f"({mkv_failed} failed)")

        return {
            "status": "completed",
            "message": "; ".join(message_parts),
            "result": result
        }
    except Exception as e:
        logger.exception("Error during manual sync: %s", e)
        raise HTTPException(status_code=500, detail=f"Sync failed: {str(e)}")


@router.get("/sync/status", tags=["sync"])
@limiter.limit("20/minute")
def get_sync_status(request: Request, user_info: Dict = Depends(require_auth), app_instance: Any = Depends(get_app_instance)):
    """Get current sync/transcoding operation status. REQUIRES AUTHENTICATION.

    Returns status with current operation and progress details.
    Used by frontend to show real-time progress during sync.

    Returns dict with 'operation' (str or None) and 'progress' (dict) keys.
    """
    try:
        if app_instance is None:
            return {"operation": None, "progress": {}}

        status = app_instance.get_operation_status()

        # Return status with operation name and progress
        return {
            "operation": status.get('operation'),
            "progress": status.get('progress', {})
        }
    except Exception as e:
        logger.exception("Error getting sync status: %s", e)
        return {"operation": None, "progress": {}, "error": str(e)}


@router.get("/api/stats", tags=["api"])
def get_stats_endpoint(user_info: Dict = Depends(require_auth), engine: Engine = Depends(get_engine), settings: Settings = Depends(get_settings)):
    """Get application statistics. REQUIRES AUTHENTICATION (excludes 'removed' status memes). Uses single aggregated query."""
    try:
        with session_scope(engine) as session:
            stats = get_stats(session)
            stats['max_generation_attempts'] = settings.max_generation_attempts
            return stats
    except Exception:
        logger.exception("Failed to get stats")
        raise HTTPException(status_code=500, detail="Stats failed")


@router.get("/api/prompt", tags=["config"])
def get_prompt(user_info: Dict = Depends(require_auth)):
    """Get current prompt (custom or default). REQUIRES AUTHENTICATION."""
    try:
        text, source = load_prompt()
    except Exception as exc:
        logger.exception("Failed to read default prompt: %s", exc)
        raise HTTPException(status_code=500, detail="Failed to load prompt")
    return {"prompt": text, "source": source}


@router.post("/api/prompt", tags=["config"])
@limiter.limit("10/minute")
def save_prompt(request: Request, request_body: dict, user_info: Dict = Depends(require_auth), engine: Engine = Depends(get_engine)):
    """Save the custom prompt (used by the worker from the next generation on). REQUIRES AUTHENTICATION and CSRF token."""
    prompt = request_body.get("prompt")
    if not isinstance(prompt, str) or not prompt.strip():
        raise HTTPException(status_code=400, detail="Prompt cannot be empty")

    try:
        save_custom_prompt(prompt)
        logger.info("Custom prompt saved successfully by user %s", user_info.get('sub'))
        
        # Audit log
        audit(engine, user_info, "UPDATE_PROMPT", request=request, resource="prompt.txt", details={"length": len(prompt)})
        
        return {"status": "saved", "source": "custom"}
    except Exception as exc:
        logger.exception("Failed to save prompt: %s", exc)
        raise HTTPException(status_code=500, detail="Failed to save prompt")


@router.get("/api/pending-memes", tags=["api"])
def get_pending_memes(user_info: Dict = Depends(require_auth), engine: Engine = Depends(get_engine)):
    """Get all memes with 'pending' status waiting for description generation."""
    try:
        with session_scope(engine) as session:
            memes = session.exec(select(Meme).where(Meme.status == 'pending')).all()
            return [m.model_dump() for m in memes]
    except Exception as e:
        logger.exception("Failed to get pending memes")
        raise HTTPException(status_code=500, detail=f"Failed to get pending memes: {str(e)}")
