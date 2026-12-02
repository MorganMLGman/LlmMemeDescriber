"""HTML pages."""
import logging
from typing import Dict, Optional

from fastapi import APIRouter, Depends, Request
from fastapi.responses import HTMLResponse, RedirectResponse

from ..config import Settings
from .deps import (get_settings, optional_auth, templates)

logger = logging.getLogger(__name__)
router = APIRouter()


@router.get("/login", response_class=HTMLResponse, tags=["ui"])
def login_page(request: Request, settings: Settings = Depends(get_settings)):
    """Serve the login page. Shows Basic Auth form or OIDC button."""
    return templates.TemplateResponse("login.html", {
        "request": request,
        "basic_auth": settings.basic_auth,
        "oidc_enabled": settings.oidc_enabled
    })


@router.get("/", response_class=HTMLResponse, tags=["ui"])
def index(request: Request, settings: Settings = Depends(get_settings), user_info: Optional[Dict] = Depends(optional_auth)):
    """Serve the main meme gallery page. Redirects to login if not authenticated (unless public_mode)."""
    if not settings.public_mode and not user_info:
        return RedirectResponse(url="/login", status_code=302)
    return templates.TemplateResponse("index.html", {"request": request})


@router.get("/duplicates", response_class=HTMLResponse, tags=["ui"])
def duplicates_page(request: Request, settings: Settings = Depends(get_settings), user_info: Optional[Dict] = Depends(optional_auth)):
    """Serve the duplicates UI page. Requires authentication (unless public_mode)."""
    if not settings.public_mode and not user_info:
        return RedirectResponse(url="/login", status_code=302)
    return templates.TemplateResponse("duplicates.html", {"request": request})


@router.get("/pending", response_class=HTMLResponse, tags=["ui"])
def pending_page(request: Request):
    """Serve the pending memes UI page."""
    return templates.TemplateResponse("pending.html", {"request": request})


@router.get("/tokens", response_class=HTMLResponse, tags=["ui"])
def tokens_page(request: Request, user_info: Optional[Dict] = Depends(optional_auth)):
    """Serve the API tokens management page. Requires authentication."""
    if not user_info:
        return RedirectResponse(url="/login", status_code=302)
    return templates.TemplateResponse("tokens.html", {"request": request})
