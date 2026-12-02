"""Shared FastAPI dependencies and helpers for all routers."""
import hashlib
import hmac
import logging
import os
from typing import Any, Dict, Optional

from fastapi import Depends, HTTPException, Request
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from fastapi.templating import Jinja2Templates
from slowapi import Limiter
from slowapi.util import get_remote_address
from sqlalchemy.engine import Engine

from ..auth import OIDCAuthContext, verify_api_token_not_revoked, verify_basic_auth_user
from ..config import Settings, load_settings
from ..constants import is_meme_id
from ..db_helpers import log_audit_action

logger = logging.getLogger(__name__)

templates = Jinja2Templates(directory=os.path.join(os.path.dirname(os.path.dirname(__file__)), 'templates'))
limiter = Limiter(key_func=get_remote_address)

def get_settings() -> Settings:
    """Dependency returning the process-wide settings (`load_settings` caches them)."""
    return load_settings()


SAFE_METHODS = frozenset({"GET", "HEAD", "OPTIONS"})
# Login runs before a session exists, so there is no token to send yet.
CSRF_EXEMPT_PATHS = frozenset({"/auth/basic-login"})


def _ambient_credential(request: Request) -> str:
    """The cookie values a browser attaches on its own; empty when the request carries none."""
    session_id = request.cookies.get('session_id', '')
    auth_token = request.cookies.get('auth_token', '')
    return f"{session_id}|{auth_token}" if session_id or auth_token else ""


def csrf_token_for(request: Request, settings: Settings) -> str:
    """CSRF token bound to the caller's credentials (cookies, else the bearer token): HMAC(csrf_secret, credential)."""
    credential = _ambient_credential(request) or request.headers.get('Authorization', '')
    secret = settings.csrf_secret.get_secret_value() if settings.csrf_secret else ""
    return hmac.new(secret.encode(), credential.encode(), hashlib.sha256).hexdigest()


def verify_csrf(request: Request, settings: Settings = Depends(get_settings)) -> None:
    """Reject state-changing requests that a cookie authenticates and that lack a valid X-CSRF-Token.

    Only a cookie that actually logs the caller in is an ambient credential a cross-site page can ride on.
    Public mode, API clients without such a cookie, and stale cookies (which the route then answers
    with 401, or which logout may clear) are not checked.
    """
    if (settings.public_mode or request.method in SAFE_METHODS or request.url.path in CSRF_EXEMPT_PATHS
            or not _ambient_credential(request) or get_cookie_user(request) is None):
        return
    supplied = request.headers.get('X-CSRF-Token', '')
    if not hmac.compare_digest(supplied, csrf_token_for(request, settings)):
        logger.warning("CSRF check failed for %s %s", request.method, request.url.path)
        raise HTTPException(status_code=403, detail="CSRF token missing or invalid")


def get_engine(request: Request) -> Engine:
    return request.app.state.engine


def get_app_instance(request: Request) -> Optional[Any]:
    """The background-worker `App`, or None before startup finished."""
    return getattr(request.app.state, 'app_instance', None)


def get_store(request: Request) -> Optional[Any]:
    """The object store of the running app, or None before startup finished."""
    return getattr(get_app_instance(request), 'store', None)


def clean_meme_id(meme_id: str) -> str:
    """The id itself; anything that cannot be a meme id (64 lowercase hex characters) is a meme that does not exist."""
    if not is_meme_id(meme_id):
        raise HTTPException(status_code=404, detail="Meme not found")
    return meme_id


def audit(engine, user_info: Optional[Dict], action: str, *, request: Optional[Request] = None,
          resource: Optional[str] = None, resource_type: str = "meme", details: Any = None) -> None:
    """Write an audit-log entry for `user_info` (None = anonymous, e.g. failed logins)."""
    log_audit_action(
        engine,
        user_id=user_info.get('sub', 'unknown') if user_info else "unknown",
        username=get_username_from_user_info(user_info) if user_info else None,
        action=action,
        resource=resource,
        resource_type=resource_type,
        details=details,
        ip_address=request.client.host if request and request.client else None,
    )


def _validate_user_info(user_info: Dict[str, Any]) -> Dict[str, Any]:
    """Validate user_info dict contains required 'sub' claim.
    
    Args:
        user_info: User information dictionary from auth
        
    Returns:
        The validated user_info dict
        
    Raises:
        HTTPException: If 'sub' is missing or invalid
    """
    if not user_info:
        logger.warning("Empty user_info dict received")
        raise HTTPException(status_code=401, detail="Invalid user info: missing user claims")
    
    if not user_info.get('sub'):
        logger.warning(f"User info missing 'sub' claim: {list(user_info.keys())}")
        raise HTTPException(status_code=401, detail="Invalid user info: missing 'sub' claim")
    
    return user_info


# Authorization dependency for FastAPI
def _basic_user_is_active(engine, username: Optional[str]) -> bool:
    """Whether `username` still exists and is enabled in the Basic Auth user table."""
    from sqlmodel import Session, select
    from ..models import BasicAuthUser

    with Session(engine) as session:
        return session.exec(select(BasicAuthUser.id).where(
            BasicAuthUser.username == username, BasicAuthUser.enabled == True)).first() is not None  # noqa: E712


def _user_from_bearer(request: Request) -> Optional[Dict[str, Any]]:
    """User behind a valid API-token Bearer header, or None when there is no usable Bearer header.

    A token with a valid signature that is revoked, expired, unknown or - in Basic Auth mode - belongs to a
    user who was deleted or disabled is answered with 401 right here.
    """
    auth_header = request.headers.get('Authorization')
    if not (auth_header and auth_header.startswith('Bearer ')):
        return None
    token = auth_header[7:]
    jwt_manager = get_auth_context().jwt_manager
    payload = jwt_manager.verify_token(token) if jwt_manager else None
    if not payload:
        return None
    engine = request.app.state.engine
    # Deleting or disabling a Basic Auth user must end their API tokens too (checked first: a refused token is not "used").
    user_info = None
    if not get_settings().basic_auth or _basic_user_is_active(engine, payload.get('sub')):
        user_info = verify_api_token_not_revoked(token, engine)
    if user_info:
        logger.debug(f"API request authenticated for user: {user_info.get('sub')}")
        return user_info
    logger.warning("API token rejected: token revoked, expired, or invalid")
    raise HTTPException(status_code=401, detail="Token revoked, expired, or invalid")


def require_auth(
    request: Request,
    settings: Settings = Depends(get_settings),
    credentials: Optional[HTTPBasicCredentials] = Depends(HTTPBasic(auto_error=False))
) -> Dict[str, Any]:
    """Dependency to require authentication (session cookie, API-token Bearer, or Basic Auth header).
    If public_mode is enabled, returns a public user without authentication.

    A valid cookie wins over an Authorization header, and verify_csrf checks the cookie-authenticated request,
    so a header cannot be used to dodge the CSRF check.
    """
    # Public mode bypasses all authentication
    if settings.public_mode:
        return _validate_user_info({"sub": "public-user", "public": True})

    # Basic Auth mode: JWT cookie (login form), then API-token Bearer, then the Basic Authorization header
    if settings.basic_auth:
        # Try JWT cookie first (from login form)
        auth_token = request.cookies.get('auth_token')
        if auth_token:
            auth_context = get_auth_context()
            if auth_context.jwt_manager:
                payload = auth_context.jwt_manager.verify_token(auth_token)
                if payload and _basic_user_is_active(request.app.state.engine, payload.get('sub')):
                    user_info = {'sub': payload.get('sub'), 'name': payload.get('sub'), 'basic_auth': True}
                    return _validate_user_info(user_info)

        # API token (Authorization: Bearer ...)
        bearer_user = _user_from_bearer(request)
        if bearer_user:
            return _validate_user_info(bearer_user)

        # Fallback to HTTP Basic Auth header (for curl/API clients)
        if credentials:
            user_info = verify_basic_auth_user(
                credentials.username,
                credentials.password,
                request.app.state.engine
            )
            if user_info:
                return _validate_user_info(user_info)

        # No valid authentication found
        raise HTTPException(
            status_code=401,
            detail="Authentication required",
            headers={"WWW-Authenticate": "Basic"}
        )

    # OIDC mode - session cookie and JWT token
    auth_context = get_auth_context()

    # Check session cookie first
    session_id = request.cookies.get('session_id')
    if session_id:
        session = auth_context.session_manager.get_session(session_id)
        if session:
            user_info = session.get('user_info', {})
            return _validate_user_info(user_info)

    bearer_user = _user_from_bearer(request)
    if bearer_user:
        return _validate_user_info(bearer_user)

    raise HTTPException(status_code=401, detail="Not authenticated")


def optional_auth(request: Request) -> Optional[Dict[str, Any]]:
    """Dependency for optional authentication. Returns None if not authenticated instead of raising exception."""
    try:
        return get_user_from_request(request)
    except HTTPException:
        return None


def get_username_from_user_info(user_info: Dict) -> Optional[str]:
    """Extract username from OIDC user_info."""
    return user_info.get('preferred_username') or user_info.get('name') or user_info.get('email')


def get_auth_context() -> OIDCAuthContext:
    """Get OIDC auth context (singleton)."""
    return OIDCAuthContext()


def get_cookie_user(request: Request) -> Optional[Dict[str, Any]]:
    """User info from the OIDC session cookie or the Basic Auth JWT cookie; None if neither is valid."""
    auth_context = get_auth_context()

    # Check OIDC session cookie first
    session_id = request.cookies.get('session_id')
    if session_id:
        session = auth_context.session_manager.get_session(session_id)
        if session:
            return session.get('user_info')

    # Check Basic Auth JWT cookie (auth_token)
    auth_token = request.cookies.get('auth_token')
    if auth_token and get_settings().basic_auth and auth_context.jwt_manager:  # the login cookie exists only in Basic mode
        payload = auth_context.jwt_manager.verify_token(auth_token)
        if not payload:
            logger.debug("JWT token verification failed (expired or invalid)")
        elif _basic_user_is_active(request.app.state.engine, payload.get('sub')):
            return {'sub': payload.get('sub'), 'name': payload.get('sub'), 'basic_auth': True}
    return None


def get_user_from_request(request: Request) -> Optional[Dict[str, Any]]:
    """Extract user info from session cookie or bearer token.

    For bearer tokens, validates on EVERY call:
    - JWT signature/expiration check
    - Token not revoked check
    - Token not expired check (in database)

    This ensures token validity is checked at every request.
    """
    user = get_cookie_user(request)
    if user is not None:
        return user

    # Bearer token: re-validated on every call (signature, revocation, expiry)
    try:
        return _user_from_bearer(request)
    except HTTPException:
        return None
