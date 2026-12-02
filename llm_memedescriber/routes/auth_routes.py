"""Login, logout and session endpoints (Basic Auth form, OIDC, CSRF token)."""
import datetime
import logging
from typing import Dict, Optional

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import JSONResponse, RedirectResponse
from sqlalchemy.engine import Engine
from sqlmodel import Session, select

from ..auth import (BASIC_AUTH_MAX_ATTEMPTS, generate_state_token, verify_basic_auth_user)
from ..config import Settings
from ..db_helpers import log_audit_action
from ..models import (BasicAuthUser, UserInfo)
from .deps import (csrf_token_for, audit, get_auth_context, get_engine, get_settings, get_user_from_request, get_username_from_user_info,
                   limiter)
from .schemas import BasicAuthLoginRequest

logger = logging.getLogger(__name__)
router = APIRouter()


@router.post("/auth/basic-login", tags=["auth"])
@limiter.limit("10/minute")
async def basic_auth_login(
    request: Request,
    login_data: BasicAuthLoginRequest,
    settings: Settings = Depends(get_settings),
    engine: Engine = Depends(get_engine),
):
    """Authenticate with Basic Auth credentials and issue JWT session cookie."""
    try:
        if not settings.basic_auth:
            raise HTTPException(status_code=404, detail="Basic Auth not enabled")

        # Verify credentials
        user_info = verify_basic_auth_user(
            login_data.username,
            login_data.password,
            engine,
        )

        if not user_info:
            logger.warning(f"Failed login attempt for user: {login_data.username}")
            raise HTTPException(status_code=401, detail="Invalid credentials")

        # Create JWT token
        auth_context = get_auth_context()
        if not auth_context.jwt_manager:
            raise HTTPException(status_code=500, detail="JWT not configured")

        token = auth_context.jwt_manager.create_token(user_info['sub'])

        # Create response and set HTTP-only cookie
        response = JSONResponse({"status": "ok", "message": "Login successful"})
        response.set_cookie(
            key="auth_token",
            value=token,
            path="/",
            httponly=True,
            secure=not settings.debug_mode,  # Require HTTPS in production
            samesite="lax",
            max_age=settings.jwt_expiry_days * 86400
        )
        logger.info(f"Basic Auth login successful for user: {user_info['sub']}")

        return response
    except HTTPException:
        raise
    except Exception as e:
        logger.exception(f"Error in basic_auth_login: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/api/auth/lockout-status", tags=["auth"])
async def get_lockout_status(username: str, settings: Settings = Depends(get_settings), engine: Engine = Depends(get_engine)):
    """Get lockout status for Basic Auth user (public endpoint)."""
    if not settings.basic_auth:
        raise HTTPException(status_code=404, detail="Not applicable")

    with Session(engine) as session:
        stmt = select(BasicAuthUser).where(BasicAuthUser.username == username)
        user = session.exec(stmt).first()

        if not user:
            # Don't reveal if user exists - return neutral response
            return {
                "locked": False,
                "attempts_left": 3,
                "retry_after_seconds": 0
            }

        now = datetime.datetime.now(datetime.timezone.utc)

        # Check if locked (handle timezone-naive locked_until from database)
        if user.locked_until:
            locked_until = user.locked_until if user.locked_until.tzinfo else user.locked_until.replace(tzinfo=datetime.timezone.utc)
            if now < locked_until:
                retry_seconds = int((locked_until - now).total_seconds())
                return {
                    "locked": True,
                    "attempts_left": 0,
                    "retry_after_seconds": retry_seconds
                }

        # Not locked
        attempts_left = max(0, BASIC_AUTH_MAX_ATTEMPTS - user.failed_attempts)
        return {
            "locked": False,
            "attempts_left": attempts_left,
            "retry_after_seconds": 0
        }


@router.get("/auth/login", tags=["auth"])
@limiter.limit("10/minute")
def login(request: Request):
    """Redirect to OIDC provider for authentication."""
    auth_context = get_auth_context()

    if not auth_context.enabled or not auth_context.oidc_client:
        raise HTTPException(status_code=503, detail="OIDC authentication not enabled")

    state = generate_state_token()
    # Store OAuth state (uses Redis if configured, otherwise in-memory)
    auth_context.session_manager.store_oauth_state(state)

    auth_url = auth_context.oidc_client.get_authorization_url(state)
    return RedirectResponse(url=auth_url)


@router.get("/auth/callback", tags=["auth"])
@limiter.limit("10/minute")
async def callback(request: Request, code: Optional[str] = None, state: Optional[str] = None, error: Optional[str] = None, error_description: Optional[str] = None, engine: Engine = Depends(get_engine)):
    """OIDC callback - exchange code for token and create session."""
    auth_context = get_auth_context()
    client_ip = request.client.host if request.client else None
    
    if not auth_context.enabled or not auth_context.oidc_client:
        raise HTTPException(status_code=503, detail="OIDC authentication not enabled")
    
    # Check for OIDC errors from Authelia
    if error:
        logger.error(f"OIDC error from Authelia: {error} - {error_description}")
        # Audit log failed authentication
        audit(engine, None, "OIDC_CALLBACK_ERROR", request=request, details={"error": error, "error_description": error_description})
        raise HTTPException(status_code=400, detail=f"Authentication failed: {error} - {error_description}")
    
    # Check for code parameter
    if not code:
        logger.error(f"Missing authorization code in callback. Query params: {dict(request.query_params)}")
        # Audit log missing code
        audit(engine, None, "OIDC_CALLBACK_MISSING_CODE", request=request, details={})
        raise HTTPException(status_code=400, detail="Missing authorization code from OIDC provider")
    
    if not state:
        logger.error("Missing state parameter in callback")
        # Audit log missing state
        audit(engine, None, "OIDC_CALLBACK_MISSING_STATE", request=request, details={})
        raise HTTPException(status_code=400, detail="Missing state parameter")

    # Verify OAuth state (retrieves from Redis if configured, otherwise in-memory)
    if not auth_context.session_manager.verify_oauth_state(state):
        logger.warning(f"Invalid or expired state parameter from IP: {client_ip}")
        # Audit log invalid state
        audit(engine, None, "OIDC_CALLBACK_INVALID_STATE", request=request, details={})
        raise HTTPException(status_code=400, detail="Invalid or expired state parameter")
    
    try:
        token = await auth_context.oidc_client.exchange_code_for_token(code, state)
        
        user_info = await auth_context.oidc_client.get_userinfo(token['access_token'])
        
        user_id = user_info.get('sub')
        
        # Session fixation protection: revoke any pre-login session
        old_session_id = request.cookies.get('session_id')
        if old_session_id:
            auth_context.session_manager.revoke_session(old_session_id)
            logger.debug(f"Revoked old session before login for user {user_id}")
        
        # Create new authenticated session
        session_id = auth_context.session_manager.create_session(user_id, user_info)
        
        logger.info(f"User logged in: {user_id}")
        
        # Audit log successful login
        log_audit_action(
            engine,
            user_id=user_id,
            username=get_username_from_user_info(user_info),
            action="OIDC_LOGIN_SUCCESS",
            resource=None,
            details={"username": user_info.get('preferred_username', 'unknown')},
            ip_address=client_ip
        )
        
        response = RedirectResponse(url='/', status_code=302)
        response.set_cookie(
            'session_id',
            session_id,
            httponly=True,
            secure=True,
            samesite='strict',
            max_age=auth_context.session_manager.expiry_seconds
        )
        return response
    
    except Exception as e:
        logger.error(f"OIDC callback failed: {e}")
        # Audit log failed callback
        audit(engine, None, "OIDC_CALLBACK_FAILED", request=request, details={"error": str(e)})
        raise HTTPException(status_code=500, detail="Authentication failed")


@router.post("/auth/logout", tags=["auth"])
@limiter.limit("10/minute")
def logout(request: Request, engine: Engine = Depends(get_engine)):
    """Logout user by revoking session."""
    auth_context = get_auth_context()

    # Try to get user info before logging out
    user_info = None
    try:
        user_info = get_user_from_request(request)
    except Exception:
        logger.debug("Could not identify the user at logout", exc_info=True)

    session_id = request.cookies.get('session_id')
    if session_id:
        auth_context.session_manager.revoke_session(session_id)
        logger.debug(f"Session revoked: {session_id}")

    if user_info:
        user_id = user_info.get('sub', 'unknown')
        logger.info(f"User logged out: {user_id}")
        
        # Audit log
        log_audit_action(
            engine,
            user_id=user_id,
            username=get_username_from_user_info(user_info) if user_info else None,
            action="LOGOUT",
            resource=None,
            details={},
            ip_address=request.client.host if request.client else None
        )
    else:
        logger.debug("Logout request received (no active session)")

    response = RedirectResponse(url='/login', status_code=302)
    response.delete_cookie('session_id')
    response.delete_cookie('auth_token')  # Also clear Basic Auth cookie
    return response


@router.get("/auth/user", tags=["auth"])
def get_current_user(request: Request) -> UserInfo:
    """Get current authenticated user info."""
    user_info = get_user_from_request(request)
    
    if not user_info:
        raise HTTPException(status_code=401, detail="Not authenticated")
    
    return UserInfo(
        user_id=user_info.get('sub'),
        name=user_info.get('name'),
        email=user_info.get('email'),
        picture=user_info.get('picture')
    )


@router.get("/api/csrf-token", tags=["auth"])
def get_csrf_token(request: Request, settings: Settings = Depends(get_settings)) -> Dict[str, str]:
    """CSRF token for the current session; the frontend sends it back in the X-CSRF-Token header."""
    if not get_user_from_request(request):
        raise HTTPException(status_code=401, detail="Not authenticated")
    return {"csrf_token": csrf_token_for(request, settings)}
