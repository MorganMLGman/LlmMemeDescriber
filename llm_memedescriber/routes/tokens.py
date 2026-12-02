"""API token management."""
import datetime
import hashlib
import logging
import os
from typing import List

from fastapi import APIRouter, Depends, HTTPException, Request
from sqlalchemy.engine import Engine
from sqlmodel import select

from ..auth import hash_token
from ..db_helpers import session_scope
from ..models import (TokenInfo, TokenResponse, UserToken)
from .deps import (audit, get_auth_context, get_engine, get_user_from_request, limiter)
from .schemas import TokenGenerateRequest

logger = logging.getLogger(__name__)
router = APIRouter()


@router.post("/api/tokens", tags=["auth"], response_model=TokenResponse)
@limiter.limit("10/hour")
def generate_api_token(request_body: TokenGenerateRequest, request: Request, engine: Engine = Depends(get_engine)):
    """Generate a new API token for authenticated user."""
    user_info = get_user_from_request(request)
    
    if not user_info:
        raise HTTPException(status_code=401, detail="Not authenticated")
    
    auth_context = get_auth_context()
    user_id = user_info.get('sub')
    
    if not auth_context.jwt_manager:
        raise HTTPException(status_code=503, detail="JWT not configured")
    
    # Generate token with unique JTI
    token_jti = hashlib.sha256(os.urandom(32)).hexdigest()
    token = auth_context.jwt_manager.create_token(user_id, token_jti)
    token_hash = hash_token(token)
    
    # Parse expiration date if provided (expected as UTC ISO string from frontend)
    expires_at = None
    if request_body.expires_at:
        try:
            expires_at = datetime.datetime.fromisoformat(request_body.expires_at.replace('Z', '+00:00'))
            logger.debug(f"Token expiration set to UTC: {expires_at.isoformat()}")
        except (ValueError, AttributeError) as e:
            logger.warning(f"Invalid expiration date format: {request_body.expires_at}")
            raise HTTPException(status_code=400, detail=f"Invalid expiration date format: {str(e)}")
    
    try:
        with session_scope(engine) as session:
            user_token = UserToken(
                user_id=user_id,
                name=request_body.name,
                token_hash=token_hash,
                token_jti=token_jti,
                created_at=datetime.datetime.now(datetime.timezone.utc),
                expires_at=expires_at
            )
            session.add(user_token)
            session.commit()
            session.refresh(user_token)
            
            logger.info(f"API token generated for user {user_id}: {request_body.name}")

            # Audit log
            audit(engine, user_info, "CREATE_API_TOKEN", request=request, resource=str(user_token.id), resource_type="token", details=f"Token name: {request_body.name}")
            
            return TokenResponse(
                id=user_token.id,
                name=user_token.name,
                token=token,  # Plain token - shown only once!
                created_at=user_token.created_at
            )
    except Exception as e:
        logger.error(f"Failed to generate token: {e}")
        raise HTTPException(status_code=500, detail="Failed to generate token")


@router.get("/api/tokens", tags=["auth"], response_model=List[TokenInfo])
def list_api_tokens(request: Request, engine: Engine = Depends(get_engine)):
    """List all API tokens for authenticated user (both active and revoked)."""
    user_info = get_user_from_request(request)
    
    if not user_info:
        raise HTTPException(status_code=401, detail="Not authenticated")
    
    user_id = user_info.get('sub')
    
    try:
        with session_scope(engine) as session:
            tokens = session.exec(
                select(UserToken)
                .where(UserToken.user_id == user_id)
            ).all()
            
            now = datetime.datetime.now(datetime.timezone.utc)
            
            return [
                TokenInfo(
                    id=t.id,
                    name=t.name,
                    created_at=t.created_at,
                    last_used_at=t.last_used_at,
                    expires_at=t.expires_at,
                    revoked=t.revoked,
                    expired=(
                        t.expires_at is not None and
                        (t.expires_at if t.expires_at.tzinfo else t.expires_at.replace(tzinfo=datetime.timezone.utc)) < now
                    )
                )
                for t in tokens
            ]
    except Exception as e:
        logger.error(f"Failed to list tokens: {e}")
        raise HTTPException(status_code=500, detail="Failed to list tokens")


@router.post("/api/tokens/{token_id}/revoke", tags=["auth"])
def revoke_api_token(token_id: int, request: Request, engine: Engine = Depends(get_engine)):
    """Revoke an API token (mark as unusable)."""
    user_info = get_user_from_request(request)
    
    if not user_info:
        raise HTTPException(status_code=401, detail="Not authenticated")
    
    user_id = user_info.get('sub')
    
    try:
        with session_scope(engine) as session:
            token = session.exec(
                select(UserToken)
                .where(UserToken.id == token_id)
                .where(UserToken.user_id == user_id)
            ).first()
            
            if not token:
                raise HTTPException(status_code=404, detail="Token not found")
            
            token.revoked = True
            session.add(token)
            session.commit()
            
            logger.info(f"API token revoked for user {user_id}: {token.name}")

            # Audit log
            audit(engine, user_info, "REVOKE_API_TOKEN", request=request, resource=str(token_id), resource_type="token", details=f"Token name: {token.name}")
            
            return {"status": "revoked", "token_id": token_id}
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Failed to revoke token: {e}")
        raise HTTPException(status_code=500, detail="Failed to revoke token")


@router.delete("/api/tokens/{token_id}", tags=["auth"])
def delete_api_token(token_id: int, request: Request, engine: Engine = Depends(get_engine)):
    """Permanently delete an API token from database."""
    user_info = get_user_from_request(request)
    
    if not user_info:
        raise HTTPException(status_code=401, detail="Not authenticated")
    
    user_id = user_info.get('sub')
    
    try:
        with session_scope(engine) as session:
            token = session.exec(
                select(UserToken)
                .where(UserToken.id == token_id)
                .where(UserToken.user_id == user_id)
            ).first()
            
            if not token:
                raise HTTPException(status_code=404, detail="Token not found")
            
            token_name = token.name
            session.delete(token)
            session.commit()
            
            logger.info(f"API token deleted for user {user_id}: {token_name}")

            # Audit log
            audit(engine, user_info, "DELETE_API_TOKEN", request=request, resource=str(token_id), resource_type="token", details=f"Token name: {token_name}")
            
            return {"status": "deleted", "token_id": token_id}
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Failed to delete token: {e}")
        raise HTTPException(status_code=500, detail="Failed to delete token")
