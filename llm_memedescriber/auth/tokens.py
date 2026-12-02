"""Lookup and verification of stored API tokens and file share tokens."""

import hashlib
import logging
from datetime import datetime, timezone
from typing import Any, Dict, Optional

from argon2 import PasswordHasher
from argon2.exceptions import VerifyMismatchError
from sqlmodel import select

from ..db_helpers import session_scope
from ..models import FileShareToken, UserToken
from .context import OIDCAuthContext

logger = logging.getLogger(__name__)


def share_token_digest(token: str) -> str:
    """Lookup key for a share token. The token is 256 random bits, so a plain SHA-256 is enough (no stretching needed)."""
    return hashlib.sha256(token.encode()).hexdigest()


def verify_share_token_db(token: str, meme_id: str, engine) -> bool:
    """Whether `token` is a live share token for the meme `meme_id`; counts the use.

    Found by digest in one indexed query. Only links issued before the digest column existed
    (token_digest IS NULL, at most 24 h old) fall back to Argon2, and get their digest backfilled.
    """
    digest = share_token_digest(token)
    try:
        with session_scope(engine) as session:
            now = datetime.now(timezone.utc)
            live = (FileShareToken.meme_id == meme_id, FileShareToken.expires_at > now)

            match = session.exec(select(FileShareToken).where(*live, FileShareToken.token_digest == digest)).first()
            if match is None:
                hasher = PasswordHasher()
                for candidate in session.exec(select(FileShareToken).where(*live, FileShareToken.token_digest.is_(None))).all():
                    try:
                        hasher.verify(candidate.token_hash, token)
                    except VerifyMismatchError:
                        continue
                    candidate.token_digest = digest
                    match = candidate
                    break

            if match is None:
                return False
            match.used_count += 1
            session.add(match)
            session.commit()
            return True
    except Exception as e:
        logger.exception(f"Error verifying share token: {e}")
        return False


def _find_user_token(session, token: str, user_id: str, jti: Optional[str]):
    """The UserToken row for a signature-checked JWT, or None if it is unknown or revoked.

    Rows are found by jti. Only tokens issued before jti was stored (token_jti IS NULL) are matched
    by Argon2, and only among that user's rows; a match gets its jti backfilled so it is fast next time.
    """
    if jti:
        row = session.exec(select(UserToken).where(UserToken.token_jti == jti, UserToken.user_id == user_id)).first()
        if row:
            return None if row.revoked else row

    legacy = session.exec(select(UserToken).where(
        UserToken.user_id == user_id, UserToken.token_jti.is_(None), UserToken.revoked == False)).all()  # noqa: E712
    hasher = PasswordHasher()
    for candidate in legacy:
        try:
            hasher.verify(candidate.token_hash, token)
        except VerifyMismatchError:
            continue
        if jti:
            candidate.token_jti = jti
        return candidate
    return None


def verify_api_token_not_revoked(token: str, engine) -> Optional[Dict[str, Any]]:
    """
    Verify a bearer token: valid JWT signature, known to the DB, not revoked, not expired.

    Args:
        token: Plain text API token from bearer header
        engine: SQLAlchemy engine for DB access

    Returns:
        Dict with user info if valid, None otherwise
    """
    jwt_manager = OIDCAuthContext().jwt_manager
    payload = jwt_manager.verify_token(token) if jwt_manager else None
    if not payload:
        return None

    try:
        with session_scope(engine) as session:
            user_token = _find_user_token(session, token, payload.get('sub'), payload.get('jti'))
            if not user_token:
                logger.debug("Token not found or revoked")
                return None

            if user_token.expires_at:
                now = datetime.now(timezone.utc)
                expires_at = user_token.expires_at
                if expires_at.tzinfo is None:
                    expires_at = expires_at.replace(tzinfo=timezone.utc)
                if now > expires_at:
                    logger.warning(f"Token rejected - EXPIRED: (expired at {user_token.expires_at}, current time: {now}, user: {user_token.user_id})")
                    return None

            user_token.last_used_at = datetime.now(timezone.utc)
            session.add(user_token)
            session.commit()

            logger.debug(f"API token validated on use: (user: {user_token.user_id}, name: {user_token.name})")
            return {'sub': user_token.user_id, 'token_id': str(user_token.id)}
    except Exception as e:
        logger.exception(f"Error verifying API token on use: {e}")
        return None
