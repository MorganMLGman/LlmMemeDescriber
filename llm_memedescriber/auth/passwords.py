"""Argon2id password/token hashing and Basic Auth credential checks with lockout."""

import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Optional

from argon2 import PasswordHasher
from argon2.exceptions import InvalidHashError, VerificationError
from sqlmodel import Session, select

from ..models import BasicAuthUser

logger = logging.getLogger(__name__)

# Argon2id parameters for password/token hashing (strong production config)
ARGON2_TIME_COST = 8          # 8 iterations
ARGON2_MEMORY_COST = 262144   # 256 MB (4x default)
ARGON2_PARALLELISM = 8        # 8 threads (2x default)
ARGON2_HASH_LEN = 32          # 32 bytes (2x default)
ARGON2_SALT_LEN = 16          # 16 bytes (2x default)

# Basic Auth rate limiting (exponential backoff)
BASIC_AUTH_MAX_ATTEMPTS = 3
BASIC_AUTH_LOCKOUT_DELAYS = [30, 60, 300, 900]  # 30s, 1min, 5min, 15min


def get_password_hasher() -> PasswordHasher:
    """Return configured Argon2id PasswordHasher with strong parameters."""
    return PasswordHasher(
        time_cost=ARGON2_TIME_COST,
        memory_cost=ARGON2_MEMORY_COST,
        parallelism=ARGON2_PARALLELISM,
        hash_len=ARGON2_HASH_LEN,
        salt_len=ARGON2_SALT_LEN
    )


def hash_token(token: str) -> str:
    """Hash a token for storage in database using Argon2 with strong parameters."""
    ph = get_password_hasher()
    return ph.hash(token)


def verify_basic_auth_user(username: str, password: str, engine) -> Optional[Dict[str, Any]]:
    """Verify Basic Auth credentials against database with rate limiting.

    Rate limit: 3 attempts, then lockout for 30s → 1m → 5m → 15m (repeating).

    Returns user info dict if valid, None otherwise.
    """
    with Session(engine) as session:
        stmt = select(BasicAuthUser).where(
            BasicAuthUser.username == username,
            BasicAuthUser.enabled == True
        )
        user = session.exec(stmt).first()

        if not user:
            return None

        now = datetime.now(timezone.utc)

        # Check if user is locked out
        # Make locked_until timezone-aware if it's naive (for comparison with now)
        if user.locked_until:
            locked_until = user.locked_until if user.locked_until.tzinfo else user.locked_until.replace(tzinfo=timezone.utc)
            if now < locked_until:
                return None
            # Unlock if lock period expired (but keep failed_attempts for exponential backoff)
            if now >= locked_until:
                user.locked_until = None
                # Don't reset failed_attempts - let it accumulate for exponential backoff

        try:
            get_password_hasher().verify(user.password_hash, password)
        except (VerificationError, InvalidHashError):
            # Failed attempt - increment counter. Only a rejected password counts: a DB error while recording a
            # successful login must not be charged to the user as a failed attempt.
            user.failed_attempts += 1

            # Apply lockout if max attempts exceeded
            if user.failed_attempts >= BASIC_AUTH_MAX_ATTEMPTS:
                # Calculate lockout delay: each failed attempt after initial lockout escalates the delay
                # attempt 3 → 30s, attempt 4 → 1min, attempt 5 → 5min, attempt 6+ → 15min
                lockout_index = min(
                    user.failed_attempts - BASIC_AUTH_MAX_ATTEMPTS,
                    len(BASIC_AUTH_LOCKOUT_DELAYS) - 1
                )
                delay_seconds = BASIC_AUTH_LOCKOUT_DELAYS[lockout_index]
                user.locked_until = now + timedelta(seconds=delay_seconds)

            session.add(user)
            session.commit()
            return None

        # Successful login - reset counters
        user.last_used_at = now
        user.failed_attempts = 0
        user.locked_until = None
        session.add(user)
        session.commit()

        return {
            'sub': user.username,
            'name': user.username,
            'basic_auth': True
        }
