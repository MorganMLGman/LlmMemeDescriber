"""JWT creation and verification."""

import logging
import secrets
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Optional

from jose import JWTError, jwt
from pydantic import SecretStr

logger = logging.getLogger(__name__)


class JWTManager:
    """Manages JWT token generation and validation for API access."""

    def __init__(self, secret: str | SecretStr | None, expiry_days: int = 30):
        # Handle both str and SecretStr - always convert to string
        if isinstance(secret, SecretStr):
            self.secret: str = secret.get_secret_value()
        else:
            self.secret: str = secret if secret else ""
        self.expiry_days = expiry_days
        self.algorithm = "HS256"
    
    def create_token(self, user_id: str, token_jti: Optional[str] = None) -> str:
        """Generate a new JWT. Every token gets a unique `jti` (iat/exp have one-second resolution, so without it two
        logins of the same user within a second would be byte-identical); API tokens pass their own to find their DB row."""
        payload = {
            'sub': user_id,  # Subject (user ID)
            'iat': datetime.now(timezone.utc),
            'exp': datetime.now(timezone.utc) + timedelta(days=self.expiry_days),
            'jti': token_jti or secrets.token_urlsafe(16),
        }
        
        return jwt.encode(payload, self.secret, algorithm=self.algorithm)
    
    def verify_token(self, token: str) -> Optional[Dict[str, Any]]:
        """Verify and decode JWT token."""
        try:
            payload = jwt.decode(token, self.secret, algorithms=[self.algorithm])
            return payload
        except JWTError as e:
            logger.debug(f"JWT verification failed: {e}")
            return None
