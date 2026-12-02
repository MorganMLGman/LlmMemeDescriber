"""Process-wide auth singleton wiring settings to the OIDC client, JWT manager and session store."""

import logging
from typing import Optional

from ..config import load_settings
from .jwt_manager import JWTManager
from .oidc import OIDCClient
from .sessions import RedisSessionManager, SessionManager

logger = logging.getLogger(__name__)


class OIDCAuthContext:
    """Singleton context for OIDC and JWT handling."""

    _instance: Optional['OIDCAuthContext'] = None
    enabled: bool
    oidc_client: Optional[OIDCClient]
    jwt_manager: Optional['JWTManager']
    session_manager: 'SessionManager | RedisSessionManager'

    def __new__(cls):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
            settings = load_settings()

            cls._instance.enabled = settings.oidc_enabled
            cls._instance.oidc_client = None
            cls._instance.jwt_manager = None
            
            # Choose session manager based on Redis configuration
            if settings.redis_url:
                try:
                    redis_password = settings.redis_password.get_secret_value()
                    cls._instance.session_manager = RedisSessionManager(
                        settings.redis_url,
                        redis_password,
                        settings.session_expiry_seconds
                    )
                    logger.info("Using Redis for session storage")
                except Exception as e:
                    logger.warning(f"Failed to initialize Redis session manager: {e}. Falling back to in-memory sessions.")
                    cls._instance.session_manager = SessionManager(settings.session_expiry_seconds)
            else:
                cls._instance.session_manager = SessionManager(settings.session_expiry_seconds)
                logger.info("Using in-memory session storage (redis_url not configured)")
            
            # Initialize JWT manager for OIDC or Basic Auth
            if settings.oidc_enabled or settings.basic_auth:
                if not settings.jwt_secret:
                    logger.error("JWT authentication enabled but jwt_secret is not set")
                else:
                    cls._instance.jwt_manager = JWTManager(
                        settings.jwt_secret,
                        settings.jwt_expiry_days
                    )
                    if settings.basic_auth:
                        logger.info("Basic Auth authentication enabled")

            # Initialize OIDC client if OIDC is enabled
            if settings.oidc_enabled:
                if not all([settings.oidc_provider_url, settings.oidc_client_id,
                           settings.oidc_client_secret, settings.oidc_redirect_uri]):
                    logger.error("OIDC enabled but missing required settings")
                else:
                    cls._instance.oidc_client = OIDCClient(settings, cls._instance.session_manager)
                    logger.info("OIDC authentication enabled")

        return cls._instance
