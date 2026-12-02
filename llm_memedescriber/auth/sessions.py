"""Session, OAuth-state and PKCE-state storage: in memory, or in Redis when configured."""

import json
import logging
import secrets
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Optional

import redis
from redis.exceptions import RedisError

logger = logging.getLogger(__name__)


class SessionManager:
    """Manages session state (stored in application memory or cache)."""
    
    def __init__(self, expiry_seconds: int = 86400):
        self.expiry_seconds = expiry_seconds
        self._sessions: Dict[str, Dict[str, Any]] = {}
    
    def create_session(self, user_id: str, user_info: Dict[str, Any]) -> str:
        """Create a new session, return session ID."""
        session_id = secrets.token_urlsafe(32)
        self._sessions[session_id] = {
            'user_id': user_id,
            'user_info': user_info,
            'created_at': datetime.now(timezone.utc),
            'last_activity': datetime.now(timezone.utc),
        }
        logger.debug(f"Session created: {session_id} for user {user_id}")
        return session_id
    
    def get_session(self, session_id: str) -> Optional[Dict[str, Any]]:
        """Get session data, return None if expired."""
        session = self._sessions.get(session_id)
        if not session:
            return None
        
        created = session['created_at']
        if datetime.now(timezone.utc) - created > timedelta(seconds=self.expiry_seconds):
            del self._sessions[session_id]
            logger.debug(f"Session expired: {session_id}")
            return None
        
        session['last_activity'] = datetime.now(timezone.utc)
        return session
    
    def revoke_session(self, session_id: str) -> bool:
        """Revoke (delete) a session."""
        if session_id in self._sessions:
            del self._sessions[session_id]
            logger.debug(f"Session revoked: {session_id}")
            return True
        return False
    
    def cleanup_expired(self):
        """Remove all expired sessions (call periodically)."""
        now = datetime.now(timezone.utc)
        expired = [
            sid for sid, session in self._sessions.items()
            if now - session['created_at'] > timedelta(seconds=self.expiry_seconds)
        ]
        for sid in expired:
            del self._sessions[sid]
        if expired:
            logger.debug(f"Cleaned up {len(expired)} expired sessions")

    # OAuth/PKCE state storage methods
    def store_oauth_state(self, state: str, ttl_seconds: int = 300) -> bool:
        """Store OAuth state token with expiry (default 5 minutes)."""
        if not hasattr(self, '_oauth_states'):
            self._oauth_states = {}
        self._oauth_states[state] = datetime.now(timezone.utc)
        return True

    def verify_oauth_state(self, state: str) -> bool:
        """Verify and consume OAuth state token."""
        if not hasattr(self, '_oauth_states'):
            return False
        if state not in self._oauth_states:
            return False
        state_time = self._oauth_states[state]
        if datetime.now(timezone.utc) - state_time > timedelta(seconds=300):
            del self._oauth_states[state]
            return False
        del self._oauth_states[state]
        return True

    def store_pkce_state(self, state: str, pkce_data: Dict[str, str], ttl_seconds: int = 300) -> bool:
        """Store PKCE verifier with expiry (default 5 minutes)."""
        if not hasattr(self, '_pkce_states'):
            self._pkce_states = {}
        self._pkce_states[state] = {
            'data': pkce_data,
            'created_at': datetime.now(timezone.utc)
        }
        return True

    def get_pkce_state(self, state: str) -> Optional[Dict[str, str]]:
        """Get and consume PKCE verifier."""
        if not hasattr(self, '_pkce_states'):
            return None
        if state not in self._pkce_states:
            return None
        entry = self._pkce_states[state]
        if datetime.now(timezone.utc) - entry['created_at'] > timedelta(seconds=300):
            del self._pkce_states[state]
            return None
        pkce_data = entry['data']
        del self._pkce_states[state]
        return pkce_data


class RedisSessionManager:
    """Manages session state using Redis as backend."""
    
    def __init__(self, redis_url: str, redis_password: str, expiry_seconds: int = 86400):
        self.expiry_seconds = expiry_seconds
        self.redis_client = redis.from_url(
            redis_url,
            password=redis_password,
            decode_responses=True,
            socket_connect_timeout=5,
            socket_keepalive=True
        )
        
        try:
            self.redis_client.ping()
            logger.info(f"Connected to Redis at {redis_url}")
        except RedisError as e:
            logger.error(f"Failed to connect to Redis: {e}")
            raise
    
    def create_session(self, user_id: str, user_info: Dict[str, Any]) -> str:
        """Create a new session, return session ID."""
        session_id = secrets.token_urlsafe(32)
        
        session_data = {
            'user_id': user_id,
            'user_info': user_info,  # Store as dict, will serialize to JSON
            'created_at': datetime.now(timezone.utc).isoformat(),
            'last_activity': datetime.now(timezone.utc).isoformat(),
        }
        
        # Use SETEX to set with automatic expiry
        self.redis_client.setex(
            f"session:{session_id}",
            self.expiry_seconds,
            json.dumps(session_data)
        )
        
        logger.debug(f"Session created in Redis: {session_id} for user {user_id}")
        return session_id
    
    def get_session(self, session_id: str) -> Optional[Dict[str, Any]]:
        """Get session data, return None if expired or not found."""
        try:
            session_data_str = self.redis_client.get(f"session:{session_id}")
            if not session_data_str:
                return None
            
            # Update TTL on access
            self.redis_client.expire(f"session:{session_id}", self.expiry_seconds)
            
            # Parse from JSON
            return json.loads(session_data_str)
        except (RedisError, ValueError) as e:  # ValueError: corrupt JSON payload
            logger.debug(f"Error retrieving session {session_id}: {e}")
            return None
    
    def revoke_session(self, session_id: str) -> bool:
        """Revoke (delete) a session."""
        try:
            result = self.redis_client.delete(f"session:{session_id}")
            if result:
                logger.debug(f"Session revoked in Redis: {session_id}")
            return result > 0
        except RedisError as e:
            logger.debug(f"Error revoking session {session_id}: {e}")
            return False
    
    def cache_stats(self, stats: Dict[str, Any], ttl_seconds: int = 60) -> bool:
        """Cache application statistics with TTL (default 60 seconds).
        
        Args:
            stats: Statistics dictionary to cache
            ttl_seconds: Time-to-live in seconds (default 60)
            
        Returns:
            True if cached successfully, False otherwise
        """
        try:
            self.redis_client.setex(
                "cache:stats",
                ttl_seconds,
                json.dumps(stats)
            )
            logger.debug(f"Stats cached in Redis with TTL {ttl_seconds}s")
            return True
        except (RedisError, TypeError, ValueError) as e:  # TypeError/ValueError: payload json cannot serialize
            logger.exception(f"Failed to cache stats: {e}")
            return False
    
    def get_cached_stats(self) -> Optional[Dict[str, Any]]:
        """Retrieve cached statistics if available.
        
        Returns:
            Stats dictionary if cache hit, None if cache miss or expired
        """
        try:
            cached_data = self.redis_client.get("cache:stats")
            if cached_data:
                logger.debug("Stats cache hit")
                return json.loads(cached_data)
            logger.debug("Stats cache miss")
            return None
        except (RedisError, ValueError) as e:  # ValueError: corrupt JSON payload
            logger.exception(f"Error retrieving cached stats: {e}")
            return None
    

    def cleanup_expired(self):
        """Redis handles TTL automatically, but we can log for monitoring."""
        try:
            # Get count of active sessions
            pattern = "session:*"
            cursor = 0
            count = 0

            while True:
                cursor, keys = self.redis_client.scan(cursor, match=pattern, count=100)
                count += len(keys)
                if cursor == 0:
                    break

            if count > 0:
                logger.debug(f"Active sessions in Redis: {count}")
        except RedisError as e:
            logger.debug(f"Error checking active sessions: {e}")

    # OAuth/PKCE state storage methods
    def store_oauth_state(self, state: str, ttl_seconds: int = 300) -> bool:
        """Store OAuth state token with expiry (default 5 minutes) in Redis."""
        try:
            self.redis_client.setex(
                f"oauth_state:{state}",
                ttl_seconds,
                datetime.now(timezone.utc).isoformat()
            )
            logger.debug(f"OAuth state stored in Redis: {state}")
            return True
        except RedisError as e:
            logger.exception(f"Failed to store OAuth state: {e}")
            return False

    def verify_oauth_state(self, state: str) -> bool:
        """Verify and consume OAuth state token from Redis."""
        try:
            result = self.redis_client.get(f"oauth_state:{state}")
            if result:
                self.redis_client.delete(f"oauth_state:{state}")
                logger.debug(f"OAuth state verified and consumed: {state}")
                return True
            return False
        except RedisError as e:
            logger.exception(f"Error verifying OAuth state: {e}")
            return False

    def store_pkce_state(self, state: str, pkce_data: Dict[str, str], ttl_seconds: int = 300) -> bool:
        """Store PKCE verifier with expiry (default 5 minutes) in Redis."""
        try:
            self.redis_client.setex(
                f"pkce_state:{state}",
                ttl_seconds,
                json.dumps(pkce_data)
            )
            logger.debug(f"PKCE state stored in Redis: {state}")
            return True
        except (RedisError, TypeError, ValueError) as e:  # TypeError/ValueError: payload json cannot serialize
            logger.exception(f"Failed to store PKCE state: {e}")
            return False

    def get_pkce_state(self, state: str) -> Optional[Dict[str, str]]:
        """Get and consume PKCE verifier from Redis."""
        try:
            pkce_data_str = self.redis_client.get(f"pkce_state:{state}")
            if not pkce_data_str:
                return None
            self.redis_client.delete(f"pkce_state:{state}")
            logger.debug(f"PKCE state retrieved and consumed: {state}")
            # Parse from JSON (decode_responses=True ensures string type)
            return json.loads(str(pkce_data_str))
        except (RedisError, ValueError) as e:  # ValueError: corrupt JSON payload
            logger.exception(f"Error retrieving PKCE state: {e}")
            return None
