"""OIDC authorization-code flow with PKCE."""

import base64
import hashlib
import logging
import secrets
from typing import Any, Dict
from urllib.parse import urlencode

from authlib.integrations.httpx_client import AsyncOAuth2Client

logger = logging.getLogger(__name__)


class OIDCClient:
    """Manages OIDC authentication flow with Authelia.
    
    Supports PKCE (Proof Key for Code Exchange) for enhanced security.
    """
    
    def __init__(self, settings, session_manager=None):
        self.settings = settings
        self.provider_url = settings.oidc_provider_url
        self.client_id = settings.oidc_client_id
        self.client_secret = settings.oidc_client_secret.get_secret_value() if settings.oidc_client_secret else None
        self.redirect_uri = settings.oidc_redirect_uri
        self.scopes = settings.oidc_scopes

        # SSL verification settings
        self.verify_ssl = settings.oidc_verify_ssl
        self.ca_bundle = settings.oidc_ca_bundle_path if settings.oidc_ca_bundle_path else True
        # If ca_bundle_path not set, use default True (system CA bundle)

        # PKCE state storage (uses session_manager if provided, otherwise fallback to in-memory)
        self.session_manager = session_manager
        self.pkce_states = {} if not session_manager else None
    
    def _generate_pkce_pair(self) -> Dict[str, str]:
        """Generate PKCE code_verifier and code_challenge for S256."""
        # Generate random code_verifier (43-128 characters, unreserved characters only)
        code_verifier = base64.urlsafe_b64encode(secrets.token_bytes(32)).decode('utf-8').rstrip('=')
        
        # Create code_challenge as SHA256(code_verifier)
        code_challenge = base64.urlsafe_b64encode(
            hashlib.sha256(code_verifier.encode('utf-8')).digest()
        ).decode('utf-8').rstrip('=')
        
        return {
            'code_verifier': code_verifier,
            'code_challenge': code_challenge
        }
        
    def get_authorization_url(self, state: str) -> str:
        """Generate authorization URL for OIDC provider with PKCE.

        Generates PKCE code_challenge and stores code_verifier for later token exchange.
        """
        # Generate PKCE pair
        pkce = self._generate_pkce_pair()

        # Store PKCE state (use session_manager if available, otherwise in-memory)
        if self.session_manager:
            self.session_manager.store_pkce_state(state, pkce)
        else:
            self.pkce_states[state] = pkce

        params = {
            'client_id': self.client_id,
            'redirect_uri': self.redirect_uri,
            'response_type': 'code',
            'scope': self.scopes,
            'state': state,
            'code_challenge': pkce['code_challenge'],
            'code_challenge_method': 'S256',  # Use SHA256 for code challenge
        }
        return f"{self.provider_url}/api/oidc/authorization?{urlencode(params)}"
    
    async def exchange_code_for_token(self, code: str, state: str) -> Dict[str, Any]:
        """Exchange authorization code for tokens (backend call).

        Verifies OIDC provider SSL certificate to prevent MITM attacks.
        Uses PKCE code_verifier to prevent authorization code interception.
        """
        # Get the stored code_verifier for this state
        if self.session_manager:
            pkce_data = self.session_manager.get_pkce_state(state)
            if not pkce_data:
                raise ValueError("Invalid state - PKCE verifier not found")
            code_verifier = pkce_data['code_verifier']
        else:
            if state not in self.pkce_states:
                raise ValueError("Invalid state - PKCE verifier not found")
            code_verifier = self.pkce_states[state]['code_verifier']
            del self.pkce_states[state]  # Clean up
        
        # Determine SSL verification parameter
        verify = self.ca_bundle if self.verify_ssl else False
        
        async with AsyncOAuth2Client(
            client_id=self.client_id,
            client_secret=self.client_secret,
            verify=verify  # SSL certificate verification
        ) as client:
            token = await client.fetch_token(
                f"{self.provider_url}/api/oidc/token",
                code=code,
                redirect_uri=self.redirect_uri,
                code_verifier=code_verifier,  # Send PKCE verifier
            )
            return token
    
    async def get_userinfo(self, access_token: str) -> Dict[str, Any]:
        """Get user info from OIDC provider.
        
        Verifies OIDC provider SSL certificate to prevent MITM attacks.
        """
        # Determine SSL verification parameter
        verify = self.ca_bundle if self.verify_ssl else False
        
        async with AsyncOAuth2Client(
            client_id=self.client_id,
            client_secret=self.client_secret,
            token={'access_token': access_token, 'token_type': 'Bearer'},
            verify=verify  # SSL certificate verification
        ) as client:
            userinfo = await client.get(f"{self.provider_url}/api/oidc/userinfo")
            return userinfo.json()


def generate_state_token() -> str:
    """Generate CSRF state token for OIDC flow."""
    return secrets.token_urlsafe(32)
