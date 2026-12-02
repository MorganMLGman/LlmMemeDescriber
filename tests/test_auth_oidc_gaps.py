"""OIDC client: PKCE pair, authorization URL, code exchange and userinfo against a faked provider (no network)."""
import asyncio
import base64
import hashlib
import json
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest

from llm_memedescriber.auth import OIDCClient, SessionManager, generate_state_token, oidc
from tests._helpers import create_oidc_settings


class FakeIdp:
    """Handler for httpx.MockTransport: records requests and answers the token and userinfo endpoints."""

    def __init__(self, token_status=200, userinfo=None):
        self.requests = []
        self.client_kwargs = []
        self.token_status = token_status
        self.userinfo = userinfo if userinfo is not None else {"sub": "u1", "email": "u@x"}

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if request.url.path.endswith("/token"):
            if self.token_status != 200:
                return httpx.Response(self.token_status, json={"error": "invalid_grant"})
            return httpx.Response(200, json={"access_token": "at-1", "token_type": "Bearer"})
        if request.url.path.endswith("/userinfo"):
            return httpx.Response(200, json=self.userinfo)
        return httpx.Response(404)


def install_fake_idp(monkeypatch, idp: FakeIdp) -> FakeIdp:
    """Route every AsyncOAuth2Client the module creates through `idp`, remembering how it was constructed."""
    real = oidc.AsyncOAuth2Client

    class Routed(real):
        def __init__(self, *args, **kwargs):
            idp.client_kwargs.append(dict(kwargs))
            super().__init__(*args, transport=httpx.MockTransport(idp), **kwargs)

    monkeypatch.setattr(oidc, "AsyncOAuth2Client", Routed)
    return idp


def s256(verifier: str) -> str:
    return base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).decode().rstrip("=")


@pytest.fixture
def idp(monkeypatch):
    return install_fake_idp(monkeypatch, FakeIdp())


def client(session_manager=None, **overrides):
    return OIDCClient(create_oidc_settings(overrides), session_manager)


def test_pkce_pair_is_s256_of_the_verifier_and_fresh_every_time():
    c = client()
    first, second = c._generate_pkce_pair(), c._generate_pkce_pair()

    assert first["code_challenge"] == s256(first["code_verifier"])
    assert 43 <= len(first["code_verifier"]) <= 128
    assert "=" not in first["code_verifier"] + first["code_challenge"]
    assert first["code_verifier"] != second["code_verifier"]


def test_state_tokens_are_unique_and_url_safe():
    tokens = {generate_state_token() for _ in range(20)}

    assert len(tokens) == 20
    assert all(len(t) >= 43 and "+" not in t and "/" not in t for t in tokens)


def test_authorization_url_carries_the_pkce_challenge_and_keeps_the_verifier_locally():
    c = client()

    url = urlsplit(c.get_authorization_url("st"))
    query = {k: v[0] for k, v in parse_qs(url.query).items()}

    assert f"{url.scheme}://{url.netloc}{url.path}" == "https://auth.example.com/api/oidc/authorization"
    assert query["client_id"] == "client123"
    assert query["redirect_uri"] == "https://app.example.com/callback"
    assert query["response_type"] == "code" and query["state"] == "st"
    assert query["scope"] == "openid profile email"
    assert query["code_challenge_method"] == "S256"
    assert query["code_challenge"] == s256(c.pkce_states["st"]["code_verifier"])
    assert "code_verifier" not in query   # the verifier never travels through the browser


def test_authorization_url_stores_pkce_in_the_session_manager_when_given_one():
    manager = SessionManager()
    c = client(manager)

    c.get_authorization_url("st")

    assert c.pkce_states is None
    assert manager.get_pkce_state("st")["code_verifier"]


def test_exchange_sends_the_verifier_and_consumes_the_state(idp):
    c = client()
    c.get_authorization_url("st")
    verifier = c.pkce_states["st"]["code_verifier"]

    token = asyncio.run(c.exchange_code_for_token("the-code", "st"))

    assert token["access_token"] == "at-1"
    body = parse_qs(idp.requests[0].content.decode())
    assert body["code"] == ["the-code"] and body["code_verifier"] == [verifier]
    assert body["redirect_uri"] == ["https://app.example.com/callback"]
    assert idp.requests[0].url == "https://auth.example.com/api/oidc/token"
    assert "st" not in c.pkce_states
    with pytest.raises(ValueError, match="PKCE"):   # replaying the same state fails
        asyncio.run(c.exchange_code_for_token("the-code", "st"))
    assert len(idp.requests) == 1


def test_exchange_through_a_session_manager_consumes_its_state_too(idp):
    manager = SessionManager()
    c = client(manager)
    c.get_authorization_url("st")

    assert asyncio.run(c.exchange_code_for_token("code", "st"))["access_token"] == "at-1"
    with pytest.raises(ValueError, match="PKCE"):
        asyncio.run(c.exchange_code_for_token("code", "st"))


@pytest.mark.parametrize("with_manager", [False, True])
def test_exchange_with_an_unknown_state_never_reaches_the_provider(idp, with_manager):
    c = client(SessionManager() if with_manager else None)

    with pytest.raises(ValueError, match="Invalid state"):
        asyncio.run(c.exchange_code_for_token("code", "forged"))

    assert idp.requests == []


def test_provider_rejecting_the_code_surfaces_as_an_error(monkeypatch):
    install_fake_idp(monkeypatch, FakeIdp(token_status=400))
    c = client()
    c.get_authorization_url("st")

    with pytest.raises(Exception) as excinfo:   # authlib's OAuthError
        asyncio.run(c.exchange_code_for_token("bad", "st"))

    assert "invalid_grant" in str(excinfo.value)


def test_userinfo_sends_the_bearer_token(idp):
    info = asyncio.run(client().get_userinfo("at-1"))

    assert info == {"sub": "u1", "email": "u@x"}
    assert idp.requests[0].headers["authorization"] == "Bearer at-1"
    assert idp.requests[0].url == "https://auth.example.com/api/oidc/userinfo"


@pytest.mark.parametrize("overrides, expected", [
    ({}, True),
    ({"oidc_verify_ssl": False}, False),
    ({"oidc_ca_bundle_path": "/etc/ca.pem"}, "/etc/ca.pem"),
    ({"oidc_verify_ssl": False, "oidc_ca_bundle_path": "/etc/ca.pem"}, False),
])
def test_tls_verification_setting_reaches_both_provider_calls(idp, overrides, expected):
    c = client(**overrides)
    c.get_authorization_url("st")

    asyncio.run(c.exchange_code_for_token("code", "st"))
    asyncio.run(c.get_userinfo("at-1"))

    assert [kw["verify"] for kw in idp.client_kwargs] == [expected, expected]


def test_client_without_a_secret_is_a_public_client():
    assert client(oidc_client_secret=None).client_secret is None
    assert client().client_secret == "env-client-secret"
