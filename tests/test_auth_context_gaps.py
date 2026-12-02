"""OIDCAuthContext wiring: which session store, JWT manager and OIDC client each configuration gets."""
import pytest
from redis.exceptions import ConnectionError as RedisConnectionError

from llm_memedescriber.auth import OIDCAuthContext, OIDCClient, RedisSessionManager, SessionManager, JWTManager, context
from tests._helpers import create_oidc_settings

PUBLIC = dict(public_mode=True, oidc_enabled=False, oidc_provider_url=None, oidc_client_id=None, oidc_client_secret=None,
              oidc_redirect_uri=None, jwt_secret=None, csrf_secret=None)


@pytest.fixture
def build(monkeypatch):
    """Factory: a fresh context built from the real settings object with `overrides` forced on top.

    model_copy skips validation, so the half-configured states that the Settings validators forbid can be tried.
    """
    from llm_memedescriber.config import Settings

    def make(base="public", **overrides):
        settings = (Settings(**PUBLIC) if base == "public" else create_oidc_settings()).model_copy(update=overrides)
        monkeypatch.setattr(OIDCAuthContext, "_instance", None)
        monkeypatch.setattr(context, "load_settings", lambda: settings)
        return OIDCAuthContext()
    return make


def test_public_mode_has_neither_jwt_manager_nor_oidc_client(build):
    ctx = build()

    assert (ctx.enabled, ctx.jwt_manager, ctx.oidc_client) == (False, None, None)
    assert type(ctx.session_manager) is SessionManager


def test_the_context_is_a_singleton(build):
    ctx = build()

    assert OIDCAuthContext() is ctx


def test_oidc_mode_gets_jwt_manager_and_client_sharing_the_session_store(build):
    ctx = build(base="oidc")

    assert ctx.enabled is True
    assert isinstance(ctx.jwt_manager, JWTManager)
    assert isinstance(ctx.oidc_client, OIDCClient)
    assert ctx.oidc_client.session_manager is ctx.session_manager


def test_basic_auth_gets_a_jwt_manager_but_no_oidc_client(build):
    from pydantic import SecretStr
    ctx = build(basic_auth=True, public_mode=False, jwt_secret=SecretStr("j" * 40))

    assert isinstance(ctx.jwt_manager, JWTManager)
    assert ctx.oidc_client is None


def test_missing_jwt_secret_leaves_no_jwt_manager(build):
    ctx = build(base="oidc", jwt_secret=None)

    assert ctx.jwt_manager is None
    assert isinstance(ctx.oidc_client, OIDCClient)   # the rest still comes up


@pytest.mark.parametrize("missing", ["oidc_provider_url", "oidc_client_id", "oidc_client_secret", "oidc_redirect_uri"])
def test_incomplete_oidc_settings_leave_no_client(build, missing):
    ctx = build(base="oidc", **{missing: None})

    assert ctx.enabled is True and ctx.oidc_client is None


def test_redis_is_used_when_configured(build, monkeypatch):
    from pydantic import SecretStr
    created = []

    class FakeRedisManager:
        def __init__(self, url, password, expiry):
            created.append((url, password, expiry))

    monkeypatch.setattr(context, "RedisSessionManager", FakeRedisManager)

    ctx = build(redis_url="redis://r:6379/0", redis_password=SecretStr("pw"), session_expiry_seconds=77)

    assert isinstance(ctx.session_manager, FakeRedisManager)
    assert created == [("redis://r:6379/0", "pw", 77)]


def test_unreachable_redis_falls_back_to_in_memory_sessions(build, monkeypatch):
    from pydantic import SecretStr

    def refuse(*args, **kwargs):
        raise RedisConnectionError("down")

    monkeypatch.setattr(context, "RedisSessionManager", refuse)

    ctx = build(redis_url="redis://r:6379/0", redis_password=SecretStr("pw"), session_expiry_seconds=77)

    assert type(ctx.session_manager) is SessionManager
    assert ctx.session_manager.expiry_seconds == 77


def test_real_redis_manager_class_is_the_one_wired(build):
    # Guards the monkeypatching above: the name patched must be the class the context really uses.
    assert context.RedisSessionManager is RedisSessionManager
