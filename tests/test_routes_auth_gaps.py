"""Login, logout, OIDC callback, lockout status and user/CSRF endpoints, end to end through the real app."""
import datetime
from urllib.parse import parse_qs, urlsplit

import pytest
from argon2 import PasswordHasher
from sqlalchemy.exc import OperationalError
from sqlmodel import Session, select

from llm_memedescriber import auth
from llm_memedescriber.auth import oidc
from llm_memedescriber.models import AuditLog, BasicAuthUser
from llm_memedescriber.routes import auth_routes
from tests.test_auth_oidc_gaps import FakeIdp, install_fake_idp

CHEAP = PasswordHasher(time_cost=1, memory_cost=8, parallelism=1)   # argon2 verifies with the parameters stored in the hash
SECRETS = dict(JWT_SECRET="j" * 40, CSRF_SECRET="c" * 40)
OIDC_ENV = dict(OIDC_ENABLED="true", OIDC_PROVIDER_URL="https://idp.test", OIDC_CLIENT_ID="c", OIDC_CLIENT_SECRET="s",
                OIDC_REDIRECT_URI="https://app.test/cb")
DB_DOWN = OperationalError("SELECT", {}, Exception("connection lost"))


@pytest.fixture
def basic(app_client):
    client = app_client(PUBLIC_MODE="false", BASIC_AUTH="true", **SECRETS)
    with Session(client.app.state.engine) as session:
        session.add(BasicAuthUser(username="bob", password_hash=CHEAP.hash("pw")))
        session.commit()
    return client


@pytest.fixture
def oidc_client(app_client):
    return app_client(PUBLIC_MODE="false", **OIDC_ENV, **SECRETS)


def audit_actions(client):
    with Session(client.app.state.engine) as session:
        return [row.action for row in session.exec(select(AuditLog).order_by(AuditLog.id)).all()]


def bob(client):
    with Session(client.app.state.engine) as session:
        return session.exec(select(BasicAuthUser)).one()


def login(client, password="pw"):
    return client.post("/auth/basic-login", json={"username": "bob", "password": password})


# ---------------------------------------------------------------- Basic Auth login

@pytest.mark.parametrize("mode", ["public", "oidc"])
def test_basic_login_is_not_available_outside_basic_mode(app_client, mode):
    client = app_client() if mode == "public" else app_client(PUBLIC_MODE="false", **OIDC_ENV, **SECRETS)

    response = login(client)

    assert response.status_code == 404
    assert "auth_token" not in client.cookies


def test_basic_login_cookie_is_http_only_secure_and_lax(basic):
    response = login(basic)

    cookie = response.headers["set-cookie"].lower()
    assert response.json()["status"] == "ok"
    assert "httponly" in cookie and "secure" in cookie and "samesite=lax" in cookie and "path=/" in cookie
    assert f"max-age={30 * 86400}" in cookie   # JWT_EXPIRY_DAYS default


@pytest.mark.parametrize("body", [{}, {"username": "bob"}, {"password": "pw"}, "nonsense"])
def test_basic_login_rejects_malformed_bodies(basic, body):
    assert basic.post("/auth/basic-login", json=body).status_code == 422


def test_basic_login_unknown_user_and_wrong_password_look_the_same(basic):
    unknown = basic.post("/auth/basic-login", json={"username": "ghost", "password": "pw"})
    wrong = login(basic, "nope")

    assert (unknown.status_code, unknown.json()) == (wrong.status_code, wrong.json()) == (401, {"detail": "Invalid credentials"})


def test_basic_login_locks_the_account_after_repeated_failures(basic):
    for _ in range(auth.BASIC_AUTH_MAX_ATTEMPTS):
        assert login(basic, "nope").status_code == 401

    assert login(basic, "pw").status_code == 401   # the right password no longer works while locked
    assert "auth_token" not in basic.cookies


def test_basic_login_is_rate_limited_per_client(basic):
    codes = [basic.post("/auth/basic-login", json={"username": "ghost", "password": "x"}).status_code for _ in range(11)]

    assert codes[:10] == [401] * 10 and codes[10] == 429


def test_basic_login_without_a_jwt_manager_is_a_server_error_and_sets_no_cookie(basic, monkeypatch):
    monkeypatch.setattr(auth_routes, "get_auth_context", lambda: type("Ctx", (), {"jwt_manager": None})())

    response = login(basic)

    assert response.status_code == 500 and response.json()["detail"] == "JWT not configured"
    assert "auth_token" not in basic.cookies


def test_basic_login_database_failure_is_a_server_error(basic, monkeypatch):
    def boom(*args, **kwargs):
        raise DB_DOWN

    monkeypatch.setattr(auth_routes, "verify_basic_auth_user", boom)

    response = login(basic)

    assert response.status_code == 500
    assert "auth_token" not in basic.cookies


# ---------------------------------------------------------------- lockout status

def test_lockout_status_is_not_applicable_outside_basic_mode(oidc_client):
    assert oidc_client.get("/api/auth/lockout-status", params={"username": "bob"}).status_code == 404


def test_lockout_status_does_not_reveal_whether_the_user_exists(basic):
    unknown = basic.get("/api/auth/lockout-status", params={"username": "ghost"}).json()

    assert unknown == {"locked": False, "attempts_left": 3, "retry_after_seconds": 0}
    assert basic.get("/api/auth/lockout-status", params={"username": "bob"}).json() == unknown


def test_lockout_status_requires_a_username(basic):
    assert basic.get("/api/auth/lockout-status").status_code == 422


def test_lockout_status_counts_down_attempts_then_reports_the_lock(basic):
    login(basic, "nope")
    assert basic.get("/api/auth/lockout-status", params={"username": "bob"}).json()["attempts_left"] == 2

    for _ in range(auth.BASIC_AUTH_MAX_ATTEMPTS - 1):
        login(basic, "nope")
    status = basic.get("/api/auth/lockout-status", params={"username": "bob"}).json()

    assert status["locked"] is True and status["attempts_left"] == 0
    assert 0 < status["retry_after_seconds"] <= auth.BASIC_AUTH_LOCKOUT_DELAYS[0]


def test_lockout_status_ignores_a_lock_that_has_expired(basic):
    with Session(basic.app.state.engine) as session:
        user = session.exec(select(BasicAuthUser)).one()
        user.failed_attempts = auth.BASIC_AUTH_MAX_ATTEMPTS
        user.locked_until = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(seconds=1)
        session.add(user)
        session.commit()

    assert basic.get("/api/auth/lockout-status", params={"username": "bob"}).json() == {
        "locked": False, "attempts_left": 0, "retry_after_seconds": 0}


# ---------------------------------------------------------------- OIDC login redirect

@pytest.mark.parametrize("mode", ["public", "basic"])
def test_oidc_login_and_callback_are_unavailable_outside_oidc_mode(app_client, mode):
    client = app_client() if mode == "public" else app_client(PUBLIC_MODE="false", BASIC_AUTH="true", **SECRETS)

    assert client.get("/auth/login", follow_redirects=False).status_code == 503
    assert client.get("/auth/callback", params={"code": "c", "state": "s"}, follow_redirects=False).status_code == 503


def start_login(client):
    """Follow the redirect to the provider by hand; returns the state the app generated."""
    response = client.get("/auth/login", follow_redirects=False)
    assert response.status_code == 307
    location = urlsplit(response.headers["location"])
    assert f"{location.scheme}://{location.netloc}{location.path}" == "https://idp.test/api/oidc/authorization"
    return parse_qs(location.query)["state"][0]


def test_oidc_login_redirects_to_the_provider_with_a_fresh_state_each_time(oidc_client):
    assert start_login(oidc_client) != start_login(oidc_client)


# ---------------------------------------------------------------- OIDC callback

@pytest.fixture
def idp(monkeypatch):
    return install_fake_idp(monkeypatch, FakeIdp(userinfo={"sub": "u1", "name": "Una", "preferred_username": "una",
                                                           "email": "una@x"}))


def callback(client, **params):
    return client.get("/auth/callback", params=params, follow_redirects=False)


def test_callback_success_creates_a_session_cookie_that_authenticates(oidc_client, idp):
    state = start_login(oidc_client)

    response = callback(oidc_client, code="code-1", state=state)

    assert (response.status_code, response.headers["location"]) == (302, "/")
    cookie = response.headers["set-cookie"].lower()
    assert "httponly" in cookie and "secure" in cookie and "samesite=strict" in cookie
    user = oidc_client.get("/auth/user").json()
    assert user["user_id"] == "u1" and user["email"] == "una@x"
    assert audit_actions(oidc_client) == ["OIDC_LOGIN_SUCCESS"]
    assert parse_qs(idp.requests[0].content.decode())["code"] == ["code-1"]


def test_callback_replaces_a_pre_login_session(oidc_client, idp):
    manager = auth.OIDCAuthContext().session_manager
    old = manager.create_session("attacker-chosen", {"sub": "attacker-chosen"})
    oidc_client.cookies.set("session_id", old, domain="testserver.local")

    response = callback(oidc_client, code="c", state=start_login(oidc_client))

    assert manager.get_session(old) is None
    assert old not in response.headers["set-cookie"]
    assert oidc_client.get("/auth/user").json()["user_id"] == "u1"


def test_callback_state_cannot_be_replayed(oidc_client, idp):
    state = start_login(oidc_client)
    assert callback(oidc_client, code="c", state=state).status_code == 302
    oidc_client.cookies.clear()

    replay = callback(oidc_client, code="c", state=state)

    assert replay.status_code == 400 and "state" in replay.json()["detail"]
    assert len(idp.requests) == 2   # token + userinfo of the first run only


@pytest.mark.parametrize("params, status, action", [
    ({"error": "access_denied", "error_description": "nope"}, 400, "OIDC_CALLBACK_ERROR"),
    ({"state": "s"}, 400, "OIDC_CALLBACK_MISSING_CODE"),
    ({"code": "c"}, 400, "OIDC_CALLBACK_MISSING_STATE"),
    ({"code": "c", "state": "never-issued"}, 400, "OIDC_CALLBACK_INVALID_STATE"),
])
def test_callback_rejects_bad_requests_and_audits_them(oidc_client, idp, params, status, action):
    response = callback(oidc_client, **params)

    assert response.status_code == status
    assert audit_actions(oidc_client) == [action]
    assert "session_id" not in oidc_client.cookies
    assert idp.requests == []   # nothing reached the provider


def test_callback_error_from_the_provider_is_reported(oidc_client, idp):
    detail = callback(oidc_client, error="access_denied", error_description="User said no").json()["detail"]

    assert "access_denied" in detail and "User said no" in detail


def test_callback_when_the_provider_rejects_the_code_is_a_generic_server_error(monkeypatch, oidc_client):
    install_fake_idp(monkeypatch, FakeIdp(token_status=400))

    response = callback(oidc_client, code="bad", state=start_login(oidc_client))

    assert (response.status_code, response.json()) == (500, {"detail": "Authentication failed"})   # no provider details leak
    assert audit_actions(oidc_client) == ["OIDC_CALLBACK_FAILED"]
    assert "session_id" not in oidc_client.cookies


def test_callback_with_a_verified_state_but_no_pkce_record_fails_closed(oidc_client, idp):
    state = "state-without-pkce"
    auth.OIDCAuthContext().session_manager.store_oauth_state(state)

    response = callback(oidc_client, code="c", state=state)

    assert response.status_code == 500
    assert idp.requests == []
    assert audit_actions(oidc_client) == ["OIDC_CALLBACK_FAILED"]


# ---------------------------------------------------------------- logout, current user, CSRF token

def csrf_headers(client):
    return {"X-CSRF-Token": client.get("/api/csrf-token").json()["csrf_token"]}


def test_oidc_logout_revokes_the_session_clears_cookies_and_audits(oidc_client, idp):
    callback(oidc_client, code="c", state=start_login(oidc_client))
    session_id = oidc_client.cookies.get("session_id")

    response = oidc_client.post("/auth/logout", headers=csrf_headers(oidc_client), follow_redirects=False)

    assert (response.status_code, response.headers["location"]) == (302, "/login")
    deleted = " ".join(response.headers.get_list("set-cookie")).lower()
    assert "session_id" in deleted and "auth_token" in deleted and "max-age=0" in deleted
    assert auth.OIDCAuthContext().session_manager.get_session(session_id) is None
    assert audit_actions(oidc_client)[-1] == "LOGOUT"


def test_logout_without_csrf_token_keeps_the_session_alive(oidc_client, idp):
    callback(oidc_client, code="c", state=start_login(oidc_client))
    session_id = oidc_client.cookies.get("session_id")

    response = oidc_client.post("/auth/logout", follow_redirects=False)

    assert response.status_code == 403
    assert auth.OIDCAuthContext().session_manager.get_session(session_id) is not None


def test_logout_of_an_anonymous_caller_still_redirects_and_audits_nothing(oidc_client):
    response = oidc_client.post("/auth/logout", follow_redirects=False)

    assert (response.status_code, response.headers["location"]) == (302, "/login")
    assert audit_actions(oidc_client) == []


def test_logout_survives_a_failure_to_identify_the_user(basic, monkeypatch):
    def boom(request):
        raise DB_DOWN

    monkeypatch.setattr(auth_routes, "get_user_from_request", boom)

    response = basic.post("/auth/logout", follow_redirects=False)

    assert response.status_code == 302
    assert audit_actions(basic) == []


def test_basic_logout_clears_the_login_cookie_and_audits(basic):
    login(basic)

    response = basic.post("/auth/logout", headers=csrf_headers(basic), follow_redirects=False)

    assert response.status_code == 302
    assert audit_actions(basic) == ["LOGOUT"]
    assert basic.get("/auth/user").status_code == 401   # the browser cookie jar dropped auth_token


@pytest.mark.parametrize("env", [
    dict(PUBLIC_MODE="true"),   # public mode has no user identity
    dict(PUBLIC_MODE="false", BASIC_AUTH="true", **SECRETS),
    dict(PUBLIC_MODE="false", **OIDC_ENV, **SECRETS),
], ids=["public", "basic", "oidc"])
def test_current_user_requires_authentication_in_every_mode(app_client, env):
    assert app_client(**env).get("/auth/user").status_code == 401


def test_current_user_reports_the_basic_auth_identity(basic):
    login(basic)

    assert basic.get("/auth/user").json() == {"user_id": "bob", "name": "bob", "email": None, "picture": None}


def test_csrf_token_is_bound_to_the_caller_and_needs_authentication(basic):
    assert basic.get("/api/csrf-token").status_code == 401
    login(basic)
    first = basic.get("/api/csrf-token").json()["csrf_token"]

    assert len(first) == 64 and basic.get("/api/csrf-token").json()["csrf_token"] == first
    basic.cookies.set("auth_token", "tampered")
    assert basic.get("/api/csrf-token").status_code == 401
