"""Shared auth dependencies: user-info validation, session-cookie and Bearer paths per mode, CSRF binding."""
import pytest
from argon2 import PasswordHasher
from fastapi import HTTPException
from sqlmodel import Session, select

from llm_memedescriber import auth
from llm_memedescriber.models import BasicAuthUser, UserToken
from llm_memedescriber.routes import deps

SECRETS = dict(JWT_SECRET="j" * 40, CSRF_SECRET="c" * 40)
CHEAP = PasswordHasher(time_cost=1, memory_cost=8, parallelism=1)
OIDC_ENV = dict(OIDC_ENABLED="true", OIDC_PROVIDER_URL="https://idp.test", OIDC_CLIENT_ID="c", OIDC_CLIENT_SECRET="s",
                OIDC_REDIRECT_URI="https://app.test/cb")


@pytest.fixture
def basic(app_client):
    client = app_client(PUBLIC_MODE="false", BASIC_AUTH="true", **SECRETS)
    with Session(client.app.state.engine) as session:
        session.add(BasicAuthUser(username="bob", password_hash=CHEAP.hash("pw")))
        session.commit()
    return client


@pytest.fixture
def oidc(app_client):
    return app_client(PUBLIC_MODE="false", **OIDC_ENV, **SECRETS)


def session_cookie(client, user_info):
    sid = auth.OIDCAuthContext().session_manager.create_session("x", user_info)
    client.cookies.set("session_id", sid, domain="testserver.local")
    return sid


# ---------------------------------------------------------------- _validate_user_info

@pytest.mark.parametrize("info, fragment", [({}, "missing user claims"), (None, "missing user claims"),
                                            ({"name": "n"}, "'sub'"), ({"sub": ""}, "'sub'"), ({"sub": None}, "'sub'")])
def test_user_info_without_a_subject_is_rejected(info, fragment):
    with pytest.raises(HTTPException) as excinfo:
        deps._validate_user_info(info)

    assert excinfo.value.status_code == 401 and fragment in excinfo.value.detail


def test_user_info_with_a_subject_is_returned_unchanged():
    info = {"sub": "u1", "email": "u@x"}

    assert deps._validate_user_info(info) is info


# ---------------------------------------------------------------- OIDC session cookies

def test_oidc_session_cookie_authenticates_api_requests(oidc):
    session_cookie(oidc, {"sub": "u1", "name": "Una"})

    assert oidc.get("/memes").status_code == 200
    assert oidc.get("/auth/user").json()["user_id"] == "u1"


@pytest.mark.parametrize("info, fragment", [({}, "user claims"), ({"name": "no subject"}, "'sub'")])
def test_oidc_session_without_a_subject_is_not_logged_in(oidc, info, fragment):
    session_cookie(oidc, info)

    response = oidc.get("/memes")

    assert response.status_code == 401 and fragment in response.json()["detail"]


def test_unknown_or_revoked_oidc_session_cookie_is_not_logged_in(oidc):
    sid = session_cookie(oidc, {"sub": "u1"})
    assert oidc.get("/memes").status_code == 200

    auth.OIDCAuthContext().session_manager.revoke_session(sid)

    assert oidc.get("/memes").status_code == 401
    assert oidc.get("/api/csrf-token").status_code == 401


def test_oidc_session_cookie_wins_over_a_bad_bearer_header(oidc):
    session_cookie(oidc, {"sub": "u1"})

    assert oidc.get("/memes", headers={"Authorization": "Bearer junk"}).status_code == 200


def test_oidc_session_cookie_is_checked_for_csrf_on_mutations(oidc):
    session_cookie(oidc, {"sub": "u1"})

    assert oidc.post("/auth/logout", follow_redirects=False).status_code == 403
    token = oidc.get("/api/csrf-token").json()["csrf_token"]
    assert oidc.post("/auth/logout", headers={"X-CSRF-Token": token}, follow_redirects=False).status_code == 302


def test_csrf_token_is_bound_to_the_session_cookie(oidc):
    session_cookie(oidc, {"sub": "u1"})
    first = oidc.get("/api/csrf-token").json()["csrf_token"]
    oidc.cookies.clear()
    session_cookie(oidc, {"sub": "u1"})   # same user, different session

    assert oidc.post("/auth/logout", headers={"X-CSRF-Token": first}, follow_redirects=False).status_code == 403


def test_oidc_mode_ignores_the_basic_authorization_header(oidc):
    assert oidc.get("/memes", auth=("bob", "pw")).status_code == 401


# ---------------------------------------------------------------- Basic Auth credential paths

def test_basic_header_with_wrong_credentials_is_refused(basic):
    response = basic.get("/memes", auth=("bob", "nope"))

    assert response.status_code == 401
    assert response.json()["detail"] == "Authentication required"


def test_basic_header_for_an_unknown_user_is_refused(basic):
    assert basic.get("/memes", auth=("ghost", "pw")).status_code == 401


def test_invalid_login_cookie_falls_through_to_the_basic_header(basic):
    basic.cookies.set("auth_token", "garbage", domain="testserver.local")

    assert basic.get("/memes").status_code == 401
    assert basic.get("/memes", auth=("bob", "pw")).status_code == 200


def test_login_cookie_of_a_disabled_user_falls_through_to_the_bearer_path(basic):
    token = auth.OIDCAuthContext().jwt_manager.create_token("bob")
    basic.cookies.set("auth_token", token, domain="testserver.local")
    assert basic.get("/memes").status_code == 200
    with Session(basic.app.state.engine) as session:
        user = session.exec(select(BasicAuthUser)).one()
        user.enabled = False
        session.add(user)
        session.commit()

    assert basic.get("/memes").status_code == 401
    assert basic.get("/memes", headers={"Authorization": f"Bearer {token}"}).status_code == 401   # not an API token either


def test_malformed_authorization_headers_do_not_authenticate(basic):
    for header in ("Bearer", "Bearer ", "Token abc", "bearer abc"):
        assert basic.get("/memes", headers={"Authorization": header}).status_code == 401


def test_bearer_without_a_stored_token_gets_the_specific_error(basic):
    token = auth.OIDCAuthContext().jwt_manager.create_token("bob", "never-stored")

    response = basic.get("/memes", headers={"Authorization": f"Bearer {token}"})

    assert response.status_code == 401 and "revoked" in response.json()["detail"]


def test_user_lookup_treats_a_refused_bearer_token_as_anonymous(basic):
    token = auth.OIDCAuthContext().jwt_manager.create_token("bob", "never-stored")
    with Session(basic.app.state.engine) as session:
        session.add(UserToken(user_id="bob", name="t", token_hash="h", token_jti="other", revoked=True))
        session.commit()

    # /auth/user goes through get_user_from_request, which must not leak the 401 raised for the token
    response = basic.get("/auth/user", headers={"Authorization": f"Bearer {token}"})

    assert response.status_code == 401 and response.json()["detail"] == "Not authenticated"


# ---------------------------------------------------------------- optional_auth / cookie user

@pytest.mark.parametrize("cookie", ["garbage", "valid-but-user-deleted"])
def test_user_lookup_rejects_a_bad_login_cookie_in_basic_mode(basic, cookie):
    if cookie != "garbage":
        cookie = auth.OIDCAuthContext().jwt_manager.create_token("ghost")   # correctly signed, no such user
    basic.cookies.set("auth_token", cookie, domain="testserver.local")

    assert basic.get("/auth/user").status_code == 401
    assert basic.get("/api/csrf-token").status_code == 401


def test_public_mode_needs_no_credentials(app_client):
    client = app_client()

    assert client.get("/memes").status_code == 200


def test_api_token_authenticates_in_oidc_mode(oidc):
    token = auth.OIDCAuthContext().jwt_manager.create_token("u1", "jti-1")
    with Session(oidc.app.state.engine) as session:
        session.add(UserToken(user_id="u1", name="t", token_hash=CHEAP.hash(token), token_jti="jti-1"))
        session.commit()

    assert oidc.get("/memes", headers={"Authorization": f"Bearer {token}"}).status_code == 200
    assert oidc.get("/auth/user", headers={"Authorization": f"Bearer {token}"}).json()["user_id"] == "u1"


def test_optional_auth_turns_an_http_error_into_anonymous(monkeypatch):
    def refuse(request):
        raise HTTPException(status_code=401)

    monkeypatch.setattr(deps, "get_user_from_request", refuse)

    assert deps.optional_auth(object()) is None


def test_login_cookie_is_ignored_outside_basic_mode(oidc):
    token = auth.OIDCAuthContext().jwt_manager.create_token("bob")
    oidc.cookies.set("auth_token", token, domain="testserver.local")

    assert oidc.get("/memes").status_code == 401
    assert oidc.get("/auth/user").status_code == 401


def test_session_cookie_user_is_visible_to_the_page_guard_and_the_token_page(oidc):
    session_cookie(oidc, {"sub": "u1"})

    assert oidc.get("/tokens", follow_redirects=False).status_code == 200
