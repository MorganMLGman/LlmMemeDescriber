"""Bearer tokens are found by jti, never by hashing every stored token."""
import datetime

import pytest
from argon2 import PasswordHasher
from sqlmodel import Session, select

from llm_memedescriber import auth
from llm_memedescriber.models import BasicAuthUser, UserToken

CHEAP = PasswordHasher(time_cost=1, memory_cost=8, parallelism=1)  # the real hasher needs 256 MB per call


@pytest.fixture
def argon_calls(monkeypatch):
    """Counts Argon2 verify() calls made by the token lookup."""
    calls = []

    class Counting(PasswordHasher):
        def verify(self, hash, password):
            calls.append(hash)
            return super().verify(hash, password)

    monkeypatch.setattr(auth.tokens, "PasswordHasher", Counting)
    return calls


MODES = {
    "oidc": dict(OIDC_ENABLED="true", OIDC_PROVIDER_URL="https://idp.test", OIDC_CLIENT_ID="c", OIDC_CLIENT_SECRET="s",
                 OIDC_REDIRECT_URI="https://app.test/cb"),
    "basic": dict(BASIC_AUTH="true"),
}


@pytest.fixture(params=sorted(MODES))
def api(request, app_client):
    client = app_client(PUBLIC_MODE="false", JWT_SECRET="j" * 40, CSRF_SECRET="c" * 40, **MODES[request.param])
    engine = client.app.state.engine
    jwt = auth.OIDCAuthContext().jwt_manager
    if request.param == "basic":
        with Session(engine) as session:
            session.add(BasicAuthUser(username="bob", password_hash="x"))
            session.commit()

    class Api:
        mode = request.param

        def issue(self, user="bob", jti="jti-1", *, store_jti=True, revoked=False, expires_at=None, fillers=0):
            token = jwt.create_token(user, jti)
            with Session(engine) as session:
                for i in range(fillers):  # other people's tokens that must never be hashed against
                    session.add(UserToken(user_id=f"other{i}", name="x", token_hash=CHEAP.hash(f"zzz{i}"), token_jti=f"f{i}"))
                    session.add(UserToken(user_id=user, name="filler", token_hash=CHEAP.hash(f"yyy{i}"), token_jti=f"g{i}"))
                session.add(UserToken(user_id=user, name="t", token_hash=CHEAP.hash(token), token_jti=jti if store_jti else None,
                                      revoked=revoked, expires_at=expires_at))
                session.commit()
            return token

        def get(self, token):
            return client.get("/memes", headers={"Authorization": f"Bearer {token}"})

        def row(self, name="t"):
            with Session(engine) as session:
                return session.exec(select(UserToken).where(UserToken.name == name)).one()

    helper = Api()
    helper.engine = engine
    helper.client = client
    return helper


def test_valid_token_is_found_by_jti_without_any_hashing(api, argon_calls):
    token = api.issue(fillers=25)

    assert api.get(token).status_code == 200
    assert api.get(token).status_code == 200
    assert argon_calls == []


def test_use_stamps_last_used_at(api):
    token = api.issue()
    assert api.row().last_used_at is None

    api.get(token)

    assert api.row().last_used_at is not None


def test_revoked_token_is_rejected_without_hashing(api, argon_calls):
    token = api.issue(revoked=True, fillers=5)

    assert api.get(token).status_code == 401
    assert argon_calls == []


def test_expired_token_is_rejected(api):
    token = api.issue(expires_at=datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(minutes=1))

    assert api.get(token).status_code == 401


def test_validly_signed_but_unknown_token_is_rejected_without_hashing(api, argon_calls):
    token = auth.OIDCAuthContext().jwt_manager.create_token("bob", "never-stored")

    assert api.get(token).status_code == 401
    assert argon_calls == []


def test_legacy_token_is_matched_once_and_gets_its_jti_backfilled(api, argon_calls):
    token = api.issue(store_jti=False, fillers=3)
    assert api.row().token_jti is None

    assert api.get(token).status_code == 200
    assert len(argon_calls) == 1   # only this user's legacy rows are candidates, not the fillers
    assert api.row().token_jti == "jti-1"

    argon_calls.clear()
    assert api.get(token).status_code == 200
    assert argon_calls == []


def test_a_token_never_matches_another_users_row(api):
    token = api.issue(user="bob", jti="shared")
    forged = auth.OIDCAuthContext().jwt_manager.create_token("mallory", "shared")

    assert api.get(token).status_code == 200
    assert api.get(forged).status_code == 401


def test_garbage_bearer_is_rejected(api):
    response = api.get("not-a-jwt")

    assert response.status_code == 401
    assert response.json()["detail"] in ("Authentication required", "Not authenticated")


def test_revoked_token_gets_the_specific_message(api):
    token = api.issue(revoked=True)

    assert "revoked" in api.get(token).json()["detail"]


def test_basic_mode_tokens_stop_working_when_the_user_is_deleted_or_disabled(api):
    if api.mode != "basic":
        pytest.skip("Basic Auth users only exist in basic mode")
    token = api.issue(user="bob")
    assert api.get(token).status_code == 200

    with Session(api.engine) as session:
        user = session.exec(select(BasicAuthUser)).one()
        user.enabled = False
        session.add(user)
        session.commit()
    assert api.get(token).status_code == 401

    with Session(api.engine) as session:
        user = session.exec(select(BasicAuthUser)).one()
        user.enabled = True
        session.add(user)
        session.commit()
        assert api.get(token).status_code == 200
        session.delete(user)
        session.commit()
    assert api.get(token).status_code == 401


def test_basic_mode_token_of_an_unknown_user_is_rejected(api):
    if api.mode != "basic":
        pytest.skip("Basic Auth users only exist in basic mode")

    token = api.issue(user="stranger")

    assert api.get(token).status_code == 401
    assert api.row().last_used_at is None   # a refused token is not "used"


def test_basic_mode_cookie_of_a_deleted_user_stops_working(api):
    if api.mode != "basic":
        pytest.skip("Basic Auth users only exist in basic mode")
    cookie = auth.OIDCAuthContext().jwt_manager.create_token("bob")
    api.client.cookies.set("auth_token", cookie)
    assert api.client.get("/memes").status_code == 200

    with Session(api.engine) as session:
        session.delete(session.exec(select(BasicAuthUser)).one())
        session.commit()

    assert api.client.get("/memes").status_code == 401
    assert api.client.get("/api/csrf-token").status_code == 401


def test_oidc_mode_does_not_treat_an_api_token_in_the_login_cookie_as_a_session(api):
    if api.mode != "oidc":
        pytest.skip("the auth_token login cookie exists only in basic mode")
    token = api.issue(revoked=True)
    api.client.cookies.set("auth_token", token)

    assert api.client.get("/auth/user").status_code == 401
    assert api.client.get("/api/tokens").status_code == 401
