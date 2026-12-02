"""Stored API token and share token verification: error paths and the branches around expiry and legacy rows."""
import contextlib
import datetime
from types import SimpleNamespace

import pytest
from argon2 import PasswordHasher
from jose import jwt
from sqlalchemy.exc import OperationalError
from sqlmodel import Session, select

from llm_memedescriber import auth
from llm_memedescriber.auth import tokens
from llm_memedescriber.models import FileShareToken, UserToken
from tests._helpers import make_meme

CHEAP = PasswordHasher(time_cost=1, memory_cost=8, parallelism=1)
NOW = datetime.datetime.now(datetime.timezone.utc)
DB_DOWN = OperationalError("SELECT", {}, Exception("connection lost"))


@pytest.fixture
def engine(app_client):
    client = app_client(PUBLIC_MODE="false", BASIC_AUTH="true", JWT_SECRET="j" * 40, CSRF_SECRET="c" * 40)
    return client.app.state.engine


@pytest.fixture
def jwt_manager(engine):
    return auth.OIDCAuthContext().jwt_manager


def store_token(engine, token, user="bob", jti="j1", **fields):
    with Session(engine) as session:
        session.add(UserToken(user_id=user, name="t", token_hash=CHEAP.hash(token), token_jti=jti, **fields))
        session.commit()


def broken_session_scope(engine):
    raise DB_DOWN


def test_database_error_while_verifying_a_share_token_means_not_valid(engine, monkeypatch):
    monkeypatch.setattr(tokens, "session_scope", broken_session_scope)

    assert auth.verify_share_token_db("anything", "m" * 64, engine) is False


def test_legacy_share_token_with_a_different_secret_does_not_match(engine):
    mid = make_meme("a.png").id
    with Session(engine) as session:
        session.add(make_meme("a.png"))
        session.commit()
        session.add(FileShareToken(meme_id=mid, token_hash=CHEAP.hash("real-token"), created_by="bob",
                                   expires_at=NOW + datetime.timedelta(hours=1)))   # legacy row: no digest
        session.commit()

    assert auth.verify_share_token_db("another-token", mid, engine) is False
    with Session(engine) as session:
        row = session.exec(select(FileShareToken)).one()
        assert row.token_digest is None and row.used_count == 0   # a failed guess leaves no trace on the row


def test_token_without_a_jti_claim_falls_back_to_the_legacy_match(engine, jwt_manager):
    token = jwt.encode({"sub": "bob", "exp": NOW + datetime.timedelta(days=1)}, jwt_manager.secret, algorithm="HS256")
    store_token(engine, token, jti=None)

    assert auth.verify_api_token_not_revoked(token, engine)["sub"] == "bob"
    with Session(engine) as session:
        assert session.exec(select(UserToken)).one().token_jti is None   # nothing to backfill without a jti


def test_legacy_row_with_another_token_does_not_match(engine, jwt_manager):
    store_token(engine, "some-other-token", jti=None)
    presented = jwt_manager.create_token("bob", "fresh-jti")

    assert auth.verify_api_token_not_revoked(presented, engine) is None


def test_revoked_legacy_row_does_not_match(engine, jwt_manager):
    token = jwt_manager.create_token("bob", "j1")
    store_token(engine, token, jti=None, revoked=True)

    assert auth.verify_api_token_not_revoked(token, engine) is None


@pytest.mark.parametrize("token", ["", "not-a-jwt", "a.b.c"])
def test_unparseable_token_is_rejected_before_touching_the_database(jwt_manager, token):
    assert auth.verify_api_token_not_revoked(token, engine=None) is None


def test_token_signed_with_another_secret_is_rejected(engine):
    forged = jwt.encode({"sub": "bob", "jti": "j1", "exp": NOW + datetime.timedelta(days=1)}, "x" * 40, algorithm="HS256")
    store_token(engine, forged)

    assert auth.verify_api_token_not_revoked(forged, engine) is None


def test_no_jwt_manager_means_no_token_is_accepted(engine, monkeypatch):
    monkeypatch.setattr(tokens, "OIDCAuthContext", lambda: SimpleNamespace(jwt_manager=None))

    assert auth.verify_api_token_not_revoked("whatever", engine) is None


def test_token_with_a_future_expiry_is_accepted(engine, jwt_manager):
    token = jwt_manager.create_token("bob", "j1")
    store_token(engine, token, expires_at=NOW + datetime.timedelta(hours=1))

    assert auth.verify_api_token_not_revoked(token, engine) == {"sub": "bob", "token_id": "1"}


def test_database_error_while_verifying_a_token_means_rejected(engine, jwt_manager, monkeypatch):
    token = jwt_manager.create_token("bob", "j1")
    monkeypatch.setattr(tokens, "session_scope", broken_session_scope)

    assert auth.verify_api_token_not_revoked(token, engine) is None


@pytest.fixture
def stored_row(engine, jwt_manager, monkeypatch):
    """Lets a test hand the verifier a row exactly as a driver without timezone support would return it."""
    token = jwt_manager.create_token("bob", "j1")
    session = SimpleNamespace(add=lambda row: None, commit=lambda: None)

    @contextlib.contextmanager
    def fake_scope(_engine):
        yield session

    def serve(expires_at):
        row = SimpleNamespace(id=7, user_id="bob", name="t", expires_at=expires_at, last_used_at=None)
        monkeypatch.setattr(tokens, "session_scope", fake_scope)
        monkeypatch.setattr(tokens, "_find_user_token", lambda *args: row)
        return token

    return serve


def test_naive_expiry_timestamps_are_read_as_utc(stored_row, engine):
    naive_past = (NOW - datetime.timedelta(minutes=5)).replace(tzinfo=None)
    naive_future = (NOW + datetime.timedelta(minutes=5)).replace(tzinfo=None)

    assert auth.verify_api_token_not_revoked(stored_row(naive_past), engine) is None
    assert auth.verify_api_token_not_revoked(stored_row(naive_future), engine) == {"sub": "bob", "token_id": "7"}
