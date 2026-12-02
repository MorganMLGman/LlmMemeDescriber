"""API token management endpoints: create, list, revoke, delete; ownership, auth and error paths."""
import datetime

import pytest
from argon2 import PasswordHasher
from sqlalchemy.exc import OperationalError
from fastapi.testclient import TestClient
from sqlmodel import Session, select

from llm_memedescriber import auth
from llm_memedescriber.models import AuditLog, BasicAuthUser, UserToken
from llm_memedescriber.routes import tokens as tokens_routes

CHEAP = PasswordHasher(time_cost=1, memory_cost=8, parallelism=1)
NOW = datetime.datetime.now(datetime.timezone.utc)
DB_DOWN = OperationalError("SELECT", {}, Exception("connection lost"))


@pytest.fixture(autouse=True)
def cheap_hashing(monkeypatch):
    """The real token hasher costs 256 MB and ~1 s per call; only the stored hash differs."""
    monkeypatch.setattr(tokens_routes, "hash_token", CHEAP.hash)


@pytest.fixture
def api(app_client):
    client = app_client(PUBLIC_MODE="false", BASIC_AUTH="true", JWT_SECRET="j" * 40, CSRF_SECRET="c" * 40)
    with Session(client.app.state.engine) as session:
        for name in ("bob", "eve"):
            session.add(BasicAuthUser(username=name, password_hash=CHEAP.hash("pw")))
        session.commit()
    return client


class LoggedIn:
    """A browser session of one user: its own cookie jar, and the CSRF token attached to every request."""

    def __init__(self, app, name):
        self.client = TestClient(app, base_url="https://testserver")
        assert self.client.post("/auth/basic-login", json={"username": name, "password": "pw"}).status_code == 200
        self.csrf = {"X-CSRF-Token": self.client.get("/api/csrf-token").json()["csrf_token"]}

    def request(self, method, path, **kwargs):
        return self.client.request(method, path, headers=self.csrf, **kwargs)

    def get(self, path, **kwargs):
        return self.request("GET", path, **kwargs)

    def post(self, path, **kwargs):
        return self.request("POST", path, **kwargs)

    def delete(self, path, **kwargs):
        return self.request("DELETE", path, **kwargs)


@pytest.fixture
def bob(api):
    return LoggedIn(api.app, "bob")


@pytest.fixture
def eve(api):
    return LoggedIn(api.app, "eve")


def create(user, **body):
    return user.post("/api/tokens", json={"name": "ci", **body})


def rows(api):
    with Session(api.app.state.engine) as session:
        return session.exec(select(UserToken).order_by(UserToken.id)).all()


def actions(api):
    with Session(api.app.state.engine) as session:
        return [r.action for r in session.exec(select(AuditLog).order_by(AuditLog.id)).all()
                if r.action.endswith("_API_TOKEN")]   # other routes (the /memes calls below) audit too


def add_token(api, user_id, **fields):
    with Session(api.app.state.engine) as session:
        row = UserToken(user_id=user_id, name=fields.pop("name", "t"), token_hash="h", **fields)
        session.add(row)
        session.commit()
        return row.id


def fail_db(monkeypatch):
    def boom(engine):
        raise DB_DOWN

    monkeypatch.setattr(tokens_routes, "session_scope", boom)


# ---------------------------------------------------------------- authentication

@pytest.mark.parametrize("method, path", [
    ("POST", "/api/tokens"), ("GET", "/api/tokens"), ("POST", "/api/tokens/1/revoke"), ("DELETE", "/api/tokens/1")])
def test_every_endpoint_requires_authentication(api, method, path):
    response = api.request(method, path, json={"name": "x"} if path == "/api/tokens" and method == "POST" else None)

    assert response.status_code == 401
    assert rows(api) == []


def test_basic_authorization_header_alone_does_not_open_the_token_endpoints(api):
    assert api.get("/api/tokens", auth=("bob", "pw")).status_code == 401   # tokens are issued to a logged-in session


def test_public_mode_has_no_tokens(app_client):
    client = app_client()

    assert client.get("/api/tokens").status_code == 401
    assert client.post("/api/tokens", json={"name": "x"}).status_code == 401


def test_cookie_authenticated_creation_needs_the_csrf_token(api, bob):
    assert bob.client.post("/api/tokens", json={"name": "x"}).status_code == 403
    assert rows(api) == []
    assert bob.post("/api/tokens", json={"name": "x"}).status_code == 200


def test_cookie_authenticated_revoke_and_delete_need_the_csrf_token(api, bob):
    token_id = add_token(api, "bob")

    assert bob.client.post(f"/api/tokens/{token_id}/revoke").status_code == 403
    assert bob.client.delete(f"/api/tokens/{token_id}").status_code == 403
    assert [r.revoked for r in rows(api)] == [False]


def test_a_csrf_token_of_another_session_is_refused(api, bob, eve):
    response = bob.client.post("/api/tokens", json={"name": "x"}, headers=eve.csrf)

    assert response.status_code == 403 and rows(api) == []


@pytest.mark.parametrize("method, path", [
    ("GET", "/api/tokens"),
    ("POST", "/api/tokens/{id}/revoke"),
    ("DELETE", "/api/tokens/{id}"),
], ids=["list", "revoke", "delete"])
def test_an_api_token_cannot_manage_tokens(api, bob, method, path):
    created = create(bob).json()
    headers = {"Authorization": f"Bearer {created['token']}"}

    response = api.request(method, path.format(id=created["id"]), headers=headers)

    assert response.status_code == 401
    assert [(r.id, r.revoked) for r in rows(api)] == [(created["id"], False)]  # untouched


# ---------------------------------------------------------------- create

def test_an_api_token_cannot_create_another_token(api, bob):
    token = create(bob).json()["token"]

    response = api.post("/api/tokens", json={"name": "child"}, headers={"Authorization": f"Bearer {token}"})

    assert response.status_code == 401
    assert [row.name for row in rows(api)] == ["ci"]  # no second token was minted



def test_created_token_authenticates_and_is_stored_hashed_with_its_jti(api, bob):
    created = create(bob).json()

    stored = rows(api)[0]
    assert created["name"] == "ci" and created["id"] == stored.id
    assert stored.token_hash != created["token"] and stored.token_hash.startswith("$argon2")
    assert auth.OIDCAuthContext().jwt_manager.verify_token(created["token"])["jti"] == stored.token_jti
    assert api.get("/memes", headers={"Authorization": f"Bearer {created['token']}"}).status_code == 200
    assert actions(api) == ["CREATE_API_TOKEN"]


def test_two_tokens_are_independent(api, bob):
    first, second = create(bob).json(), create(bob).json()

    assert first["token"] != second["token"]
    assert len({r.token_jti for r in rows(api)}) == 2


@pytest.mark.parametrize("value", ["2030-01-01T00:00:00Z", "2030-01-01T00:00:00+00:00", "2030-01-01T02:00:00+02:00"])
def test_expiry_is_parsed_as_an_instant(api, bob, value):
    assert create(bob, expires_at=value).status_code == 200

    assert rows(api)[0].expires_at == datetime.datetime(2030, 1, 1, tzinfo=datetime.timezone.utc)


@pytest.mark.parametrize("value", ["tomorrow", "2030-13-45", "12/31/2030", " "])
def test_unparseable_expiry_is_rejected_and_nothing_is_stored(api, bob, value):
    response = create(bob, expires_at=value)

    assert response.status_code == 400 and "Invalid expiration" in response.json()["detail"]
    assert rows(api) == []


def test_empty_expiry_means_no_expiry(api, bob):
    create(bob, expires_at="")

    assert rows(api)[0].expires_at is None


def test_creation_requires_a_name(bob):
    assert bob.post("/api/tokens", json={}).status_code == 422


def test_creation_database_failure_is_a_server_error_without_a_token_in_the_body(api, bob, monkeypatch):
    fail_db(monkeypatch)

    response = create(bob)

    assert response.status_code == 500 and "token" not in response.json()
    assert actions(api) == []


def test_creation_without_a_jwt_manager_is_unavailable(bob, monkeypatch):
    monkeypatch.setattr(tokens_routes, "get_auth_context", lambda: type("Ctx", (), {"jwt_manager": None})())

    assert create(bob).status_code == 503


def test_token_creation_is_limited_to_ten_per_hour(api, bob):
    codes = [create(bob).status_code for _ in range(11)]

    assert codes[:10] == [200] * 10 and codes[10] == 429
    assert len(rows(api)) == 10


# ---------------------------------------------------------------- list

def test_list_is_empty_for_a_new_user(bob):
    assert bob.get("/api/tokens").json() == []


def test_list_shows_only_own_tokens_and_never_the_secret(api, bob):
    mine = add_token(api, "bob", name="mine")
    add_token(api, "eve", name="theirs")

    listed = bob.get("/api/tokens").json()

    assert [t["id"] for t in listed] == [mine]
    assert not {"token", "token_hash", "token_jti"} & set(listed[0])


def test_list_flags_revoked_and_expired_tokens(api, bob):
    add_token(api, "bob", name="live", expires_at=NOW + datetime.timedelta(days=1))
    add_token(api, "bob", name="forever")
    add_token(api, "bob", name="old", expires_at=NOW - datetime.timedelta(seconds=1))
    add_token(api, "bob", name="dead", revoked=True)

    by_name = {t["name"]: t for t in bob.get("/api/tokens").json()}

    assert {n: (t["expired"], t["revoked"]) for n, t in by_name.items()} == {
        "live": (False, False), "forever": (False, False), "old": (True, False), "dead": (False, True)}


def test_list_database_failure_is_a_server_error(bob, monkeypatch):
    fail_db(monkeypatch)

    assert bob.get("/api/tokens").status_code == 500


# ---------------------------------------------------------------- revoke

def test_revoked_token_stops_working_immediately(api, bob):
    created = create(bob).json()
    headers = {"Authorization": f"Bearer {created['token']}"}
    assert api.get("/memes", headers=headers).status_code == 200

    response = bob.post(f"/api/tokens/{created['id']}/revoke")

    assert response.json() == {"status": "revoked", "token_id": created["id"]}
    assert api.get("/memes", headers=headers).status_code == 401
    assert actions(api) == ["CREATE_API_TOKEN", "REVOKE_API_TOKEN"]


def test_revoking_twice_is_harmless(api, bob):
    token_id = add_token(api, "bob")

    assert bob.post(f"/api/tokens/{token_id}/revoke").status_code == 200
    assert bob.post(f"/api/tokens/{token_id}/revoke").status_code == 200
    assert rows(api)[0].revoked is True


def test_a_user_cannot_revoke_someone_elses_token(api, eve):
    token_id = add_token(api, "bob")

    response = eve.post(f"/api/tokens/{token_id}/revoke")

    assert response.status_code == 404
    assert rows(api)[0].revoked is False
    assert actions(api) == []


@pytest.mark.parametrize("token_id", [0, 999999, -1])
def test_revoking_an_unknown_token_is_404(bob, token_id):
    assert bob.post(f"/api/tokens/{token_id}/revoke").status_code == 404


def test_revoking_a_non_numeric_id_is_a_validation_error(bob):
    assert bob.post("/api/tokens/abc/revoke").status_code == 422


def test_revoke_database_failure_is_a_server_error(api, bob, monkeypatch):
    token_id = add_token(api, "bob")
    fail_db(monkeypatch)

    assert bob.post(f"/api/tokens/{token_id}/revoke").status_code == 500
    assert rows(api)[0].revoked is False


# ---------------------------------------------------------------- delete

def test_deleted_token_is_gone_and_stops_working(api, bob):
    created = create(bob).json()

    response = bob.delete(f"/api/tokens/{created['id']}")

    assert response.json() == {"status": "deleted", "token_id": created["id"]}
    assert rows(api) == []
    assert api.get("/memes", headers={"Authorization": f"Bearer {created['token']}"}).status_code == 401
    assert actions(api) == ["CREATE_API_TOKEN", "DELETE_API_TOKEN"]


def test_a_user_cannot_delete_someone_elses_token(api, eve):
    token_id = add_token(api, "bob")

    assert eve.delete(f"/api/tokens/{token_id}").status_code == 404
    assert len(rows(api)) == 1


def test_deleting_twice_is_404_the_second_time(api, bob):
    token_id = add_token(api, "bob")

    assert bob.delete(f"/api/tokens/{token_id}").status_code == 200
    assert bob.delete(f"/api/tokens/{token_id}").status_code == 404


def test_delete_database_failure_is_a_server_error(api, bob, monkeypatch):
    token_id = add_token(api, "bob")
    fail_db(monkeypatch)

    assert bob.delete(f"/api/tokens/{token_id}").status_code == 500
    assert len(rows(api)) == 1
