"""CSRF protection: cookie-authenticated state changes need the session-bound X-CSRF-Token."""
import pytest
from sqlmodel import Session

from llm_memedescriber.auth import get_password_hasher
from llm_memedescriber.models import BasicAuthUser, Meme

MUTATION = ("PATCH", "/memes/a.jpg", {"category": "x"})


@pytest.fixture
def client(app_client):
    client = app_client(PUBLIC_MODE="false", BASIC_AUTH="true", JWT_SECRET="j" * 40, CSRF_SECRET="c" * 40)
    with Session(client.app.state.engine) as session:
        session.add(BasicAuthUser(username="bob", password_hash=get_password_hasher().hash("pw")))
        session.add(Meme(filename="a.jpg", status="filled"))
        session.commit()
    assert client.post("/auth/basic-login", json={"username": "bob", "password": "pw"}).status_code == 200
    return client


def _mutate(client, **kwargs):
    method, path, body = MUTATION
    return client.request(method, path, json=body, **kwargs)


def test_cookie_authenticated_mutation_without_token_is_rejected(client):
    response = _mutate(client)

    assert response.status_code == 403
    assert "CSRF" in response.json()["detail"]


def test_wrong_token_is_rejected(client):
    assert _mutate(client, headers={"X-CSRF-Token": "0" * 64}).status_code == 403


def test_issued_token_is_accepted(client):
    token = client.get("/api/csrf-token").json()["csrf_token"]

    assert _mutate(client, headers={"X-CSRF-Token": token}).status_code == 200


def test_token_is_bound_to_the_session(client):
    with Session(client.app.state.engine) as session:
        session.add(BasicAuthUser(username="alice", password_hash=get_password_hasher().hash("pw")))
        session.commit()
    bobs_token = client.get("/api/csrf-token").json()["csrf_token"]
    client.cookies.clear()
    client.post("/auth/basic-login", json={"username": "alice", "password": "pw"})

    assert _mutate(client, headers={"X-CSRF-Token": bobs_token}).status_code == 403
    assert _mutate(client, headers={"X-CSRF-Token": client.get("/api/csrf-token").json()["csrf_token"]}).status_code == 200


def test_safe_methods_need_no_token(client):
    assert client.get("/memes").status_code == 200


def test_login_is_exempt_even_with_a_stale_cookie(client):
    client.cookies.set("auth_token", "stale")

    assert client.post("/auth/basic-login", json={"username": "bob", "password": "pw"}).status_code == 200


def test_api_clients_with_authorization_header_are_exempt(client):
    client.cookies.clear()
    method, path, body = MUTATION

    response = client.request(method, path, json=body, auth=("bob", "pw"))

    assert response.status_code == 200


def test_csrf_token_requires_authentication(client):
    client.cookies.clear()

    assert client.get("/api/csrf-token").status_code == 401


def test_public_mode_is_not_checked(app_client):
    client = app_client()  # public mode
    from llm_memedescriber.models import Meme as _Meme
    with Session(client.app.state.engine) as session:
        session.add(_Meme(filename="a.jpg", status="filled"))
        session.commit()
    client.cookies.set("auth_token", "anything")

    assert _mutate(client).status_code == 200


def test_valid_cookie_plus_authorization_header_is_still_checked(client):
    method, path, body = MUTATION

    response = client.request(method, path, json=body, headers={"Authorization": "Basic Zm9vOmJhcg=="})

    assert response.status_code == 403


def test_stale_cookie_does_not_block_logout_or_turn_401_into_403(client):
    client.cookies.clear()
    client.cookies.set("auth_token", "expired-or-garbage")

    assert _mutate(client).status_code == 401
    response = client.post("/auth/logout", follow_redirects=False)
    assert response.status_code == 302
