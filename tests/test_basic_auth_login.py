"""HTTP-level Basic Auth login flow (the route that was broken by an engine-lookup regression)."""
import pytest
from sqlmodel import Session

from llm_memedescriber.auth import get_password_hasher
from llm_memedescriber.models import BasicAuthUser


@pytest.fixture
def client(app_client):
    client = app_client(PUBLIC_MODE="false", BASIC_AUTH="true", JWT_SECRET="j" * 40, CSRF_SECRET="c" * 40)
    with Session(client.app.state.engine) as session:
        session.add(BasicAuthUser(username="bob", password_hash=get_password_hasher().hash("pw")))
        session.commit()
    return client


def test_login_sets_cookie_that_authenticates_api(client):
    assert client.get("/memes").status_code == 401

    response = client.post("/auth/basic-login", json={"username": "bob", "password": "pw"})

    assert response.status_code == 200
    assert "auth_token" in client.cookies
    assert client.get("/memes").status_code == 200


def test_login_with_wrong_password_is_rejected(client):
    response = client.post("/auth/basic-login", json={"username": "bob", "password": "nope"})

    assert response.status_code == 401
    assert "auth_token" not in client.cookies
