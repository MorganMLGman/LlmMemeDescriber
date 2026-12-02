"""HTML pages: who is sent to the login form and what each mode renders."""
import pytest
from argon2 import PasswordHasher
from sqlmodel import Session

from llm_memedescriber.models import BasicAuthUser

SECRETS = dict(JWT_SECRET="j" * 40, CSRF_SECRET="c" * 40)
CHEAP = PasswordHasher(time_cost=1, memory_cost=8, parallelism=1)
OIDC_ENV = dict(OIDC_ENABLED="true", OIDC_PROVIDER_URL="https://idp.test", OIDC_CLIENT_ID="c", OIDC_CLIENT_SECRET="s",
                OIDC_REDIRECT_URI="https://app.test/cb")
GUARDED = ["/", "/duplicates", "/tokens"]


@pytest.fixture
def basic(app_client):
    client = app_client(PUBLIC_MODE="false", BASIC_AUTH="true", **SECRETS)
    with Session(client.app.state.engine) as session:
        session.add(BasicAuthUser(username="bob", password_hash=CHEAP.hash("pw")))
        session.commit()
    return client


def get(client, path):
    return client.get(path, follow_redirects=False)


@pytest.mark.parametrize("path", GUARDED)
def test_anonymous_visitors_are_redirected_to_the_login_form(basic, path):
    response = get(basic, path)

    assert (response.status_code, response.headers["location"]) == (302, "/login")


@pytest.mark.parametrize("path", GUARDED)
def test_logged_in_users_get_the_page(basic, path):
    basic.post("/auth/basic-login", json={"username": "bob", "password": "pw"})

    response = get(basic, path)

    assert response.status_code == 200 and "text/html" in response.headers["content-type"]


@pytest.mark.parametrize("path", GUARDED)
def test_a_stale_cookie_does_not_open_the_pages(basic, path):
    basic.cookies.set("auth_token", "garbage")

    assert get(basic, path).headers["location"] == "/login"


@pytest.mark.parametrize("path, expected", [("/", 200), ("/duplicates", 200), ("/tokens", 302)])
def test_public_mode_opens_the_gallery_but_not_the_token_page(app_client, path, expected):
    response = get(app_client(), path)   # public mode has no tokens, so /tokens still wants a login

    assert response.status_code == expected
    if expected == 302:
        assert response.headers["location"] == "/login"


def test_pending_page_is_served_without_a_login(basic):
    assert get(basic, "/pending").status_code == 200


def test_login_page_shows_the_password_form_in_basic_mode(basic):
    html = get(basic, "/login").text

    assert 'id="basicAuthForm"' in html and "Sign in with OIDC" not in html
    assert "const isBasicAuth = true" in html


def test_login_page_shows_the_provider_button_in_oidc_mode(app_client):
    html = get(app_client(PUBLIC_MODE="false", **OIDC_ENV, **SECRETS), "/login").text

    assert "Sign in with OIDC" in html and 'id="basicAuthForm"' not in html
    assert "const isBasicAuth = false" in html
