"""install_middleware on a bare app: the HTTPS redirect follows debug_mode, CORS follows cors_origins."""
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from llm_memedescriber.config import Settings
from llm_memedescriber.middleware import SECURITY_HEADERS, install_middleware


def client_for(scheme="http", **settings):
    app = FastAPI()

    @app.get("/ping")
    def ping():
        return {"ok": True}
    install_middleware(app, Settings(public_mode=True, **settings))
    return TestClient(app, base_url=f"{scheme}://testserver", follow_redirects=False)


def test_plain_http_is_redirected_to_https_in_production():
    response = client_for(debug_mode=False).get("/ping")

    assert response.status_code == 307 and response.headers["location"] == "https://testserver/ping"


def test_plain_http_is_served_in_debug_mode():
    response = client_for(debug_mode=True).get("/ping")

    assert response.status_code == 200 and response.json() == {"ok": True}


def test_https_is_served_in_production():
    assert client_for("https", debug_mode=False).get("/ping").status_code == 200


@pytest.mark.parametrize("debug_mode", [True, False])
def test_the_security_headers_are_on_every_response(debug_mode):
    response = client_for("https", debug_mode=debug_mode).get("/ping")

    for name, value in SECURITY_HEADERS.items():
        assert response.headers[name] == value


def test_the_redirect_itself_carries_the_security_headers():
    """The header middleware is outermost, so even the 307 is covered."""
    response = client_for(debug_mode=False).get("/ping")

    assert response.headers["X-Frame-Options"] == "DENY"


def test_only_the_configured_origins_get_cors_headers_with_credentials():
    client = client_for("https", cors_origins=" https://a.test , https://b.test ,")
    asking = {"Access-Control-Request-Method": "POST"}

    allowed = client.options("/ping", headers={"Origin": "https://b.test", **asking})
    denied = client.options("/ping", headers={"Origin": "https://evil.test", **asking})

    assert allowed.headers["access-control-allow-origin"] == "https://b.test"
    assert allowed.headers["access-control-allow-credentials"] == "true"
    assert "access-control-allow-origin" not in denied.headers


def test_without_configured_origins_no_origin_is_allowed():
    response = client_for("https").options("/ping", headers={"Origin": "https://a.test", "Access-Control-Request-Method": "GET"})

    assert "access-control-allow-origin" not in response.headers
    assert "access-control-allow-credentials" not in response.headers


# ---- app assembly (llm_memedescriber/app.py has no test file of its own) ----

def test_the_app_starts_without_a_static_directory_and_just_serves_no_static_files(monkeypatch):
    import importlib
    import os
    from llm_memedescriber import config

    monkeypatch.setenv("PUBLIC_MODE", "true")  # importing the app reads the settings
    monkeypatch.setattr(config, "_settings_cache", None)  # the reload reads the settings; teardown restores the old cache
    from llm_memedescriber import app as app_module
    real_isdir = os.path.isdir
    try:
        with monkeypatch.context() as hide_static:
            hide_static.setattr(os.path, "isdir", lambda path: False if str(path).endswith("/static") else real_isdir(path))
            reloaded = importlib.reload(app_module)
        assert not any(getattr(route, "path", "") == "/static" for route in reloaded.app.routes)
        assert any(getattr(route, "path", "") == "/memes/{meme_id}" for route in reloaded.app.routes)
        assert TestClient(reloaded.app, base_url="https://testserver").get("/static/app.js").status_code == 404
    finally:
        importlib.reload(app_module)  # leave the module as every other test expects it, with /static mounted


def test_the_app_serves_static_files_when_the_directory_exists(app_client):
    assert app_client().get("/static/app.js").status_code == 200
