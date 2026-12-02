"""Prompt endpoints: what is saved is what the worker loads."""
from llm_memedescriber import prompt


def test_saved_prompt_is_returned_and_loaded(app_client):
    client = app_client()

    assert client.get("/api/prompt").json()["source"] == "default"
    assert client.post("/api/prompt", json={"prompt": "custom text"}).json() == {"status": "saved", "source": "custom"}

    assert client.get("/api/prompt").json() == {"prompt": "custom text", "source": "custom"}
    assert prompt.load_prompt(client.app.state.engine) == ("custom text", "custom")


def test_blank_or_non_string_prompt_is_rejected(app_client):
    client = app_client()

    for body in ({"prompt": ""}, {"prompt": "   "}, {"prompt": 5}, {}):
        assert client.post("/api/prompt", json=body).status_code == 400
    assert client.get("/api/prompt").json()["source"] == "default"
