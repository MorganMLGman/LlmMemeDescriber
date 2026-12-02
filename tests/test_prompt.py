"""The prompt saved through the API (kept in the database) must reach Gemini."""
from types import SimpleNamespace

import pytest
from sqlalchemy.exc import OperationalError
from sqlmodel import Session

from llm_memedescriber import prompt
from llm_memedescriber.main import App
from llm_memedescriber.models import AppSetting
from tests._helpers import make_meme

DEFAULT = prompt.DEFAULT_PROMPT_PATH.read_text(encoding="utf-8")


def test_without_a_saved_prompt_the_default_shipped_with_the_image_is_used(db_engine):
    assert prompt.load_prompt(db_engine) == (DEFAULT, "default")


def test_a_saved_prompt_wins(db_engine):
    prompt.save_custom_prompt(db_engine, "my prompt")

    assert prompt.load_prompt(db_engine) == ("my prompt", "custom")


def test_saving_again_replaces_the_prompt(db_engine):
    prompt.save_custom_prompt(db_engine, "first")
    prompt.save_custom_prompt(db_engine, "second")

    assert prompt.load_prompt(db_engine) == ("second", "custom")
    with Session(db_engine) as session:
        assert session.get(AppSetting, prompt.PROMPT_KEY).value == "second"


def test_a_blank_saved_prompt_falls_back_to_the_default(db_engine):
    prompt.save_custom_prompt(db_engine, "  \n ")

    assert prompt.load_prompt(db_engine)[1] == "default"


def test_an_unreadable_database_falls_back_to_the_default(monkeypatch, db_engine):
    def broken(engine):
        raise OperationalError("SELECT", {}, Exception("connection lost"))
    monkeypatch.setattr(prompt, "session_scope", broken)

    assert prompt.load_prompt(db_engine) == (DEFAULT, "default")


class _Models:
    def __init__(self):
        self.contents = None

    def generate_content(self, model, contents, config):
        self.contents = contents
        return SimpleNamespace(content='{"kategoria": "k", "opis": "o", "keywordy": "a", "tekst": "t"}')


@pytest.fixture
def describe(make_engine, store):
    """`describe(text)` -> the prompt the worker sent to Gemini after `text` was saved as the custom prompt (None: not saved)."""
    engine = make_engine()
    meme = make_meme("a.png")
    meme_id = meme.id  # read now: committing expires the instance
    store.put(meme.storage_key, b"\x89PNG")
    with Session(engine) as session:
        session.add(meme)
        session.commit()
    models = _Models()
    app = App(settings=SimpleNamespace(google_genai_model="m"), store=store,
              genai_client=SimpleNamespace(models=models), engine=engine)
    app._update_meme_attempt = lambda *a, **k: None

    def run(text):
        if text is not None:
            prompt.save_custom_prompt(engine, text)
        assert app.generate_description(meme_id)["opis"] == "o"
        return models.contents[1]
    return run


def test_worker_sends_custom_prompt_and_picks_up_edits(describe):
    assert describe(None) == DEFAULT.strip()
    assert describe("first") == "first"
    assert describe("second") == "second"
