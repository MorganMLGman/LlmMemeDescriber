"""The custom prompt saved through the API must reach Gemini."""
from types import SimpleNamespace

import pytest

from llm_memedescriber import prompt
from llm_memedescriber.main import App


@pytest.fixture
def custom_path(tmp_path, monkeypatch):
    path = tmp_path / "prompt.txt"
    monkeypatch.setattr(prompt, "CUSTOM_PROMPT_PATH", str(path))
    return path


def test_default_prompt_when_no_custom_file(custom_path):
    text, source = prompt.load_prompt()
    assert source == "default"
    assert text == prompt.DEFAULT_PROMPT_PATH.read_text(encoding="utf-8")


def test_custom_prompt_wins(custom_path):
    custom_path.write_text("my prompt", encoding="utf-8")
    assert prompt.load_prompt() == ("my prompt", "custom")


@pytest.mark.parametrize("content", ["", "  \n\t"])
def test_blank_custom_prompt_falls_back_to_default(custom_path, content):
    custom_path.write_text(content, encoding="utf-8")
    assert prompt.load_prompt()[1] == "default"


def test_unreadable_custom_prompt_falls_back_to_default(custom_path):
    custom_path.mkdir()  # reading a directory raises OSError
    assert prompt.load_prompt()[1] == "default"


class _Models:
    def __init__(self):
        self.contents = None

    def generate_content(self, model, contents, config):
        self.contents = contents
        return SimpleNamespace(content='{"kategoria": "k", "opis": "o", "keywordy": "a", "tekst": "t"}')


def _describe(custom_path, text):
    models = _Models()
    storage = SimpleNamespace(download_file=lambda name: b"\x89PNG")
    app = App(settings=SimpleNamespace(google_genai_model="m"), storage=storage,
              genai_client=SimpleNamespace(models=models), engine=None)
    app._update_meme_attempt = lambda *a, **k: None
    if text is not None:
        custom_path.write_text(text, encoding="utf-8")
    assert app.generate_description("a.png")["opis"] == "o"
    return models.contents[1]


def test_worker_sends_custom_prompt_and_picks_up_edits(custom_path):
    assert _describe(custom_path, None) == prompt.DEFAULT_PROMPT_PATH.read_text(encoding="utf-8").strip()
    assert _describe(custom_path, "first") == "first"
    assert _describe(custom_path, "second") == "second"


def test_save_is_atomic_and_leaves_no_temp_files(custom_path):
    custom_path.write_text("old", encoding="utf-8")

    prompt.save_custom_prompt("new text")

    assert custom_path.read_text(encoding="utf-8") == "new text"
    assert [p.name for p in custom_path.parent.iterdir()] == ["prompt.txt"]


def test_failed_save_keeps_old_prompt_and_cleans_up(custom_path, monkeypatch):
    custom_path.write_text("old", encoding="utf-8")
    monkeypatch.setattr(prompt.os, "replace", lambda *a: (_ for _ in ()).throw(OSError("disk full")))

    with pytest.raises(OSError):
        prompt.save_custom_prompt("new text")

    assert custom_path.read_text(encoding="utf-8") == "old"
    assert [p.name for p in custom_path.parent.iterdir()] == ["prompt.txt"]


def test_non_utf8_custom_prompt_falls_back_to_default(custom_path):
    custom_path.write_bytes(b"\xff\xfe\x00bad")
    assert prompt.load_prompt()[1] == "default"
