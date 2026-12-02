"""MAX_GENERATION_ATTEMPTS: the worker stops retrying a failing file; rate limiting never counts as an attempt."""
import random
from io import BytesIO
from types import SimpleNamespace

import pytest
from PIL import Image
from sqlmodel import Session, select

from llm_memedescriber import search
from llm_memedescriber.layout import INBOX_PREFIX
from llm_memedescriber.main import App
from llm_memedescriber.models import Meme
from tests._helpers import make_meme


@pytest.fixture(autouse=True)
def index_dir(tmp_path, monkeypatch):
    monkeypatch.setattr(search, "INDEX_DIR", str(tmp_path / "index"))


def png():
    rnd = random.Random("a.png")
    image = Image.frombytes("RGB", (24, 24), bytes(rnd.randrange(256) for _ in range(24 * 24 * 3)))
    out = BytesIO()
    image.save(out, "PNG")
    return out.getvalue()


class FailingModels:
    def __init__(self, message):
        self.message = message
        self.calls = 0

    def generate_content(self, model, contents, config):
        self.calls += 1
        raise RuntimeError(self.message)


def _app(make_engine, store, message, max_attempts=3, inbox=True):
    """An App with one file, a.png, waiting in the inbox (or none when `inbox` is False)."""
    engine = make_engine()
    models = FailingModels(message)
    settings = SimpleNamespace(google_genai_model="m", sync_max_records=None, max_generation_attempts=max_attempts,
                               inbox_settle_seconds=0)
    if inbox:
        store.put(INBOX_PREFIX + "a.png", png())
    app = App(settings, store, genai_client=SimpleNamespace(models=models), engine=engine)
    return app, engine, models


def _meme(engine):
    with Session(engine) as session:
        return session.exec(select(Meme)).one()


def test_worker_gives_up_after_max_attempts(make_engine, store):
    app, engine, models = _app(make_engine, store, "boom")

    results = [app._sync_and_process_impl() for _ in range(5)]

    assert models.calls == 3
    assert _meme(engine).attempts == 3
    assert [r["failed"] for r in results] == [1, 1, 1, 0, 0]
    assert [r["exhausted"] for r in results] == [0, 0, 0, 1, 1]


def test_a_forced_retry_resets_the_budget(make_engine, store):
    app, engine, models = _app(make_engine, store, "boom", max_attempts=1)
    app._sync_and_process_impl()
    assert app._sync_and_process_impl()["exhausted"] == 1

    with Session(engine) as session:  # what POST /memes/{meme_id}/force-description does first
        meme = session.exec(select(Meme)).one()
        meme.attempts, meme.last_error, meme.status = 0, None, "pending"
        session.add(meme)
        session.commit()

    assert app._sync_and_process_impl()["failed"] == 1
    assert models.calls == 2


def test_rate_limiting_does_not_use_up_attempts(make_engine, store):
    app, engine, models = _app(make_engine, store, "429 Too Many Requests (rate limit)")

    for _ in range(6):
        app._sync_and_process_impl()

    meme = _meme(engine)
    assert models.calls == 6
    assert meme.attempts == 0 and meme.last_error and "429" in meme.last_error


def test_empty_json_object_is_a_failed_attempt_not_a_success(make_engine, store):
    app, engine, _ = _app(make_engine, store, "unused")
    app.genai_client = SimpleNamespace(models=SimpleNamespace(generate_content=lambda **kw: SimpleNamespace(content="{}")))
    app._sync_and_process_impl()

    meme = _meme(engine)
    assert meme.last_error == "no_json_extracted" and meme.attempts == 1 and meme.status == "pending"


def test_overlapping_sync_returns_the_same_keys_as_a_real_one(make_engine, store):
    app, _, _ = _app(make_engine, store, "boom")
    real = set(app._sync_and_process_impl())
    app._sync_lock.acquire()

    assert set(app.sync_and_process()) == real


def test_a_successful_description_does_not_use_up_an_attempt(make_engine, store):
    app, engine, _ = _app(make_engine, store, "unused", inbox=False)
    app.genai_client = SimpleNamespace(models=SimpleNamespace(generate_content=lambda **kw: SimpleNamespace(
        content='{"kategoria": "k", "opis": "o", "keywordy": "a", "tekst": "t"}')))
    row = make_meme("a.png", status="pending", attempts=2, last_error="old")
    store.put(row.storage_key, png())
    with Session(engine) as session:
        session.add(row)
        session.commit()

    app._sync_and_process_impl()

    meme = _meme(engine)
    assert (meme.status, meme.attempts, meme.last_error) == ("filled", 2, "")
