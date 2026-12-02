"""SYNC_MAX_RECORDS: each sync cycle adds and describes at most N files; later cycles pick up the rest."""
import random
from io import BytesIO
from types import SimpleNamespace

from PIL import Image
import pytest
from sqlmodel import Session, select

from llm_memedescriber import search
from llm_memedescriber.ingest import ingest
from llm_memedescriber.layout import INBOX_PREFIX
from llm_memedescriber.main import App
from llm_memedescriber.models import Meme
from tests._helpers import make_meme


@pytest.fixture(autouse=True)
def index_dir(tmp_path, monkeypatch):
    monkeypatch.setattr(search, "INDEX_DIR", str(tmp_path / "index"))


class FakeModels:
    def generate_content(self, model, contents, config):
        return SimpleNamespace(content='{"kategoria": "k", "opis": "o", "keywordy": "a", "tekst": "t"}')


def png(seed):
    """A small noise image; different seeds give different bytes, so different memes."""
    rnd = random.Random(seed)
    image = Image.frombytes("RGB", (24, 24), bytes(rnd.randrange(256) for _ in range(24 * 24 * 3)))
    out = BytesIO()
    image.save(out, "PNG")
    return out.getvalue()


def _app(make_engine, store, inbox, limit):
    """An App on a fresh database; `inbox` file names are dropped into inbox/ with distinct images."""
    engine = make_engine()
    settings = SimpleNamespace(google_genai_model="m", sync_max_records=limit, max_generation_attempts=3,
                               inbox_settle_seconds=0)
    for name in inbox:
        store.put(INBOX_PREFIX + name, png(name))
    return App(settings, store, genai_client=SimpleNamespace(models=FakeModels()), engine=engine), engine


def _status(engine):
    with Session(engine) as session:
        return {m.filename: m.status for m in session.exec(select(Meme)).all()}


def _register(engine, store, names, **fields_by_name):
    """Meme rows (one transaction each, so their creation order is the order of `names`) with their files in the store."""
    for name in names:
        row = make_meme(name, **{"status": "pending", **fields_by_name.get(name, {})})
        store.put(row.storage_key, png(name))
        with Session(engine) as session:
            session.add(row)
            session.commit()


def test_cycles_add_and_describe_at_most_the_limit(make_engine, store):
    app, engine = _app(make_engine, store, [f"m{i}.png" for i in range(5)], limit=2)

    first = app._sync_and_process_impl()
    assert (first["added"], first["saved"]) == (2, 2)
    assert _status(engine) == {"m0.png": "filled", "m1.png": "filled"}

    second = app._sync_and_process_impl()
    assert (second["added"], second["saved"]) == (2, 2)

    third = app._sync_and_process_impl()
    assert (third["added"], third["saved"]) == (1, 1)
    assert set(_status(engine).values()) == {"filled"} and len(_status(engine)) == 5

    assert app._sync_and_process_impl()["added"] == 0


def test_no_limit_processes_everything_in_one_cycle(make_engine, store):
    app, engine = _app(make_engine, store, [f"m{i}.png" for i in range(5)], limit=None)

    result = app._sync_and_process_impl()

    assert (result["added"], result["saved"]) == (5, 5)


def test_limit_also_caps_descriptions_of_already_known_pending_files(make_engine, store):
    app, engine = _app(make_engine, store, [], limit=None)
    _register(engine, store, [f"m{i}.png" for i in range(4)])
    app.settings.sync_max_records = 3

    result = app._sync_and_process_impl()

    assert (result["added"], result["unfilled"], result["saved"]) == (0, 4, 3)
    assert sorted(_status(engine).values()) == ["filled", "filled", "filled", "pending"]


def test_unsupported_and_repeatedly_failing_files_do_not_starve_the_rest(make_engine, store):
    app, engine = _app(make_engine, store, [], limit=2)
    _register(engine, store, [f"m{i}.png" for i in range(6)], **{
        "m0.png": {"status": "unsupported"},
        "m1.png": {"attempts": 2, "last_error": "boom"},
        "m2.png": {"attempts": 2, "last_error": "boom"},
    })

    result = app._sync_and_process_impl()

    assert result["unsupported"] == 1 and result["saved"] == 2
    status = _status(engine)
    assert [status[n] for n in ("m3.png", "m4.png")] == ["filled", "filled"]   # least-tried first
    assert status["m0.png"] == "unsupported" and status["m1.png"] == "pending"


def test_an_inbox_file_that_is_already_in_the_library_does_not_use_up_the_limit_or_reset_the_meme(make_engine, store):
    app, engine = _app(make_engine, store, [], limit=1)
    known = ingest(engine, store, png("a_known.png"), "a_known.png").meme_id
    with Session(engine) as session:
        row = session.get(Meme, known)
        row.status, row.description, row.attempts = "filled", "keep me", 2
        session.add(row)
        session.commit()
    store.put(INBOX_PREFIX + "a_again.png", png("a_known.png"))   # same bytes: the same meme
    store.put(INBOX_PREFIX + "b_new.png", png("b_new.png"))

    first = app._sync_and_process_impl()

    assert first["added"] == 1   # the repeat sorts first but is no new meme, so the new file still fits
    assert list(store.list(INBOX_PREFIX)) == []
    with Session(engine) as session:
        old = session.get(Meme, known)
        assert (old.status, old.description, old.attempts) == ("filled", "keep me", 2)
        assert len(session.exec(select(Meme)).all()) == 2
    assert app._sync_and_process_impl()["added"] == 0
