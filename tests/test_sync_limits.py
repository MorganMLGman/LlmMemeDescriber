"""SYNC_MAX_RECORDS: each sync cycle adds and describes at most N files; later cycles pick up the rest."""
from types import SimpleNamespace

import pytest
from sqlmodel import Session, SQLModel, create_engine, select

from llm_memedescriber.main import App
from llm_memedescriber.models import Meme


class FakeStorage:
    def __init__(self, names):
        self.names = names

    def list_files(self, path, recursive=False):
        return [{"name": n, "is_dir": False} for n in self.names]

    def download_file(self, name):
        return b"\x89PNG"


class FakeModels:
    def generate_content(self, model, contents, config):
        return SimpleNamespace(content='{"kategoria": "k", "opis": "o", "keywordy": "a", "tekst": "t"}')


def _app(tmp_path, names, limit):
    engine = create_engine(f"sqlite:///{tmp_path / 'db.sqlite'}", connect_args={"check_same_thread": False})
    SQLModel.metadata.create_all(engine)
    settings = SimpleNamespace(webdav_url="http://dav.test", webdav_path="/m", google_genai_model="m", sync_max_records=limit,
                               max_generation_attempts=3)
    app = App(settings, FakeStorage(names), genai_client=SimpleNamespace(models=FakeModels()), engine=engine)
    app._compute_phashes = lambda names: None  # not under test; avoids image decoding
    return app, engine


def _status(engine):
    with Session(engine) as session:
        return {m.filename: m.status for m in session.exec(select(Meme)).all()}


def test_cycles_add_and_describe_at_most_the_limit(tmp_path):
    names = [f"m{i}.png" for i in range(5)]
    app, engine = _app(tmp_path, names, limit=2)

    first = app._sync_and_process_impl()
    assert (first["added"], first["saved"]) == (2, 2)
    assert _status(engine) == {"m0.png": "filled", "m1.png": "filled"}

    second = app._sync_and_process_impl()
    assert (second["added"], second["saved"]) == (2, 2)

    third = app._sync_and_process_impl()
    assert (third["added"], third["saved"]) == (1, 1)
    assert set(_status(engine).values()) == {"filled"} and len(_status(engine)) == 5

    assert app._sync_and_process_impl()["added"] == 0


def test_no_limit_processes_everything_in_one_cycle(tmp_path):
    app, engine = _app(tmp_path, [f"m{i}.png" for i in range(5)], limit=None)

    result = app._sync_and_process_impl()

    assert (result["added"], result["saved"]) == (5, 5)


def test_limit_also_caps_descriptions_of_already_known_pending_files(tmp_path):
    app, engine = _app(tmp_path, [f"m{i}.png" for i in range(4)], limit=None)
    with Session(engine) as session:
        for i in range(4):
            session.add(Meme(filename=f"m{i}.png", status="pending"))
        session.commit()
    app.settings.sync_max_records = 3

    result = app._sync_and_process_impl()

    assert (result["added"], result["unfilled"], result["saved"]) == (0, 4, 3)
    assert sorted(_status(engine).values()) == ["filled", "filled", "filled", "pending"]


def test_unsupported_and_repeatedly_failing_files_do_not_starve_the_rest(tmp_path):
    names = [f"m{i}.png" for i in range(6)]
    app, engine = _app(tmp_path, names, limit=2)
    with Session(engine) as session:
        session.add(Meme(filename="m0.png", status="unsupported"))
        session.add(Meme(filename="m1.png", status="pending", attempts=2, last_error="boom"))
        session.add(Meme(filename="m2.png", status="pending", attempts=2, last_error="boom"))
        session.add(Meme(filename="m3.png", status="pending"))
        session.add(Meme(filename="m4.png", status="pending"))
        session.add(Meme(filename="m5.png", status="pending"))
        session.commit()

    result = app._sync_and_process_impl()

    assert result["unsupported"] == 1 and result["saved"] == 2
    status = _status(engine)
    assert [status[n] for n in ("m3.png", "m4.png")] == ["filled", "filled"]   # least-tried first
    assert status["m0.png"] == "unsupported" and status["m1.png"] == "pending"


def test_re_uploaded_removed_file_comes_back_as_pending_immediately(tmp_path):
    app, engine = _app(tmp_path, ["back.png"], limit=1)
    app.genai_client = None  # description generation cannot rescue it
    with Session(engine) as session:
        session.add(Meme(filename="back.png", status="removed", attempts=5, last_error="old"))
        session.commit()

    result = app._sync_and_process_impl()

    assert result["added"] == 1
    with Session(engine) as session:
        meme = session.exec(select(Meme)).one()
    assert (meme.status, meme.attempts, meme.last_error) == ("pending", 0, None)
    assert app._sync_and_process_impl()["added"] == 0   # no longer occupies a slot next cycle


def test_transient_read_error_does_not_reset_existing_rows(tmp_path):
    app, engine = _app(tmp_path, ["done.png", "weird.png"], limit=None)
    with Session(engine) as session:
        session.add(Meme(filename="done.png", status="filled", description="keep me", attempts=2))
        session.add(Meme(filename="weird.png", status="unsupported", attempts=1))
        session.commit()
    app._load_known_filenames = lambda: []  # as if the DB read failed once

    app._sync_and_process_impl()

    with Session(engine) as session:
        rows = {m.filename: m for m in session.exec(select(Meme)).all()}
    assert (rows["done.png"].status, rows["done.png"].description, rows["done.png"].attempts) == ("filled", "keep me", 2)
    assert (rows["weird.png"].status, rows["weird.png"].attempts) == ("unsupported", 1)
