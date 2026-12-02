import logging
import pytest
from sqlmodel import Session, create_engine, select

import llm_memedescriber.db_helpers as db_helpers
from llm_memedescriber.db_helpers import session_scope
from llm_memedescriber.models import Meme
from tests._helpers import make_meme

UNREACHABLE_URL = "postgresql+psycopg://nobody:nothing@127.0.0.1:1/none"


def test_session_scope_logs_open_and_close(caplog_set_level, caplog):
    caplog_set_level(logging.DEBUG)
    engine = create_engine(UNREACHABLE_URL)

    try:
        with session_scope(engine) as sess:
            assert sess is not None

        messages = "\n".join(r.getMessage() for r in caplog.records)
        assert "Opening DB session" in messages
        assert "Closed DB session" in messages
    finally:
        # Ensure SQLAlchemy engine disposes its underlying connection
        try:
            engine.dispose()
        except Exception:
            pass


def test_session_scope_closes_even_on_error(caplog_set_level, caplog):
    caplog_set_level(logging.DEBUG)
    engine = create_engine(UNREACHABLE_URL)

    try:
        with pytest.raises(RuntimeError):
            with session_scope(engine) as sess:
                raise RuntimeError("boom")

        messages = "\n".join(r.getMessage() for r in caplog.records)
        assert "Opening DB session" in messages
        assert "Closed DB session" in messages
    finally:
        try:
            engine.dispose()
        except Exception:
            pass


def test_session_scope_handles_close_exception(monkeypatch, caplog_set_level, caplog):
    caplog_set_level(logging.ERROR)

    class BadSession:
        def __init__(self, engine):
            self._engine = engine

        def close(self):
            raise RuntimeError("close failed")

    monkeypatch.setattr(db_helpers, "Session", BadSession)

    engine = object()

    with session_scope(engine) as sess:
        assert isinstance(sess, BadSession)

    messages = "\n".join(r.getMessage() for r in caplog.records)
    assert "Failed to close DB session" in messages


def test_session_scope_commits_and_persists(make_engine):
    engine = make_engine()

    with session_scope(engine) as sess:
        sess.add(make_meme("persisted.png"))
        sess.commit()

    with Session(engine) as s:
        assert [m.filename for m in s.exec(select(Meme)).all()] == ["persisted.png"]


def test_session_scope_does_not_persist_without_commit(make_engine):
    engine = make_engine()

    with pytest.raises(RuntimeError):
        with session_scope(engine) as sess:
            sess.add(make_meme("notpersisted.png"))
            raise RuntimeError("boom")  # exits without committing

    with Session(engine) as s:
        assert s.exec(select(Meme)).all() == []
