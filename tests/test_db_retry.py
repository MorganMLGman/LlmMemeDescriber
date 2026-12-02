"""Worker DB writes retry transient database errors and give up on everything else."""
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError, OperationalError

from llm_memedescriber.db import create_db_engine
from llm_memedescriber.main import App
from llm_memedescriber.models import Meme
from sqlmodel import Session, select


@pytest.fixture
def app(make_engine):
    settings = SimpleNamespace(webdav_url="http://dav.test", webdav_path="/m", google_genai_model="m",
                               sync_max_records=None, max_generation_attempts=3)
    return App(settings, SimpleNamespace(), engine=make_engine())


def deadlock():
    return OperationalError("UPDATE meme", {}, Exception("deadlock detected"))


def failing(times, error):
    calls = []

    def operation():
        calls.append(1)
        if len(calls) <= times:
            raise error()
    return operation, calls


def test_a_transient_error_is_retried_until_it_succeeds(app):
    operation, calls = failing(2, deadlock)

    assert app._db_operation_with_retry(operation, max_retries=3, initial_backoff=0) is True
    assert len(calls) == 3


def test_a_transient_error_that_never_clears_gives_up_after_max_retries(app):
    operation, calls = failing(99, deadlock)

    assert app._db_operation_with_retry(operation, max_retries=3, initial_backoff=0) is False
    assert len(calls) == 3


def test_a_non_transient_error_is_not_retried(app):
    operation, calls = failing(99, lambda: IntegrityError("INSERT", {}, Exception("duplicate key")))

    assert app._db_operation_with_retry(operation, max_retries=3, initial_backoff=0) is False
    assert len(calls) == 1


def test_timestamps_come_back_timezone_aware(db_session):
    db_session.add(Meme(filename="t.png"))
    db_session.commit()
    db_session.expire_all()

    meme = db_session.exec(select(Meme)).one()

    assert meme.created_at.utcoffset().total_seconds() == 0
    assert meme.updated_at.tzinfo is not None


def test_sessions_run_in_utc_even_when_the_database_defaults_to_another_zone(make_database):
    url = make_database()
    plain = create_engine(url, isolation_level="AUTOCOMMIT")
    with plain.connect() as conn:
        conn.execute(text(f"ALTER DATABASE {make_url(url).database} SET timezone TO 'Europe/Warsaw'"))
    plain.dispose()

    engine = create_db_engine(url)
    try:
        with engine.connect() as conn:
            assert conn.execute(text("SHOW timezone")).scalar() == "UTC"
        with Session(engine) as session:
            session.add(Meme(filename="tz.png"))
            session.commit()
            session.expire_all()
            assert session.exec(select(Meme)).one().created_at.utcoffset().total_seconds() == 0
    finally:
        engine.dispose()
