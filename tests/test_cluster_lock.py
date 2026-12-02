"""Only one instance at a time runs the sync cycle, however many share the database."""
import threading
from types import SimpleNamespace

from sqlalchemy import create_engine, text

from llm_memedescriber.constants import SYNC_LOCK_KEY
from llm_memedescriber.main import App

SETTINGS = SimpleNamespace(google_genai_model="m", sync_max_records=None, max_generation_attempts=3)


def make_app(engine, impl):
    app = App(SETTINGS, SimpleNamespace(), genai_client=object(), engine=engine)
    app._sync_and_process_impl = impl
    return app


def test_a_second_instance_skips_its_cycle_while_the_first_is_syncing(db_engine):
    inside, release = threading.Event(), threading.Event()

    def slow_cycle():
        inside.set()
        release.wait(10)
        return {"added": 7}

    first = make_app(db_engine, slow_cycle)
    second = make_app(db_engine, lambda: {"added": 99})
    results = []
    worker = threading.Thread(target=lambda: results.append(first.sync_and_process()))
    worker.start()
    assert inside.wait(5)

    skipped = second.sync_and_process()

    release.set()
    worker.join(5)
    assert skipped["added"] == 0 and skipped["saved"] == 0
    assert results == [{"added": 7}]


def test_the_lock_is_released_so_the_next_cycle_runs(db_engine):
    first = make_app(db_engine, lambda: {"added": 1})
    second = make_app(db_engine, lambda: {"added": 2})

    assert first.sync_and_process() == {"added": 1}
    assert second.sync_and_process() == {"added": 2}
    assert first.sync_and_process() == {"added": 1}


def test_the_lock_is_released_even_when_the_cycle_fails(db_engine):
    def failing():
        raise RuntimeError("boom")

    first = make_app(db_engine, failing)
    second = make_app(db_engine, lambda: {"added": 2})

    try:
        first.sync_and_process()
    except RuntimeError:
        pass

    assert second.sync_and_process() == {"added": 2}


def test_without_a_database_engine_the_cycle_simply_runs():
    assert make_app(None, lambda: {"added": 3}).sync_and_process() == {"added": 3}


def test_the_lock_is_really_free_afterwards_for_a_connection_of_another_process(db_engine):
    """The lock is per database session; a pooled connection that kept it would still block every other instance."""
    make_app(db_engine, lambda: {"added": 1}).sync_and_process()

    other = create_engine(db_engine.url.render_as_string(hide_password=False))
    try:
        with other.connect().execution_options(isolation_level="AUTOCOMMIT") as connection:
            assert connection.execute(text("SELECT pg_try_advisory_lock(:key)"), {"key": SYNC_LOCK_KEY}).scalar() is True
    finally:
        other.dispose()
