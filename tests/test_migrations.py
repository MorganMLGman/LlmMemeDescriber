"""Alembic migrations: they must run against the database they are given, match the models, and fail loudly."""
from pathlib import Path

import pytest
from alembic import command
from alembic.autogenerate import compare_metadata
from alembic.config import Config
from alembic.migration import MigrationContext
from sqlalchemy import create_engine, inspect, text
from sqlmodel import SQLModel

from llm_memedescriber import db
from llm_memedescriber.db import init_db, run_migrations

HEAD = "001"
TABLES = {"auditlog", "basicauthuser", "duplicate", "duplicategroup", "filesharetoken", "meme",
          "memeduplicategroup", "usertoken"}


def _scalar(url, sql):
    engine = create_engine(url)
    try:
        with engine.connect() as conn:
            return conn.execute(text(sql)).scalar()
    finally:
        engine.dispose()


def _tables(url):
    engine = create_engine(url)
    try:
        return set(inspect(engine).get_table_names())
    finally:
        engine.dispose()


@pytest.fixture(autouse=True)
def no_database_url_env(monkeypatch):
    monkeypatch.delenv("DATABASE_URL", raising=False)


def test_empty_database_reaches_head_with_every_table(make_database):
    url = make_database(migrated=False)

    run_migrations(url)

    assert _scalar(url, "SELECT version_num FROM alembic_version") == HEAD
    assert TABLES <= _tables(url)


def test_running_twice_is_a_no_op(make_database):
    url = make_database(migrated=False)

    run_migrations(url)
    run_migrations(url)

    assert _scalar(url, "SELECT count(*) FROM alembic_version") == 1


def test_migrations_produce_exactly_the_schema_the_models_describe(make_database):
    """Guards against editing a model without writing a migration."""
    url = make_database(migrated=False)
    run_migrations(url)

    engine = create_engine(url)
    try:
        with engine.connect() as conn:
            diff = compare_metadata(MigrationContext.configure(conn), SQLModel.metadata)
    finally:
        engine.dispose()
    assert diff == []


def test_migrations_use_the_url_they_are_given_not_the_environment(make_database, monkeypatch):
    other = make_database(migrated=False)
    monkeypatch.setenv("DATABASE_URL", other)
    target = make_database(migrated=False)

    run_migrations(target)

    assert TABLES <= _tables(target)
    assert _tables(other) == set()


def test_failed_migration_raises():
    with pytest.raises(Exception):
        run_migrations("postgresql+psycopg://nobody:nothing@127.0.0.1:1/none")


def test_init_db_fails_instead_of_continuing_on_a_broken_migration(monkeypatch):
    def boom(url):
        raise RuntimeError("migration failed")
    monkeypatch.setattr(db, "run_migrations", boom)

    with pytest.raises(RuntimeError, match="migration failed"):
        init_db("postgresql://u:p@127.0.0.1:1/x")


def test_init_db_leaves_a_database_at_head_and_returns_a_working_engine(make_database):
    url = make_database(migrated=False)

    engine = init_db(url)
    try:
        with engine.connect() as conn:
            assert conn.execute(text("SELECT version_num FROM alembic_version")).scalar() == HEAD
    finally:
        engine.dispose()


def test_run_migrations_accepts_a_bare_postgresql_url(make_database):
    """The URL form documented for DATABASE_URL (and used by the alembic CLI) has no driver part."""
    url = make_database(migrated=False)

    run_migrations(url.replace("postgresql+psycopg://", "postgresql://"))

    assert TABLES <= _tables(url)


def test_alembic_command_line_accepts_a_bare_postgresql_url_from_the_environment(make_database, monkeypatch):
    """`alembic upgrade head` sets no URL of its own, so env.py reads DATABASE_URL and must pick the psycopg 3 driver."""
    url = make_database(migrated=False)
    monkeypatch.setenv("DATABASE_URL", url.replace("postgresql+psycopg://", "postgresql://"))
    root = Path(__file__).resolve().parent.parent
    cfg = Config(str(root / "alembic.ini"))
    cfg.set_main_option("script_location", str(root / "alembic"))

    command.upgrade(cfg, "head")

    assert TABLES <= _tables(url)


def test_instances_starting_together_take_turns_migrating(make_database):
    import threading
    url = make_database(migrated=False)
    errors = []

    def migrate():
        try:
            run_migrations(url)
        except Exception as exc:  # pragma: no cover - the failure is what the test reports
            errors.append(exc)

    threads = [threading.Thread(target=migrate) for _ in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(60)

    assert errors == []
    assert TABLES <= _tables(url)
    assert _scalar(url, "SELECT version_num FROM alembic_version") == HEAD
