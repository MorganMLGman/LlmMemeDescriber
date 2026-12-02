"""Alembic migrations: they must run against the database they are given, succeed on every kind of existing database, and fail loudly."""
import sqlite3

import pytest
from sqlmodel import SQLModel, create_engine

from llm_memedescriber import db
from llm_memedescriber.db import init_db, run_migrations

HEAD = "004_add_share_digest"
LEGACY_AUDITLOG = """
    CREATE TABLE auditlog (
        id INTEGER PRIMARY KEY, user_id VARCHAR NOT NULL, action VARCHAR NOT NULL, resource VARCHAR NOT NULL,
        resource_type VARCHAR DEFAULT 'meme', details VARCHAR, timestamp DATETIME NOT NULL,
        ip_address VARCHAR, status VARCHAR DEFAULT 'success')
"""


def _query(path, sql):
    with sqlite3.connect(path) as conn:
        return conn.execute(sql).fetchall()


def _columns(path):
    return {row[1]: row for row in _query(path, "PRAGMA table_info(auditlog)")}


@pytest.fixture(autouse=True)
def no_database_url_env(monkeypatch):
    monkeypatch.delenv("DATABASE_URL", raising=False)


def test_fresh_database_reaches_head_without_errors(tmp_path):
    path = tmp_path / "fresh.db"
    url = f"sqlite:///{path}"
    SQLModel.metadata.create_all(create_engine(url))  # what init_db does first: the model already has `username`

    run_migrations(url)

    assert _query(path, "SELECT version_num FROM alembic_version") == [(HEAD,)]
    assert "username" in _columns(path)


def test_running_twice_is_a_no_op(tmp_path):
    url = f"sqlite:///{tmp_path / 'twice.db'}"
    SQLModel.metadata.create_all(create_engine(url))

    run_migrations(url)
    run_migrations(url)


def test_legacy_database_is_upgraded_and_keeps_its_rows(tmp_path):
    path = tmp_path / "legacy.db"
    with sqlite3.connect(path) as conn:
        conn.execute(LEGACY_AUDITLOG)
        conn.execute("INSERT INTO auditlog (user_id, action, resource, timestamp) VALUES ('u', 'DELETE_MEME', 'a.jpg', '2024-01-01')")

    run_migrations(f"sqlite:///{path}")

    columns = _columns(path)
    assert "username" in columns
    assert columns["resource"][3] == 0  # nullable now
    assert _query(path, "SELECT user_id, action, resource FROM auditlog") == [("u", "DELETE_MEME", "a.jpg")]
    assert _query(path, "SELECT version_num FROM alembic_version") == [(HEAD,)]


def test_migrations_use_the_url_they_are_given_not_the_default(tmp_path, monkeypatch):
    other = tmp_path / "env.db"
    monkeypatch.setenv("DATABASE_URL", f"sqlite:///{other}")
    path = tmp_path / "target.db"
    url = f"sqlite:///{path}"
    SQLModel.metadata.create_all(create_engine(url))

    run_migrations(url)

    assert _query(path, "SELECT version_num FROM alembic_version") == [(HEAD,)]
    assert not other.exists()


def test_failed_migration_raises(tmp_path):
    with pytest.raises(Exception):
        run_migrations(f"sqlite:///{tmp_path / 'missing-dir' / 'x.db'}")


def test_init_db_fails_instead_of_continuing_on_a_broken_migration(tmp_path, monkeypatch):
    def boom(url):
        raise RuntimeError("migration failed")
    monkeypatch.setattr(db, "run_migrations", boom)

    with pytest.raises(RuntimeError, match="migration failed"):
        init_db(f"sqlite:///{tmp_path / 'x.db'}")


def test_init_db_leaves_a_database_at_head(tmp_path):
    path = tmp_path / "app.db"

    init_db(f"sqlite:///{path}")

    assert _query(path, "SELECT version_num FROM alembic_version") == [(HEAD,)]


def test_legacy_database_that_already_has_username_keeps_it(tmp_path):
    path = tmp_path / "odd.db"
    with sqlite3.connect(path) as conn:
        conn.execute(LEGACY_AUDITLOG.replace("status VARCHAR DEFAULT 'success')", "status VARCHAR DEFAULT 'success', username VARCHAR)"))
        conn.execute("INSERT INTO auditlog (user_id, action, resource, timestamp, username) VALUES ('u', 'X', 'a.jpg', '2024-01-01', 'bob')")

    run_migrations(f"sqlite:///{path}")

    assert _query(path, "SELECT user_id, resource, username FROM auditlog") == [("u", "a.jpg", "bob")]
    assert _columns(path)["resource"][3] == 0
    assert _query(path, "SELECT version_num FROM alembic_version") == [(HEAD,)]


def test_empty_database_migrates_without_a_table_to_alter(tmp_path):
    path = tmp_path / "empty.db"

    run_migrations(f"sqlite:///{path}")

    assert _query(path, "SELECT version_num FROM alembic_version") == [(HEAD,)]


def test_url_with_percent_sign_is_accepted(tmp_path):
    path = tmp_path / "100%done.db"
    url = f"sqlite:///{path}"
    SQLModel.metadata.create_all(create_engine(url))

    run_migrations(url)

    assert _query(path, "SELECT version_num FROM alembic_version") == [(HEAD,)]


def test_rows_are_copied_by_column_name_not_position(tmp_path):
    path = tmp_path / "shuffled.db"
    with sqlite3.connect(path) as conn:
        conn.execute("""
            CREATE TABLE auditlog (
                id INTEGER PRIMARY KEY, status VARCHAR DEFAULT 'success', resource VARCHAR NOT NULL, action VARCHAR NOT NULL,
                user_id VARCHAR NOT NULL, timestamp DATETIME NOT NULL, details VARCHAR, ip_address VARCHAR, resource_type VARCHAR)
        """)
        conn.execute("INSERT INTO auditlog (status, resource, action, user_id, timestamp, details, ip_address, resource_type) "
                     "VALUES ('failed', 'a.jpg', 'DELETE_MEME', 'u1', '2024-01-01', 'd', '1.2.3.4', 'meme')")

    run_migrations(f"sqlite:///{path}")

    assert _query(path, "SELECT status, resource, action, user_id, details, ip_address FROM auditlog") == \
        [("failed", "a.jpg", "DELETE_MEME", "u1", "d", "1.2.3.4")]


def test_usertoken_gets_token_jti_column_and_index_and_keeps_rows(tmp_path):
    path = tmp_path / "tokens.db"
    with sqlite3.connect(path) as conn:
        conn.execute("""CREATE TABLE usertoken (id INTEGER PRIMARY KEY, user_id VARCHAR NOT NULL, name VARCHAR NOT NULL,
                        token_hash VARCHAR NOT NULL, created_at DATETIME NOT NULL, last_used_at DATETIME,
                        expires_at DATETIME, revoked BOOLEAN NOT NULL)""")
        conn.execute("INSERT INTO usertoken (user_id, name, token_hash, created_at, revoked) VALUES ('u', 'old', 'h', '2024-01-01', 0)")

    run_migrations(f"sqlite:///{path}")

    assert _query(path, "SELECT name, token_jti FROM usertoken") == [("old", None)]
    assert _query(path, "SELECT name FROM sqlite_master WHERE type='index' AND name='ix_usertoken_token_jti'")


def test_filesharetoken_gets_token_digest_column_and_index_and_keeps_rows(tmp_path):
    path = tmp_path / "share.db"
    with sqlite3.connect(path) as conn:
        conn.execute("""CREATE TABLE filesharetoken (id INTEGER PRIMARY KEY, filename VARCHAR NOT NULL, token_hash VARCHAR NOT NULL,
                        created_by VARCHAR NOT NULL, created_at DATETIME NOT NULL, expires_at DATETIME NOT NULL, used_count INTEGER NOT NULL)""")
        conn.execute("INSERT INTO filesharetoken (filename, token_hash, created_by, created_at, expires_at, used_count) "
                     "VALUES ('a.jpg', 'h', 'u', '2024-01-01', '2999-01-01', 3)")

    run_migrations(f"sqlite:///{path}")

    assert _query(path, "SELECT filename, used_count, token_digest FROM filesharetoken") == [("a.jpg", 3, None)]
    assert _query(path, "SELECT name FROM sqlite_master WHERE type='index' AND name='ix_filesharetoken_token_digest'")
