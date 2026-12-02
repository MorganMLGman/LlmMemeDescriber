"""Gaps in db / db_helpers coverage: a failing migration, statuses outside the known set, audit logging that must not raise."""
import json
import logging

import psycopg
import pytest
from sqlalchemy import create_engine
from sqlalchemy.engine import make_url
from sqlmodel import Session, select

from llm_memedescriber import db_helpers
from llm_memedescriber.db import get_stats, run_migrations
from llm_memedescriber.db_helpers import log_audit_action
from llm_memedescriber.models import AuditLog
from tests._helpers import make_meme

UNREACHABLE_URL = "postgresql+psycopg://nobody:nothing@127.0.0.1:1/none"


# ---- run_migrations ----

def stamp_with_unknown_revision(url):
    libpq = make_url(url).set(drivername="postgresql").render_as_string(hide_password=False)
    with psycopg.connect(libpq, autocommit=True) as conn:
        conn.execute("CREATE TABLE alembic_version (version_num varchar(32) NOT NULL PRIMARY KEY)")
        conn.execute("INSERT INTO alembic_version VALUES ('no_such_revision')")


def test_a_failing_migration_is_logged_raised_and_leaves_the_migration_lock_free(make_database, caplog):
    url = make_database(migrated=False)
    stamp_with_unknown_revision(url)

    with caplog.at_level(logging.ERROR, logger="llm_memedescriber.db"):
        with pytest.raises(Exception):
            run_migrations(url)

    assert "Database migration failed" in caplog.text
    # The advisory lock is released with the failed attempt: the next instance can take it at once.
    from llm_memedescriber.constants import MIGRATION_LOCK_KEY
    engine = create_engine(url)
    try:
        with engine.connect() as conn:
            taken = conn.exec_driver_sql(f"SELECT pg_try_advisory_lock({MIGRATION_LOCK_KEY})").scalar()
        assert taken is True
    finally:
        engine.dispose()


# ---- get_stats ----

def test_a_status_outside_the_known_set_counts_towards_the_total_only(db_session):
    db_session.add_all([make_meme("a.png", status="filled"), make_meme("b.png", status="describing")])
    db_session.commit()

    stats = get_stats(db_session)

    assert stats == {"total": 2, "filled": 1, "pending": 0, "failed": 0, "unsupported": 0, "completion_percent": 50.0}


def test_completion_is_rounded_to_one_decimal(db_session):
    db_session.add_all([make_meme("a.png", status="filled"), make_meme("b.png"), make_meme("c.png")])
    db_session.commit()

    assert get_stats(db_session)["completion_percent"] == 33.3


# ---- log_audit_action ----

def audit_rows(engine):
    with Session(engine) as session:
        return session.exec(select(AuditLog)).all()


def test_a_dict_of_details_is_stored_as_json(db_engine):
    log_audit_action(db_engine, "u1", "DELETE_MEME", resource="r", details={"why": "duplicate"})

    (row,) = audit_rows(db_engine)
    assert json.loads(row.details) == {"why": "duplicate"} and row.action == "DELETE_MEME"


def test_details_that_json_cannot_hold_are_stored_as_their_text(db_engine, caplog):
    details = {"object": object}  # a class is not serializable

    with caplog.at_level(logging.WARNING, logger=db_helpers.logger.name):
        log_audit_action(db_engine, "u1", "PATCH_MEME", details=details)

    (row,) = audit_rows(db_engine)
    assert row.details == str(details)
    assert "Failed to serialize details" in caplog.text


def test_details_that_cannot_be_serialized_because_of_a_cycle_are_stored_as_their_text(db_engine):
    details = {}
    details["self"] = details  # json.dumps raises ValueError for a circular reference

    log_audit_action(db_engine, "u1", "PATCH_MEME", details=details)

    (row,) = audit_rows(db_engine)
    assert row.details == str(details)


def test_a_database_failure_while_auditing_is_logged_not_raised(caplog):
    engine = create_engine(UNREACHABLE_URL)
    try:
        with caplog.at_level(logging.ERROR, logger=db_helpers.logger.name):
            log_audit_action(engine, "u1", "DELETE_MEME")  # must not break the request that was audited
    finally:
        engine.dispose()

    assert "Failed to log audit action" in caplog.text
