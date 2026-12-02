"""Basic Auth credential check: unknown/disabled users and the lock window."""
from datetime import datetime, timedelta, timezone

import pytest
from argon2 import PasswordHasher
from sqlmodel import Session, select

from llm_memedescriber.auth import BASIC_AUTH_LOCKOUT_DELAYS, BASIC_AUTH_MAX_ATTEMPTS, verify_basic_auth_user
from llm_memedescriber.models import BasicAuthUser

CHEAP = PasswordHasher(time_cost=1, memory_cost=8, parallelism=1)  # argon2 verifies with the parameters stored in the hash


@pytest.fixture
def engine(make_engine):
    return make_engine()


def add_user(engine, **fields):
    with Session(engine) as session:
        session.add(BasicAuthUser(username="alice", password_hash=CHEAP.hash("right"), **fields))
        session.commit()


def alice(engine):
    with Session(engine) as session:
        return session.exec(select(BasicAuthUser)).one()


def test_unknown_user_is_rejected(engine):
    assert verify_basic_auth_user("ghost", "right", engine) is None


def test_disabled_user_is_rejected_even_with_the_right_password(engine):
    add_user(engine, enabled=False)

    assert verify_basic_auth_user("alice", "right", engine) is None


def test_success_returns_identity_and_clears_failures(engine):
    add_user(engine, failed_attempts=2)

    info = verify_basic_auth_user("alice", "right", engine)

    assert info == {"sub": "alice", "name": "alice", "basic_auth": True}
    user = alice(engine)
    assert user.failed_attempts == 0 and user.last_used_at is not None


def test_expired_lock_is_lifted_but_the_failure_count_is_kept_after_a_wrong_password(engine):
    add_user(engine, failed_attempts=BASIC_AUTH_MAX_ATTEMPTS,
             locked_until=datetime.now(timezone.utc) - timedelta(seconds=1))

    assert verify_basic_auth_user("alice", "wrong", engine) is None

    user = alice(engine)
    assert user.failed_attempts == BASIC_AUTH_MAX_ATTEMPTS + 1   # backoff keeps accumulating
    assert user.locked_until > datetime.now(timezone.utc)        # and locks again, longer than the first time


def test_expired_lock_lets_the_right_password_in_and_resets_the_counter(engine):
    add_user(engine, failed_attempts=BASIC_AUTH_MAX_ATTEMPTS,
             locked_until=datetime.now(timezone.utc) - timedelta(seconds=1))

    assert verify_basic_auth_user("alice", "right", engine) is not None

    user = alice(engine)
    assert user.failed_attempts == 0 and user.locked_until is None


def test_active_lock_rejects_the_right_password_and_changes_nothing(engine):
    until = datetime.now(timezone.utc) + timedelta(minutes=5)
    add_user(engine, failed_attempts=BASIC_AUTH_MAX_ATTEMPTS, locked_until=until)

    assert verify_basic_auth_user("alice", "right", engine) is None

    user = alice(engine)
    assert user.failed_attempts == BASIC_AUTH_MAX_ATTEMPTS and user.locked_until == until


@pytest.mark.parametrize("failures, expected_delay", [
    (BASIC_AUTH_MAX_ATTEMPTS - 1, BASIC_AUTH_LOCKOUT_DELAYS[0]),   # the failure that reaches the limit
    (BASIC_AUTH_MAX_ATTEMPTS, BASIC_AUTH_LOCKOUT_DELAYS[1]),
    (BASIC_AUTH_MAX_ATTEMPTS + 2, BASIC_AUTH_LOCKOUT_DELAYS[3]),
    (BASIC_AUTH_MAX_ATTEMPTS + 50, BASIC_AUTH_LOCKOUT_DELAYS[-1]),   # capped at the longest delay
])
def test_lock_delay_escalates_and_is_capped(engine, failures, expected_delay):
    add_user(engine, failed_attempts=failures)
    before = datetime.now(timezone.utc)

    verify_basic_auth_user("alice", "wrong", engine)

    delay = (alice(engine).locked_until - before).total_seconds()
    assert expected_delay - 1 <= delay <= expected_delay + 5


def test_failures_below_the_limit_do_not_lock(engine):
    add_user(engine)

    verify_basic_auth_user("alice", "wrong", engine)

    user = alice(engine)
    assert user.failed_attempts == 1 and user.locked_until is None
