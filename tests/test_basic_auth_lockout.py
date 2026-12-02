import pytest
from sqlalchemy.exc import OperationalError
from sqlalchemy.pool import StaticPool
from sqlmodel import Session, SQLModel, create_engine, select

from llm_memedescriber.auth import (BASIC_AUTH_MAX_ATTEMPTS, get_password_hasher,
                                    verify_basic_auth_user)
from llm_memedescriber.models import BasicAuthUser


@pytest.fixture
def engine():
    engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    SQLModel.metadata.create_all(engine)
    with Session(engine) as s:
        s.add(BasicAuthUser(username="alice", password_hash=get_password_hasher().hash("right")))
        s.commit()
    return engine


def _alice(engine):
    with Session(engine) as s:
        return s.exec(select(BasicAuthUser)).one()


def test_wrong_password_counts_and_locks_out(engine):
    for _ in range(BASIC_AUTH_MAX_ATTEMPTS):
        assert verify_basic_auth_user("alice", "wrong", engine) is None
    alice = _alice(engine)
    assert alice.failed_attempts == BASIC_AUTH_MAX_ATTEMPTS
    assert alice.locked_until is not None
    assert verify_basic_auth_user("alice", "right", engine) is None  # locked out even with the right password


def test_corrupt_stored_hash_is_a_failed_attempt_not_a_crash(engine):
    with Session(engine) as s:
        alice = s.exec(select(BasicAuthUser)).one()
        alice.password_hash = "not-an-argon2-hash"
        s.add(alice)
        s.commit()
    assert verify_basic_auth_user("alice", "right", engine) is None
    assert _alice(engine).failed_attempts == 1


def test_db_error_after_correct_password_is_not_charged_as_failed_attempt(engine, monkeypatch):
    real_commit = Session.commit
    calls = []

    def commit_fails_once(self):
        calls.append(1)
        if len(calls) == 1:
            raise OperationalError("UPDATE", {}, Exception("database is locked"))
        return real_commit(self)

    monkeypatch.setattr(Session, "commit", commit_fails_once)
    with pytest.raises(OperationalError):
        verify_basic_auth_user("alice", "right", engine)
    assert len(calls) == 1  # no second commit recording a bogus failed attempt
    monkeypatch.undo()
    assert _alice(engine).failed_attempts == 0
