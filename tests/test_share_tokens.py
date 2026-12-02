"""Share links: found by digest without hashing; pre-digest links still work once and are upgraded."""
import asyncio
import datetime

import pytest
from argon2 import PasswordHasher
from sqlmodel import Session, select

from llm_memedescriber import auth
from llm_memedescriber.models import FileShareToken
from llm_memedescriber.routes import sharing

NOW = datetime.datetime.now(datetime.timezone.utc)
CHEAP = PasswordHasher(time_cost=1, memory_cost=8, parallelism=1)


@pytest.fixture
def argon_calls(monkeypatch):
    calls = []

    class Counting(PasswordHasher):
        def verify(self, hash, password):
            calls.append(hash)
            return super().verify(hash, password)

    monkeypatch.setattr(auth.tokens, "PasswordHasher", Counting)
    return calls


@pytest.fixture
def shared(app_client, monkeypatch):
    """A client (public mode) with a fake storage, plus helpers to create links."""
    client = app_client()

    async def stream(name, chunk_size=1024):
        yield 3
        yield b"abc"

    client.app.state.app_instance = type("A", (), {"storage": type("S", (), {"async_stream_file": staticmethod(stream)})()})()
    monkeypatch.setattr("asyncio.sleep", lambda *_: _noop())   # the 2 s brute-force delay is not under test
    engine = client.app.state.engine

    class Helper:
        def get(self, filename, token):
            return client.get(f"/memes/{filename}/shared", params={"token": token})

        def legacy(self, filename="a.jpg", token="legacy-token", expires_at=NOW + datetime.timedelta(hours=1)):
            with Session(engine) as session:
                session.add(FileShareToken(filename=filename, token_hash=CHEAP.hash(token), created_by="u", expires_at=expires_at))
                session.commit()
            return token

        def rows(self):
            with Session(engine) as session:
                return session.exec(select(FileShareToken)).all()

    helper = Helper()
    helper.client = client
    return helper


async def _noop():
    return None


def test_a_created_link_works_without_any_hashing_on_use(shared, argon_calls):
    url = shared.client.get("/memes/a.jpg/share-link").json()["url"]
    token = url.split("token=")[1]
    argon_calls.clear()

    assert shared.get("a.jpg", token).status_code == 200
    assert shared.get("a.jpg", token).status_code == 200
    assert argon_calls == []
    assert shared.rows()[0].used_count == 2


def test_wrong_token_expired_token_and_other_file_are_refused_without_hashing(shared, argon_calls):
    token = shared.client.get("/memes/a.jpg/share-link").json()["url"].split("token=")[1]
    with Session(shared.client.app.state.engine) as session:
        row = session.exec(select(FileShareToken)).one()
        row.expires_at = NOW - datetime.timedelta(minutes=1)
        session.add(row)
        session.commit()
    argon_calls.clear()

    assert shared.get("a.jpg", "nope").status_code == 403
    assert shared.get("a.jpg", token).status_code == 403   # expired
    assert shared.get("b.jpg", token).status_code == 403
    assert argon_calls == []


def test_a_link_issued_before_digests_existed_works_and_is_upgraded(shared, argon_calls):
    token = shared.legacy()
    assert shared.rows()[0].token_digest is None

    assert shared.get("a.jpg", token).status_code == 200
    assert len(argon_calls) == 1
    assert shared.rows()[0].token_digest == auth.share_token_digest(token)

    argon_calls.clear()
    assert shared.get("a.jpg", token).status_code == 200
    assert argon_calls == []


def test_legacy_fallback_only_considers_unexpired_links_of_that_file(shared, argon_calls):
    shared.legacy("a.jpg", "x1")
    shared.legacy("b.jpg", "x2")
    shared.legacy("a.jpg", "x3", expires_at=NOW - datetime.timedelta(hours=1))

    assert shared.get("a.jpg", "unknown").status_code == 403
    assert len(argon_calls) == 1   # only x1


def test_a_digest_match_does_not_authorise_a_different_file(shared):
    token = shared.client.get("/memes/a.jpg/share-link").json()["url"].split("token=")[1]

    assert shared.get("other.jpg", token).status_code == 403


def test_token_verification_runs_off_the_event_loop(shared, monkeypatch):
    seen = []

    def fake_verify(token, filename, engine):
        try:
            asyncio.get_running_loop()
            seen.append("on-loop")
        except RuntimeError:
            seen.append("worker-thread")
        return True

    monkeypatch.setattr(sharing, "verify_share_token_db", fake_verify)

    assert shared.get("a.jpg", "anything").status_code == 200
    assert seen == ["worker-thread"]
