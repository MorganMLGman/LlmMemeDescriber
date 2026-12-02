"""Share links: found by digest without hashing; pre-digest links still work once and are upgraded."""
import asyncio
import datetime

import pytest
from argon2 import PasswordHasher
from sqlmodel import Session, select

from llm_memedescriber import auth
from llm_memedescriber.models import FileShareToken, Meme
from llm_memedescriber.routes import sharing
from tests._helpers import make_meme, meme_id

NOW = datetime.datetime.now(datetime.timezone.utc)
CHEAP = PasswordHasher(time_cost=1, memory_cost=8, parallelism=1)
NAMES = ("a.jpg", "b.jpg", "other.jpg")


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
def shared(app_client, monkeypatch, store):
    """A client (public mode) with memes a/b/other.jpg stored as `abc`, plus helpers to create links."""
    client = app_client()
    engine = client.app.state.engine
    with Session(engine) as session:
        for name in NAMES:
            meme = make_meme(name, content_type="image/jpeg", size=3)
            store.put(meme.storage_key, b"abc")
            session.add(meme)
        session.commit()
    client.app.state.app_instance = type("A", (), {"store": store})()
    monkeypatch.setattr("asyncio.sleep", lambda *_: _noop())   # the 2 s brute-force delay is not under test

    class Helper:
        def get(self, filename, token):
            return client.get(f"/memes/{meme_id(filename)}/shared", params={"token": token})

        def link(self, filename):
            return client.get(f"/memes/{meme_id(filename)}/share-link").json()["url"].split("token=")[1]

        def legacy(self, filename="a.jpg", token="legacy-token", expires_at=NOW + datetime.timedelta(hours=1)):
            with Session(engine) as session:
                session.add(FileShareToken(meme_id=meme_id(filename), token_hash=CHEAP.hash(token), created_by="u", expires_at=expires_at))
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
    token = shared.link("a.jpg")
    argon_calls.clear()

    first = shared.get("a.jpg", token)
    assert first.status_code == 200 and first.content == b"abc"
    assert shared.get("a.jpg", token).status_code == 200
    assert argon_calls == []
    assert shared.rows()[0].used_count == 2


def test_wrong_token_expired_token_and_other_file_are_refused_without_hashing(shared, argon_calls):
    token = shared.link("a.jpg")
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
    token = shared.link("a.jpg")

    assert shared.get("other.jpg", token).status_code == 403


def test_a_share_link_for_a_missing_meme_is_a_404(shared):
    assert shared.client.get(f"/memes/{meme_id('ghost.jpg')}/share-link").status_code == 404
    assert shared.rows() == []


def test_a_valid_link_whose_file_vanished_from_the_store_is_a_404(shared, store):
    token = shared.link("a.jpg")
    store.delete(make_meme("a.jpg").storage_key)

    assert shared.get("a.jpg", token).status_code == 404


def test_deleting_a_meme_deletes_its_share_tokens(shared):
    shared.link("a.jpg")
    shared.link("a.jpg")
    survivor = shared.link("b.jpg")

    with Session(shared.client.app.state.engine) as session:
        session.delete(session.get(Meme, meme_id("a.jpg")))
        session.commit()

    assert [row.meme_id for row in shared.rows()] == [meme_id("b.jpg")]
    assert shared.get("b.jpg", survivor).status_code == 200


def test_token_verification_runs_off_the_event_loop(shared, monkeypatch):
    seen = []

    def fake_verify(token, meme_id, engine):
        try:
            asyncio.get_running_loop()
            seen.append("on-loop")
        except RuntimeError:
            seen.append("worker-thread")
        return True

    monkeypatch.setattr(sharing, "verify_share_token_db", fake_verify)

    assert shared.get("a.jpg", "anything").status_code == 200
    assert seen == ["worker-thread"]
