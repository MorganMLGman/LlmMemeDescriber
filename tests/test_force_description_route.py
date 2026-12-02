"""POST /memes/{meme_id}/force-description."""
from types import SimpleNamespace

from sqlmodel import Session, select

from llm_memedescriber.models import AuditLog, Meme
from tests._helpers import make_meme, meme_id

DESCRIPTION = {"kategoria": "k", "opis": "o", "keywordy": "a", "tekst": "t"}


def _client_with_meme(app_client, generate, **fields):
    client = app_client()
    with Session(client.app.state.engine) as session:
        session.add(make_meme("a.png", **fields))
        session.commit()
    client.app.state.app_instance = SimpleNamespace(generate_description=generate)
    return client


def test_rate_limited_force_does_not_use_up_an_attempt(app_client):
    engine_holder = {}

    def rate_limited(mid):
        # What App.generate_description does on a 429: record it without counting an attempt.
        with Session(engine_holder["engine"]) as session:
            meme = session.get(Meme, mid)
            meme.last_error = "rate_limited"
            session.add(meme)
            session.commit()
        return {"rate_limited": True}

    client = _client_with_meme(app_client, rate_limited, status="pending", attempts=2)
    engine_holder["engine"] = client.app.state.engine

    response = client.post(f"/memes/{meme_id('a.png')}/force-description")

    assert response.status_code == 429
    with Session(client.app.state.engine) as session:
        meme = session.exec(select(Meme)).one()
    assert (meme.attempts, meme.last_error) == (0, "rate_limited")   # reset by the force, not re-incremented


def test_force_resets_the_row_and_describes_it_by_id(app_client):
    calls = []

    def describe(mid):
        calls.append(mid)
        return DESCRIPTION

    client = _client_with_meme(app_client, describe, status="unsupported", attempts=7, last_error="boom")

    response = client.post(f"/memes/{meme_id('a.png')}/force-description")

    assert response.status_code == 200
    assert calls == [meme_id("a.png")]
    body = response.json()
    assert (body["id"], body["status"], body["attempts"], body["description"]) == (meme_id("a.png"), "filled", 0, "o")
    with Session(client.app.state.engine) as session:
        entry = session.exec(select(AuditLog).where(AuditLog.action == "FORCE_DESCRIPTION_GENERATION")).one()
    assert entry.resource == meme_id("a.png")


def test_failed_description_leaves_the_meme_pending(app_client):
    client = _client_with_meme(app_client, lambda mid: {}, status="failed", attempts=5)

    response = client.post(f"/memes/{meme_id('a.png')}/force-description")

    assert response.status_code == 200 and response.json()["force_generation_attempted"] is True
    assert (response.json()["status"], response.json()["attempts"]) == ("pending", 0)


def test_a_crashing_generation_is_a_500_with_the_reason(app_client):
    def explode(mid):
        raise RuntimeError("model down")

    client = _client_with_meme(app_client, explode)

    response = client.post(f"/memes/{meme_id('a.png')}/force-description")

    assert response.status_code == 500 and "model down" in response.json()["detail"]


def test_force_on_a_missing_meme_is_a_404_without_describing(app_client):
    calls = []
    client = _client_with_meme(app_client, lambda mid: calls.append(mid) or {})

    assert client.post(f"/memes/{meme_id('nothere.png')}/force-description").status_code == 404
    assert calls == []


def test_force_with_an_id_that_is_not_a_hash_is_a_404(app_client):
    calls = []
    client = _client_with_meme(app_client, lambda mid: calls.append(mid) or {})

    assert client.post("/memes/a.png/force-description").status_code == 404
    assert calls == []


def test_force_before_the_app_is_ready_is_a_503(app_client):
    client = app_client()
    client.app.state.app_instance = None
    with Session(client.app.state.engine) as session:
        session.add(make_meme("a.png", status="failed", attempts=3))
        session.commit()

    assert client.post(f"/memes/{meme_id('a.png')}/force-description").status_code == 503
    with Session(client.app.state.engine) as session:
        assert session.exec(select(Meme)).one().attempts == 3   # a refused request leaves the row alone
