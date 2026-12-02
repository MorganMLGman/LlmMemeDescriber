"""POST /memes/{filename}/force-description."""
from types import SimpleNamespace

from sqlmodel import Session, select

from llm_memedescriber.models import AuditLog, Meme


def test_rate_limited_force_does_not_use_up_an_attempt(app_client):
    client = app_client()
    with Session(client.app.state.engine) as session:
        session.add(Meme(filename="a.png", status="pending", attempts=2))
        session.commit()
    client.app.state.app_instance = SimpleNamespace(generate_description=lambda name: {"rate_limited": True})

    response = client.post("/memes/a.png/force-description")

    assert response.status_code == 429
    with Session(client.app.state.engine) as session:
        meme = session.exec(select(Meme)).one()
    assert (meme.attempts, meme.last_error) == (0, "rate_limited")   # reset by the force, not re-incremented


def _mkv_client(app_client, converted):
    client = app_client()
    with Session(client.app.state.engine) as session:
        session.add(Meme(filename="clip.mkv", status="unsupported", attempts=7, last_error="Unsupported MIME type"))
        session.commit()
    calls = []

    def transcode(name):
        calls.append(("transcode", name))
        if not converted["success"]:
            return converted
        with Session(client.app.state.engine) as session:   # what the worker does: the row becomes the .mp4
            meme = session.exec(select(Meme).where(Meme.filename == name)).one()
            meme.filename, meme.status, meme.attempts = converted["new_filename"], "pending", 0
            session.add(meme)
            session.commit()
        return converted

    def describe(name):
        calls.append(("describe", name))
        return {"kategoria": "k", "opis": "o", "keywordy": "a", "tekst": "t"}

    client.app.state.app_instance = SimpleNamespace(transcode_mkv_exclusively=transcode, generate_description=describe)
    return client, calls


def test_force_on_an_mkv_converts_it_first_and_describes_the_mp4(app_client):
    client, calls = _mkv_client(app_client, {"success": True, "new_filename": "clip.mp4"})

    response = client.post("/memes/clip.mkv/force-description")

    assert response.status_code == 200
    assert calls == [("transcode", "clip.mkv"), ("describe", "clip.mp4")]
    assert response.json()["filename"] == "clip.mp4" and response.json()["status"] == "filled"


def test_force_on_an_mkv_reports_a_failed_conversion_and_does_not_describe(app_client):
    client, calls = _mkv_client(app_client, {"success": False, "error": "ffmpeg failed"})

    response = client.post("/memes/clip.mkv/force-description")

    assert response.status_code == 500 and "ffmpeg failed" in response.json()["detail"]
    assert calls == [("transcode", "clip.mkv")]


def test_force_on_an_mkv_is_refused_while_a_sync_is_running(app_client):
    client, calls = _mkv_client(app_client, {"success": False, "busy": True, "error": "A sync is in progress"})

    response = client.post("/memes/clip.mkv/force-description")

    assert response.status_code == 409
    assert calls == [("transcode", "clip.mkv")]
    with Session(client.app.state.engine) as session:   # a refused request must not touch the row or the audit log
        meme = session.exec(select(Meme)).one()
        assert (meme.filename, meme.status, meme.attempts, meme.last_error) == ("clip.mkv", "unsupported", 7, "Unsupported MIME type")
        assert session.exec(select(AuditLog)).all() == []


def test_rate_limited_after_conversion_is_recorded_on_the_mp4_row(app_client):
    client, calls = _mkv_client(app_client, {"success": True, "new_filename": "clip.mp4"})
    client.app.state.app_instance.generate_description = lambda name: calls.append(("describe", name)) or {"rate_limited": True}

    response = client.post("/memes/clip.mkv/force-description")

    assert response.status_code == 429
    with Session(client.app.state.engine) as session:
        meme = session.exec(select(Meme)).one()
    assert (meme.filename, meme.last_error, meme.attempts) == ("clip.mp4", "rate_limited", 0)


def test_failed_description_after_conversion_leaves_the_mp4_pending(app_client):
    client, calls = _mkv_client(app_client, {"success": True, "new_filename": "clip.mp4"})
    client.app.state.app_instance.generate_description = lambda name: calls.append(("describe", name)) or {}

    response = client.post("/memes/clip.mkv/force-description")

    assert response.status_code == 200 and response.json()["force_generation_attempted"] is True
    assert response.json()["filename"] == "clip.mp4" and response.json()["status"] == "pending"


def test_force_on_an_mkv_whose_mp4_already_exists_resets_the_surviving_row(app_client):
    client, calls = _mkv_client(app_client, {"success": True, "new_filename": "clip.mp4"})
    with Session(client.app.state.engine) as session:   # the worker's existing_mp4 branch: the mkv row is dropped, the mp4 row stays
        session.add(Meme(filename="clip.mp4", status="unsupported", attempts=9, last_error="old"))
        session.commit()

    def transcode(name):
        calls.append(("transcode", name))
        with Session(client.app.state.engine) as session:
            session.delete(session.exec(select(Meme).where(Meme.filename == name)).one())
            session.commit()
        return {"success": True, "new_filename": "clip.mp4"}

    client.app.state.app_instance.transcode_mkv_exclusively = transcode
    client.app.state.app_instance.generate_description = lambda name: calls.append(("describe", name)) or {"rate_limited": True}

    assert client.post("/memes/clip.mkv/force-description").status_code == 429

    with Session(client.app.state.engine) as session:
        meme = session.exec(select(Meme)).one()
    assert (meme.filename, meme.status, meme.attempts) == ("clip.mp4", "pending", 0)   # was unsupported / 9


def test_force_audit_records_the_conversion(app_client):
    client, _ = _mkv_client(app_client, {"success": True, "new_filename": "clip.mp4"})

    client.post("/memes/clip.mkv/force-description")

    with Session(client.app.state.engine) as session:
        entry = session.exec(select(AuditLog).where(AuditLog.action == "FORCE_DESCRIPTION_GENERATION")).one()
    assert (entry.resource, entry.details) == ("clip.mp4", '{"converted_from": "clip.mkv"}')


def test_force_on_a_missing_mkv_is_a_404_without_converting(app_client):
    client, calls = _mkv_client(app_client, {"success": True, "new_filename": "x.mp4"})

    assert client.post("/memes/nothere.mkv/force-description").status_code == 404
    assert calls == []
