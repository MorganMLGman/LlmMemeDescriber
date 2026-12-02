"""Health, sync, stats, prompt and pending-memes endpoints."""
from types import SimpleNamespace

import pytest
from sqlalchemy.exc import OperationalError
from sqlmodel import Session, select

from llm_memedescriber import prompt
from llm_memedescriber.models import AuditLog, Meme
from llm_memedescriber.routes import system
from tests._helpers import make_meme


JSON = {"Accept": "application/json"}  # /sync is not an API path: browsers get the HTML error page


def db_error():
    return OperationalError("SELECT", {}, Exception("connection lost"))


def audit_actions(client):
    with Session(client.app.state.engine) as session:
        return [a.action for a in session.exec(select(AuditLog)).all()]


def add_memes(client, **statuses):
    with Session(client.app.state.engine) as session:
        for name, status in statuses.items():
            session.add(make_meme(f"{name}.png", status=status))
        session.commit()


# ---- health ----

def test_health_answers_without_a_worker_and_without_a_login(app_client):
    client = app_client(PUBLIC_MODE="false", BASIC_AUTH="true", JWT_SECRET="j" * 40, CSRF_SECRET="c" * 40)

    response = client.get("/health")

    assert response.status_code == 200 and response.json() == {"status": "ok", "message": "App is running"}


# ---- sync ----

def test_a_manual_sync_runs_one_cycle_and_returns_its_result_and_is_audited(app_client):
    client = app_client()
    calls = []
    client.app.state.app_instance = SimpleNamespace(
        sync_and_process=lambda: calls.append(1) or {"added": 2, "removed": 0})

    response = client.post("/sync")

    assert response.json() == {"status": "completed", "message": "Sync completed", "result": {"added": 2, "removed": 0}}
    assert calls == [1] and audit_actions(client) == ["MANUAL_SYNC"]


def test_a_manual_sync_that_fails_is_a_500_with_the_reason(app_client):
    client = app_client()

    def failing():
        raise OSError("storage gone")
    client.app.state.app_instance = SimpleNamespace(sync_and_process=failing)

    response = client.post("/sync", headers=JSON)

    assert response.status_code == 500 and "storage gone" in response.json()["detail"]


def test_a_manual_sync_before_the_worker_is_ready_is_refused_and_not_audited(app_client):
    client = app_client()
    client.app.state.app_instance = None

    response = client.post("/sync", headers=JSON)

    assert response.status_code == 503 and response.json()["detail"] == "Application not fully initialized"
    assert audit_actions(client) == []


def test_a_manual_sync_is_rate_limited_to_five_a_minute(app_client):
    client = app_client()
    client.app.state.app_instance = SimpleNamespace(sync_and_process=lambda: {})

    statuses = [client.post("/sync").status_code for _ in range(6)]

    assert statuses == [200] * 5 + [429]


# ---- sync status ----

def test_sync_status_before_the_worker_is_ready_is_idle(app_client):
    client = app_client()
    client.app.state.app_instance = None

    assert client.get("/sync/status").json() == {"operation": None, "progress": {}}


def test_sync_status_reports_the_current_operation_and_its_progress(app_client):
    client = app_client()
    status = {"operation": "transcoding", "progress": {"done": 1, "total": 3}}
    client.app.state.app_instance = SimpleNamespace(get_operation_status=lambda: status)

    assert client.get("/sync/status").json() == status


def test_sync_status_defaults_missing_keys(app_client):
    client = app_client()
    client.app.state.app_instance = SimpleNamespace(get_operation_status=lambda: {})

    assert client.get("/sync/status").json() == {"operation": None, "progress": {}}


def test_sync_status_stays_a_200_when_the_worker_cannot_say(app_client):
    client = app_client()

    def broken():
        raise RuntimeError("worker lock poisoned")
    client.app.state.app_instance = SimpleNamespace(get_operation_status=broken)

    response = client.get("/sync/status")

    assert response.status_code == 200
    assert response.json() == {"operation": None, "progress": {}, "error": "worker lock poisoned"}


def test_sync_status_is_rate_limited_to_twenty_a_minute(app_client):
    client = app_client()

    statuses = [client.get("/sync/status").status_code for _ in range(21)]

    assert statuses == [200] * 20 + [429]


# ---- stats ----

def test_stats_of_an_empty_library_are_zero(app_client):
    client = app_client()

    assert client.get("/api/stats").json() == {
        "total": 0, "filled": 0, "pending": 0, "failed": 0, "unsupported": 0, "completion_percent": 0,
        "max_generation_attempts": 3}


def test_stats_count_each_status_and_report_the_attempt_cap(app_client):
    client = app_client(MAX_GENERATION_ATTEMPTS=7)
    add_memes(client, a="filled", b="filled", c="pending", d="failed", e="unsupported")

    body = client.get("/api/stats").json()

    assert body == {"total": 5, "filled": 2, "pending": 1, "failed": 1, "unsupported": 1,
                    "completion_percent": 40.0, "max_generation_attempts": 7}


def test_a_database_error_while_counting_is_a_500(app_client, monkeypatch):
    client = app_client()

    def failing(session):
        raise db_error()
    monkeypatch.setattr(system, "get_stats", failing)

    response = client.get("/api/stats")

    assert response.status_code == 500 and response.json()["detail"] == "Stats failed"


# ---- prompt ----

def test_an_unreadable_prompt_is_a_500(app_client, monkeypatch):
    client = app_client()

    def failing(engine):
        raise OSError("PROMPT.txt unreadable")
    monkeypatch.setattr(system, "load_prompt", failing)

    assert client.get("/api/prompt").status_code == 500


def test_a_failure_while_saving_the_prompt_is_a_500_and_is_not_audited(app_client, monkeypatch):
    client = app_client()

    def failing(engine, text):
        raise db_error()
    monkeypatch.setattr(system, "save_custom_prompt", failing)

    response = client.post("/api/prompt", json={"prompt": "new"})

    assert response.status_code == 500 and response.json()["detail"] == "Failed to save prompt"
    assert audit_actions(client) == []


def test_saving_the_prompt_is_audited_with_its_length_and_keeps_the_text_as_sent(app_client):
    client = app_client()
    text = "  line one\nline two  "

    assert client.post("/api/prompt", json={"prompt": text}).status_code == 200

    assert prompt.load_prompt(client.app.state.engine) == (text, "custom")
    with Session(client.app.state.engine) as session:
        [entry] = session.exec(select(AuditLog).where(AuditLog.action == "UPDATE_PROMPT")).all()
    assert str(len(text)) in str(entry.details)


def test_saving_the_prompt_twice_overwrites_it(app_client):
    client = app_client()

    client.post("/api/prompt", json={"prompt": "first"})
    client.post("/api/prompt", json={"prompt": "second"})

    assert client.get("/api/prompt").json() == {"prompt": "second", "source": "custom"}


@pytest.mark.parametrize("body", [[], "text", 5, None])
def test_a_prompt_body_that_is_not_an_object_is_422(app_client, body):
    client = app_client()

    assert client.post("/api/prompt", json=body).status_code == 422
    assert client.get("/api/prompt").json()["source"] == "default"


def test_a_prompt_that_is_not_json_is_422(app_client):
    client = app_client()

    response = client.post("/api/prompt", content=b"not json", headers={"Content-Type": "application/json"})

    assert response.status_code == 422


def test_saving_the_prompt_is_rate_limited_to_ten_a_minute(app_client):
    client = app_client()

    statuses = [client.post("/api/prompt", json={"prompt": "p"}).status_code for _ in range(11)]

    assert statuses == [200] * 10 + [429]


# ---- pending memes ----

def test_pending_memes_lists_only_the_pending_ones(app_client):
    client = app_client()
    add_memes(client, waiting="pending", done="filled", broken="failed")

    body = client.get("/api/pending-memes").json()

    assert [m["filename"] for m in body] == ["waiting.png"]
    assert body[0]["status"] == "pending"


def test_pending_memes_of_an_empty_library_is_empty(app_client):
    assert app_client().get("/api/pending-memes").json() == []


def test_a_database_error_while_listing_pending_memes_is_a_500(app_client, monkeypatch):
    client = app_client()

    def failing(engine):
        raise db_error()
    monkeypatch.setattr(system, "session_scope", failing)

    response = client.get("/api/pending-memes")

    assert response.status_code == 500 and "Failed to get pending memes" in response.json()["detail"]
