"""Edge cases of the meme routes: pagination, search, upload limits, error mapping and the auth/CSRF gate."""
from types import SimpleNamespace

import pytest
from sqlalchemy.exc import OperationalError
from sqlmodel import Session

from llm_memedescriber import search
from llm_memedescriber.auth import get_password_hasher
from llm_memedescriber.ingest import ingest
from llm_memedescriber.models import Meme, BasicAuthUser
from llm_memedescriber.object_store import StorageError
from llm_memedescriber.routes import memes
from tests._helpers import RecordingStore, make_image, make_meme, meme_id

NO_SUCH_ID = "0" * 64


@pytest.fixture(autouse=True)
def index_dir(tmp_path, monkeypatch):
    monkeypatch.setattr(search, "INDEX_DIR", str(tmp_path / "index"))


@pytest.fixture
def library(app_client, tmp_path):
    """(client, add, store): `add(name, seed)` ingests a noise image and returns its id."""
    store = RecordingStore(str(tmp_path / "media"))
    client = app_client()
    client.app.state.app_instance = SimpleNamespace(store=store)

    def add(name, seed):
        return ingest(client.app.state.engine, store, make_image(seed), name).meme_id
    return client, add, store


def upload(client, *named):
    return client.post("/memes", files=[("files", (name, data)) for name, data in named])


def storage_key(client, mid):
    with Session(client.app.state.engine) as session:
        return session.get(Meme, mid).storage_key


# ---- listing ----

def test_list_limit_and_offset_boundaries(library):
    client, add, _ = library
    for i in range(3):
        add(f"{i}.png", i)

    assert client.get("/memes?limit=0").json() == []
    assert len(client.get("/memes?limit=3").json()) == 3
    assert len(client.get("/memes?limit=4").json()) == 3
    assert len(client.get("/memes?limit=100000").json()) == 3
    assert len(client.get("/memes?limit=2&offset=2").json()) == 1
    assert client.get("/memes?offset=3").json() == []


@pytest.mark.parametrize("query", ["limit=-1", "offset=-1"])
def test_a_negative_limit_or_offset_is_rejected_not_passed_to_the_database(library, query):
    client, _, _ = library

    assert client.get(f"/memes?{query}").status_code == 422


@pytest.mark.parametrize("query", ["limit=abc", "offset=abc", "limit=1.5"])
def test_list_nonsense_pagination_is_422(library, query):
    client, _, _ = library

    assert client.get(f"/memes?{query}").status_code == 422


def test_list_filters_by_status(library):
    client, add, _ = library
    filled = add("a.png", 1)
    add("b.png", 2)
    with Session(client.app.state.engine) as session:
        session.get(Meme, filled).status = "filled"
        session.commit()

    assert [m["id"] for m in client.get("/memes?status=filled").json()] == [filled]
    assert len(client.get("/memes?status=pending").json()) == 1


# ---- search ----

@pytest.mark.parametrize("query", ["", "a"])
def test_search_with_a_missing_or_too_short_query_returns_nothing(library, query):
    client, add, _ = library
    client.patch(f"/memes/{add('a.png', 1)}", json={"description": "grumpy cat"})

    assert client.get("/memes/search/by-keywords", params={"q": query}).json() == []


def test_search_pages_through_the_hits(library):
    client, add, _ = library
    ids = {add(f"{i}.png", i) for i in range(3)}
    for mid in ids:
        client.patch(f"/memes/{mid}", json={"description": "grumpy cat"})
    path = "/memes/search/by-keywords?q=grumpy"

    everything = [hit["id"] for hit in client.get(path + "&limit=10").json()]
    first_page = [hit["id"] for hit in client.get(path + "&limit=2").json()]
    second_page = [hit["id"] for hit in client.get(path + "&limit=2&offset=2").json()]

    assert set(everything) == ids and len(everything) == 3
    assert first_page + second_page == everything
    assert client.get(path + "&limit=10&offset=3").json() == []
    assert client.get(path + "&limit=10&offset=99").json() == []


# ---- upload ----

def test_uploaded_names_that_cannot_be_sanitised_are_rejected(library):
    client, _, store = library

    results = upload(client, ("...", make_image(1)), ("a" * 300 + ".png", make_image(2))).json()["results"]

    assert [r["status"] for r in results] == ["rejected", "rejected"]
    assert all("Invalid filename" in r["error"] for r in results)
    assert list(store.list()) == []


def test_an_empty_file_with_an_image_name_is_rejected(library):
    client, _, _ = library

    [result] = upload(client, ("empty.png", b"")).json()["results"]

    assert result["status"] == "rejected"
    assert client.get("/memes").json() == []


def test_the_file_count_limit_is_inclusive(library, monkeypatch):
    client, _, _ = library
    monkeypatch.setattr(memes, "MAX_UPLOAD_FILES", 2)

    at_limit = upload(client, ("a.png", make_image(1)), ("b.png", make_image(2)))
    over_limit = upload(client, ("c.png", make_image(3)), ("d.png", make_image(4)), ("e.png", make_image(5)))

    assert at_limit.status_code == 200 and len(at_limit.json()["results"]) == 2
    assert over_limit.status_code == 413
    assert len(client.get("/memes").json()) == 2


def test_a_file_exactly_at_the_byte_limit_is_accepted_and_one_byte_more_is_not(app_client, tmp_path):
    data = make_image(1)
    client = app_client(MAX_UPLOAD_BYTES=len(data))
    client.app.state.app_instance = SimpleNamespace(store=RecordingStore(str(tmp_path / "media")))

    at_limit = upload(client, ("a.png", data)).json()["results"][0]
    over_limit = upload(client, ("b.png", data + b"\0")).json()["results"][0]

    assert (at_limit["status"], over_limit["status"]) == ("created", "rejected")
    assert "too large" in over_limit["error"]


def test_an_mkv_upload_that_cannot_be_queued_is_reported_as_failed(library, monkeypatch):
    client, _, store = library

    def failing_put(key, data, content_type=None):
        raise StorageError("S3 503")
    monkeypatch.setattr(store, "put", failing_put)

    [result] = upload(client, ("clip.mkv", b"matroska")).json()["results"]

    assert result["status"] == "failed" and "try again" in result["error"]


# ---- force-description ----

def test_force_description_for_a_meme_deleted_meanwhile_is_a_404(library):
    client, add, _ = library
    mid = add("a.png", 1)
    engine = client.app.state.engine

    def describe_then_lose_the_row(meme_id_):
        with Session(engine) as session:
            session.delete(session.get(Meme, meme_id_))
            session.commit()
        return {"opis": "o"}
    client.app.state.app_instance = SimpleNamespace(generate_description=describe_then_lose_the_row)

    assert client.post(f"/memes/{mid}/force-description").status_code == 404


def test_a_failure_while_saving_the_forced_description_is_a_500_that_leaves_the_row_pending(library, monkeypatch):
    client, add, _ = library
    mid = add("a.png", 1)
    client.app.state.app_instance = SimpleNamespace(generate_description=lambda _: {"opis": "o"})

    def failing_apply(self, desc):
        raise OperationalError("UPDATE", {}, Exception("connection lost"))
    monkeypatch.setattr(Meme, "apply_description", failing_apply)

    response = client.post(f"/memes/{mid}/force-description")

    assert response.status_code == 500 and "Failed to save description" in response.json()["detail"]
    with Session(client.app.state.engine) as session:
        assert session.get(Meme, mid).status == "pending"


# ---- patch ----

@pytest.mark.parametrize("field, limit", [("category", 100), ("keywords", 500), ("description", 2000)])
def test_patch_accepts_a_value_at_the_length_limit_and_rejects_one_more(library, field, limit):
    client, add, _ = library
    mid = add("a.png", 1)

    assert client.patch(f"/memes/{mid}", json={field: "x" * limit}).status_code == 200
    assert client.patch(f"/memes/{mid}", json={field: "x" * (limit + 1)}).status_code == 422
    assert client.get(f"/memes/{mid}").json()[field] == "x" * limit


@pytest.mark.parametrize("body", [{"category": 5}, {"keywords": ["a", "b"]}, [], "text"])
def test_patch_with_a_wrong_payload_type_is_422_and_changes_nothing(library, body):
    client, add, _ = library
    mid = add("a.png", 1)

    assert client.patch(f"/memes/{mid}", json=body).status_code == 422
    assert client.get(f"/memes/{mid}").json()["category"] is None


def test_patch_with_nulls_or_nothing_leaves_the_metadata_alone(library):
    client, add, _ = library
    mid = add("a.png", 1)
    client.patch(f"/memes/{mid}", json={"category": "animals"})

    assert client.patch(f"/memes/{mid}", json={"category": None}).json()["category"] == "animals"
    assert client.patch(f"/memes/{mid}", json={}).json()["category"] == "animals"


def test_patch_with_a_malformed_id_is_404(library):
    client, _, _ = library

    assert client.patch("/memes/cat.png", json={"category": "x"}).status_code == 404


# ---- delete ----

def test_a_database_failure_on_delete_is_a_500_naming_the_database(library, monkeypatch):
    client, add, _ = library
    mid = add("a.png", 1)

    def failing_delete(engine, store, meme_id_):
        raise OperationalError("DELETE", {}, Exception("connection lost"))
    monkeypatch.setattr(memes, "delete_meme", failing_delete)

    response = client.delete(f"/memes/{mid}")

    assert response.status_code == 500 and "database" in response.json()["detail"]
    assert client.get(f"/memes/{mid}").status_code == 200


def test_deleting_with_a_malformed_id_touches_nothing(library):
    client, add, store = library
    mid = add("a.png", 1)

    assert client.delete("/memes/cat.png").status_code == 404
    assert store.deleted == [] and client.get(f"/memes/{mid}").status_code == 200


# ---- preview ----

class BrokenStore(RecordingStore):
    """A store whose reads fail with the given error."""

    def __init__(self, root, error):
        super().__init__(root)
        self.error = error

    def get(self, key):
        raise self.error


@pytest.mark.parametrize("error", [StorageError("S3 503"), OSError("disk gone")])
def test_a_storage_error_while_making_a_preview_is_a_503(library, tmp_path, error):
    client, add, _ = library
    mid = add("a.png", 1)
    client.app.state.app_instance = SimpleNamespace(store=BrokenStore(str(tmp_path / "media"), error))

    response = client.get(f"/memes/{mid}/preview")

    assert response.status_code == 503 and response.json()["detail"] == "Storage error"


def test_an_unexpected_error_while_making_a_preview_is_a_503(library, monkeypatch):
    client, add, _ = library
    mid = add("a.png", 1)

    def broken(store, meme, size):
        raise ValueError("bug")
    monkeypatch.setattr(memes, "get_preview", broken)

    response = client.get(f"/memes/{mid}/preview")

    assert response.status_code == 503 and response.json()["detail"] == "Preview generation failed"


def test_a_file_that_is_not_an_image_is_a_generation_failure_not_a_storage_error(library):
    client, _, store = library
    meme = make_meme("a.png")
    mid = meme.id
    store.put(meme.storage_key, b"not an image")
    with Session(client.app.state.engine) as session:
        session.add(meme)
        session.commit()

    response = client.get(f"/memes/{mid}/preview")

    assert response.status_code == 503 and response.json()["detail"] == "Preview generation failed"
    assert [o.key for o in store.list("previews/")] == []


@pytest.mark.parametrize("size, status", [(1, 200), (10000, 200), (10001, 422), (0, 422), (-5, 422)])
def test_preview_size_boundaries(library, size, status):
    client, add, _ = library
    mid = add("a.png", 1)

    assert client.get(f"/memes/{mid}/preview?size={size}").status_code == status


def test_a_preview_of_an_unknown_meme_is_404_even_without_a_store(app_client):
    client = app_client()
    client.app.state.app_instance = SimpleNamespace(store=None)

    assert client.get(f"/memes/{NO_SUCH_ID}/preview").status_code == 404


def test_upload_before_the_worker_is_ready_is_503(app_client):
    client = app_client()
    client.app.state.app_instance = None

    assert upload(client, ("a.png", make_image(1))).status_code == 503


# ---- auth and CSRF gate on every route of this group ----

ID = meme_id("a.jpg")
OTHER = meme_id("b.jpg")
# (method, path, json body) of every state-changing route in memes, dedup, sharing and system.
STATE_CHANGING = [
    ("POST", "/memes", None),
    ("POST", f"/memes/{ID}/force-description", None),
    ("PATCH", f"/memes/{ID}", {"category": "x"}),
    ("DELETE", f"/memes/{ID}", None),
    ("POST", f"/memes/{ID}/recalculate-phash", None),
    ("POST", f"/memes/{ID}/mark-not-duplicate", None),
    ("POST", "/memes/merge-duplicates", {"primary_id": ID, "duplicate_ids": [OTHER]}),
    ("POST", "/memes/duplicates/delete-group", {"primary_id": ID, "duplicate_ids": [OTHER]}),
    ("POST", "/memes/deduplication/analyze", None),
    ("POST", "/duplicates/pairs", {"meme_a": ID, "meme_b": OTHER}),
    ("DELETE", "/duplicates/pairs", {"meme_a": ID, "meme_b": OTHER}),
    ("DELETE", "/api/share-tokens/1", None),
    ("POST", "/api/prompt", {"prompt": "p"}),
    ("POST", "/sync", None),
]
READ_ONLY = [
    "/memes", "/memes/search/by-keywords?q=cat", f"/memes/{ID}", f"/memes/{ID}/preview", f"/memes/{ID}/download",
    f"/memes/{ID}/duplicates", f"/memes/{ID}/share-link", "/memes/phash-status", "/memes/duplicates-by-group",
    "/duplicates/pairs", "/sync/status", "/api/stats", "/api/prompt", "/api/pending-memes", "/api/share-tokens",
]


@pytest.fixture
def secured(app_client):
    """A client in Basic Auth mode with the user bob, not logged in (the worker is not started)."""
    client = app_client(PUBLIC_MODE="false", BASIC_AUTH="true", JWT_SECRET="j" * 40, CSRF_SECRET="c" * 40)
    client.app.state.app_instance = None
    with Session(client.app.state.engine) as session:
        session.add(BasicAuthUser(username="bob", password_hash=get_password_hasher().hash("pw")))
        session.commit()
    return client


def log_in(client):
    assert client.post("/auth/basic-login", json={"username": "bob", "password": "pw"}).status_code == 200
    return client.get("/api/csrf-token").json()["csrf_token"]


def send(client, method, path, body, **kwargs):
    if path == "/memes":
        return client.request(method, path, files=[("files", ("a.png", make_image(1)))], **kwargs)
    return client.request(method, path, json=body, **kwargs)


@pytest.mark.parametrize("method, path, body", STATE_CHANGING)
def test_state_changing_routes_need_a_login(secured, method, path, body):
    assert send(secured, method, path, body).status_code == 401


@pytest.mark.parametrize("method, path, body", STATE_CHANGING)
def test_state_changing_routes_reject_a_cookie_login_without_the_csrf_token(secured, method, path, body):
    token = log_in(secured)

    without = send(secured, method, path, body)
    wrong = send(secured, method, path, body, headers={"X-CSRF-Token": "0" * 64})
    right = send(secured, method, path, body, headers={"X-CSRF-Token": token})

    assert (without.status_code, wrong.status_code) == (403, 403)
    assert right.status_code not in (401, 403)


@pytest.mark.parametrize("path", READ_ONLY)
def test_read_routes_need_a_login(secured, path):
    assert secured.get(path).status_code == 401


def test_health_and_the_token_gated_share_download_need_no_login(secured, monkeypatch):
    async def no_delay(*_):
        return None
    monkeypatch.setattr("asyncio.sleep", no_delay)  # the brute-force delay is not under test

    assert secured.get("/health").json()["status"] == "ok"
    # Reaches the token check (403), not the login gate (401).
    assert secured.get(f"/memes/{ID}/shared", params={"token": "nope"}).status_code == 403
