"""Share links and raw downloads: listing and revoking tokens, other users' tokens, store trouble."""
import datetime
from types import SimpleNamespace

import pytest
from sqlmodel import Session, select

from llm_memedescriber.auth import get_password_hasher
from llm_memedescriber.models import AuditLog, BasicAuthUser, FileShareToken, Meme
from llm_memedescriber.object_store import StorageError
from tests._helpers import RecordingStore, make_meme, meme_id

NOW = datetime.datetime.now(datetime.timezone.utc)


@pytest.fixture(autouse=True)
def no_brute_force_delay(monkeypatch):
    async def instantly(*_):
        return None
    monkeypatch.setattr("asyncio.sleep", instantly)


@pytest.fixture
def rig(app_client, store):
    """A public-mode client with a.jpg and b.jpg in the store (contents `abc`)."""
    client = app_client()
    with Session(client.app.state.engine) as session:
        for name in ("a.jpg", "b.jpg"):
            meme = make_meme(name, content_type="image/jpeg", size=3)
            store.put(meme.storage_key, b"abc")
            session.add(meme)
        session.commit()
    client.app.state.app_instance = SimpleNamespace(store=store)
    return client


def link(client, name):
    return client.get(f"/memes/{meme_id(name)}/share-link").json()["url"].split("token=")[1]


def token_rows(client):
    with Session(client.app.state.engine) as session:
        return session.exec(select(FileShareToken).order_by(FileShareToken.id)).all()


def add_token(client, name, created_by, created_at=NOW):
    with Session(client.app.state.engine) as session:
        row = FileShareToken(meme_id=meme_id(name), token_hash="x", token_digest=f"d-{created_by}-{name}-{created_at}",
                             created_by=created_by, created_at=created_at, expires_at=NOW + datetime.timedelta(hours=1))
        session.add(row)
        session.commit()
        return row.id


# ---- creating links ----

def test_every_link_is_a_new_token_valid_for_a_day(rig):
    first, second = link(rig, "a.jpg"), link(rig, "a.jpg")

    assert first != second and len(token_rows(rig)) == 2
    for row in token_rows(rig):
        assert datetime.timedelta(hours=23, minutes=59) < row.expires_at - row.created_at <= datetime.timedelta(hours=24)
    body = rig.get(f"/memes/{meme_id('a.jpg')}/share-link").json()
    assert body["expires_in"] == "24h" and body["url"].startswith(f"https://testserver/memes/{meme_id('a.jpg')}/shared?token=")


def test_a_share_link_for_a_malformed_id_is_404(rig):
    assert rig.get("/memes/a.jpg/share-link").status_code == 404
    assert token_rows(rig) == []


def test_share_links_are_rate_limited_to_ten_a_minute(rig):
    statuses = [rig.get(f"/memes/{meme_id('a.jpg')}/share-link").status_code for _ in range(11)]

    assert statuses == [200] * 10 + [429]


# ---- using links ----

def test_a_shared_download_without_a_store_is_503(rig):
    token = link(rig, "a.jpg")
    rig.app.state.app_instance = SimpleNamespace(store=None)

    assert rig.get(f"/memes/{meme_id('a.jpg')}/shared", params={"token": token}).status_code == 503


def test_a_shared_download_of_a_meme_without_the_token_parameter_is_422(rig):
    assert rig.get(f"/memes/{meme_id('a.jpg')}/shared").status_code == 422
    assert rig.get(f"/memes/{meme_id('a.jpg')}/shared", params={"token": ""}).status_code == 403


def test_a_shared_download_with_a_malformed_id_is_404_before_the_token_is_checked(rig):
    assert rig.get("/memes/a.jpg/shared", params={"token": "anything"}).status_code == 404


class FailingStream(RecordingStore):
    def stream(self, key, chunk_size=0):
        raise StorageError("S3 503")


def test_a_storage_error_while_streaming_is_503_for_downloads_and_shared_links(rig, tmp_path):
    token = link(rig, "a.jpg")
    rig.app.state.app_instance = SimpleNamespace(store=FailingStream(str(tmp_path / "media")))

    assert rig.get(f"/memes/{meme_id('a.jpg')}/download").status_code == 503
    assert rig.get(f"/memes/{meme_id('a.jpg')}/shared", params={"token": token}).status_code == 503


def test_the_files_vanishing_gives_404_for_a_download_but_keeps_the_link_listed(rig, store):
    token = link(rig, "a.jpg")
    store.delete(make_meme("a.jpg").storage_key)

    assert rig.get(f"/memes/{meme_id('a.jpg')}/download").status_code == 404
    assert rig.get(f"/memes/{meme_id('a.jpg')}/shared", params={"token": token}).status_code == 404
    assert len(rig.get("/api/share-tokens").json()) == 1


# ---- listing ----

def test_listing_without_any_tokens_is_empty(rig):
    assert rig.get("/api/share-tokens").json() == []


def test_the_list_shows_my_tokens_newest_first_with_file_name_and_use_count(rig):
    older = add_token(rig, "a.jpg", "public-user", NOW - datetime.timedelta(minutes=5))
    newer = add_token(rig, "b.jpg", "public-user", NOW)

    body = rig.get("/api/share-tokens").json()

    assert [(t["id"], t["filename"]) for t in body] == [(newer, "b.jpg"), (older, "a.jpg")]
    assert body[0]["meme_id"] == meme_id("b.jpg") and body[0]["used_count"] == 0
    assert {"created_at", "expires_at"} <= body[0].keys() and "token_hash" not in body[0]


def test_the_list_counts_uses(rig):
    token = link(rig, "a.jpg")
    rig.get(f"/memes/{meme_id('a.jpg')}/shared", params={"token": token})
    rig.get(f"/memes/{meme_id('a.jpg')}/shared", params={"token": token})

    assert [t["used_count"] for t in rig.get("/api/share-tokens").json()] == [2]


def test_the_list_leaves_out_other_users_tokens_and_those_of_deleted_memes(rig):
    mine = add_token(rig, "a.jpg", "public-user")
    add_token(rig, "a.jpg", "someone-else")
    gone = add_token(rig, "b.jpg", "public-user")
    with Session(rig.app.state.engine) as session:
        session.delete(session.get(Meme, meme_id("b.jpg")))
        session.commit()

    assert [t["id"] for t in rig.get("/api/share-tokens").json()] == [mine]
    assert gone not in [row.id for row in token_rows(rig)]


# ---- revoking ----

def test_a_revoked_token_stops_working_is_gone_from_the_list_and_is_audited(rig):
    token = link(rig, "a.jpg")
    [row] = token_rows(rig)

    response = rig.delete(f"/api/share-tokens/{row.id}")

    assert response.json() == {"status": "deleted", "token_id": row.id}
    assert rig.get(f"/memes/{meme_id('a.jpg')}/shared", params={"token": token}).status_code == 403
    assert rig.get("/api/share-tokens").json() == []
    with Session(rig.app.state.engine) as session:
        [entry] = session.exec(select(AuditLog).where(AuditLog.action == "REVOKE_SHARE_TOKEN")).all()
    assert entry.resource == meme_id("a.jpg")


def test_revoking_keeps_the_other_tokens_of_the_same_meme(rig):
    keep_token = link(rig, "a.jpg")
    revoke_token = link(rig, "a.jpg")
    keep, revoke = token_rows(rig)

    rig.delete(f"/api/share-tokens/{revoke.id}")

    assert rig.get(f"/memes/{meme_id('a.jpg')}/shared", params={"token": keep_token}).status_code == 200
    assert rig.get(f"/memes/{meme_id('a.jpg')}/shared", params={"token": revoke_token}).status_code == 403
    assert [r.id for r in token_rows(rig)] == [keep.id]


def test_revoking_twice_or_an_unknown_id_is_404(rig):
    link(rig, "a.jpg")
    [row] = token_rows(rig)

    assert rig.delete(f"/api/share-tokens/{row.id}").status_code == 200
    assert rig.delete(f"/api/share-tokens/{row.id}").status_code == 404
    assert rig.delete("/api/share-tokens/999999").status_code == 404


@pytest.mark.parametrize("token_id", ["abc", "1.5", "-"])
def test_revoking_with_a_nonsense_id_is_422(rig, token_id):
    assert rig.delete(f"/api/share-tokens/{token_id}").status_code == 422


def test_a_token_of_another_user_can_be_neither_seen_nor_revoked(rig):
    foreign = add_token(rig, "a.jpg", "someone-else")

    assert rig.delete(f"/api/share-tokens/{foreign}").status_code == 404
    assert [r.id for r in token_rows(rig)] == [foreign]


def test_each_basic_auth_user_manages_only_their_own_tokens(app_client, store):
    client = app_client(PUBLIC_MODE="false", BASIC_AUTH="true", JWT_SECRET="j" * 40, CSRF_SECRET="c" * 40)
    with Session(client.app.state.engine) as session:
        for name in ("alice", "bob"):
            session.add(BasicAuthUser(username=name, password_hash=get_password_hasher().hash("pw")))
        meme = make_meme("a.jpg", content_type="image/jpeg", size=3)
        store.put(meme.storage_key, b"abc")
        session.add(meme)
        session.commit()
    client.app.state.app_instance = SimpleNamespace(store=store)
    alice, bob = ("alice", "pw"), ("bob", "pw")

    assert client.get(f"/memes/{meme_id('a.jpg')}/share-link", auth=alice).status_code == 200
    [row] = token_rows(client)

    assert row.created_by == "alice"
    assert [t["id"] for t in client.get("/api/share-tokens", auth=alice).json()] == [row.id]
    assert client.get("/api/share-tokens", auth=bob).json() == []
    assert client.delete(f"/api/share-tokens/{row.id}", auth=bob).status_code == 404
    assert client.delete(f"/api/share-tokens/{row.id}", auth=alice).status_code == 200
