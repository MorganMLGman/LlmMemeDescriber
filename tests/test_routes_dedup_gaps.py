"""Edge cases of the deduplication routes: analysis, group listing, hash recalculation, merge and exceptions."""
import datetime
from types import SimpleNamespace

import pytest
from sqlalchemy.exc import OperationalError
from sqlmodel import Session, select

from llm_memedescriber import search
from llm_memedescriber.models import AuditLog, Duplicate, DuplicateGroup, Meme, MemeDuplicateGroup
from llm_memedescriber.routes import dedup
from tests._helpers import RecordingStore, make_meme

NO_SUCH_ID = "0" * 64
BASE = datetime.datetime(2024, 1, 1, tzinfo=datetime.timezone.utc)
# Hamming distances: SAME/NEAR differ in 1 bit, FAR in 64 bits (the duplicate threshold is 15).
SAME, NEAR, FAR = "0" * 16, "0" * 15 + "1", "f" * 16


@pytest.fixture(autouse=True)
def index_dir(tmp_path, monkeypatch):
    monkeypatch.setattr(search, "INDEX_DIR", str(tmp_path / "index"))


@pytest.fixture
def rig(app_client, tmp_path):
    """(client, add, store): `add(name, phash, **fields)` inserts a meme (files are not stored) and returns its id."""
    store = RecordingStore(str(tmp_path / "media"))
    client = app_client()
    client.app.state.app_instance = SimpleNamespace(store=store)
    created = []

    def add(name, phash, **fields):
        created.append(name)
        fields.setdefault("created_at", BASE + datetime.timedelta(minutes=len(created)))
        with Session(client.app.state.engine) as session:
            meme = make_meme(name, phash=phash, **fields)
            mid = meme.id
            session.add(meme)
            session.commit()
        return mid
    return client, add, store


def rows(client, model):
    with Session(client.app.state.engine) as session:
        return session.exec(select(model)).all()


def make_group(client, *ids):
    with Session(client.app.state.engine) as session:
        group = DuplicateGroup()
        session.add(group)
        session.flush()
        session.add_all(MemeDuplicateGroup(group_id=group.id, meme_id=i) for i in ids)
        session.commit()
        return group.id


# ---- phash status ----

def test_phash_status_of_an_empty_library_has_a_zero_rate(rig):
    client, _, _ = rig

    assert client.get("/memes/phash-status").json() == {
        "total_memes": 0, "with_phash": 0, "without_phash": 0, "success_rate": 0, "status": "ok"}


def test_phash_status_rounds_the_rate_to_one_decimal(rig):
    client, add, _ = rig
    add("a.png", SAME)
    add("b.png", None)
    add("c.png", None)

    assert client.get("/memes/phash-status").json()["success_rate"] == 33.3


# ---- analyze ----

def test_analyze_groups_similar_memes_with_the_oldest_as_primary(rig):
    client, add, _ = rig
    first, second, third = add("a.png", SAME), add("b.png", NEAR), add("c.png", NEAR)
    far = add("far.png", FAR)

    body = client.post("/memes/deduplication/analyze").json()

    assert (body["total_groups"], body["total_duplicates"]) == (1, 2)
    [group] = body["groups"]
    assert group["primary"] == {"id": first, "filename": "a.png", "similarity": 0, "preview_url": f"/memes/{first}/preview"}
    assert {d["id"]: d["similarity"] for d in group["duplicates"]} == {second: 1, third: 1}
    assert far not in {d["id"] for d in group["duplicates"]} | {group["primary"]["id"]}
    assert {link.meme_id for link in rows(client, MemeDuplicateGroup)} == {first, second, third}


def test_analyze_of_an_empty_library_or_of_distinct_memes_finds_nothing(rig):
    client, add, _ = rig
    empty = client.post("/memes/deduplication/analyze").json()
    add("a.png", SAME)
    add("b.png", FAR)
    add("c.png", None)  # no hash, never grouped

    distinct = client.post("/memes/deduplication/analyze").json()

    assert empty == {"total_groups": 0, "total_duplicates": 0, "groups": []}
    assert distinct == empty
    assert rows(client, DuplicateGroup) == []


def test_analyzing_twice_replaces_the_groups_instead_of_piling_them_up(rig):
    client, add, _ = rig
    add("a.png", SAME)
    add("b.png", NEAR)

    client.post("/memes/deduplication/analyze")
    client.post("/memes/deduplication/analyze")

    assert len(rows(client, DuplicateGroup)) == 1 and len(rows(client, MemeDuplicateGroup)) == 2


def test_analyze_drops_groups_that_are_no_longer_duplicates(rig):
    client, add, _ = rig
    add("a.png", SAME)
    b = add("b.png", NEAR)
    client.post("/memes/deduplication/analyze")
    with Session(client.app.state.engine) as session:
        session.get(Meme, b).phash = FAR
        session.commit()

    assert client.post("/memes/deduplication/analyze").json()["total_groups"] == 0
    assert rows(client, MemeDuplicateGroup) == []


def test_analyze_respects_a_pair_marked_as_not_duplicate(rig):
    client, add, _ = rig
    a, b = add("a.png", SAME), add("b.png", NEAR)
    client.post("/duplicates/pairs", json={"meme_a": b, "meme_b": a})

    assert client.post("/memes/deduplication/analyze").json()["total_groups"] == 0


# ---- groups and per-meme duplicates ----

def test_a_group_with_a_single_member_is_not_listed(rig):
    client, add, _ = rig
    a, b, lonely = add("a.png", SAME), add("b.png", NEAR), add("lonely.png", FAR)
    make_group(client, a, b)
    make_group(client, lonely)

    body = client.get("/memes/duplicates-by-group").json()

    assert body["total_groups"] == 1 and {m["id"] for m in body["groups"][0]["memes"]} == {a, b}


def test_no_groups_at_all_is_an_empty_listing(rig):
    client, _, _ = rig

    assert client.get("/memes/duplicates-by-group").json() == {"total_groups": 0, "groups": []}


def test_duplicates_of_a_meme_that_is_flagged_has_no_hash_or_no_group_are_empty(rig):
    client, add, _ = rig
    flagged, unhashed, ungrouped, mate = (add("f.png", SAME, is_false_positive=True), add("u.png", None),
                                          add("g.png", FAR), add("m.png", NEAR))
    make_group(client, flagged, mate)
    make_group(client, unhashed, mate)

    for mid in (flagged, unhashed, ungrouped):
        assert client.get(f"/memes/{mid}/duplicates").json() == {"primary": None, "duplicates": []}


def test_a_meme_with_a_missing_hash_in_the_group_gets_the_unknown_distance(rig):
    client, add, _ = rig
    a, b = add("a.png", SAME), add("b.png", None)
    make_group(client, a, b)

    [dup] = client.get(f"/memes/{a}/duplicates").json()["duplicates"]

    assert (dup["id"], dup["similarity"]) == (b, 64)


# ---- recalculate-phash ----

def test_recalculating_without_a_store_is_503(rig):
    client, add, _ = rig
    mid = add("a.png", None)
    client.app.state.app_instance = SimpleNamespace(store=None)

    assert client.post(f"/memes/{mid}/recalculate-phash").status_code == 503


def test_recalculating_with_a_malformed_id_is_404(rig):
    client, _, _ = rig

    assert client.post("/memes/cat.png/recalculate-phash").status_code == 404


def test_a_meme_whose_file_is_gone_reports_an_error_and_is_not_audited(rig):
    client, add, _ = rig
    mid = add("a.png", None)  # the row exists, the object does not

    body = client.post(f"/memes/{mid}/recalculate-phash").json()

    assert body["status"] == "error" and body["id"] == mid and "phash" not in body
    assert [a.action for a in rows(client, AuditLog)] == []


def test_a_file_that_cannot_be_decoded_reports_an_error(rig):
    client, add, store = rig
    mid = add("a.png", None)
    store.put(make_meme("a.png").storage_key, b"not an image")

    body = client.post(f"/memes/{mid}/recalculate-phash").json()

    assert body["status"] == "error"
    assert rows(client, Meme)[0].phash is None


def test_a_database_error_while_recalculating_is_reported_with_its_type(rig, monkeypatch):
    client, add, _ = rig
    mid = add("a.png", None)

    def failing(engine, store, meme_id_):
        raise OperationalError("UPDATE", {}, Exception("connection lost"))
    monkeypatch.setattr(dedup, "compute_and_persist_phash", failing)

    body = client.post(f"/memes/{mid}/recalculate-phash").json()

    assert body["status"] == "error" and body["error_type"] == "OperationalError" and body["id"] == mid


# ---- mark-not-duplicate ----

def test_marking_a_member_of_a_pair_group_dissolves_the_group(rig):
    client, add, _ = rig
    a, b = add("a.png", SAME), add("b.png", NEAR)
    make_group(client, a, b)

    body = client.post(f"/memes/{a}/mark-not-duplicate").json()

    assert len(body["created"]) == 1
    assert rows(client, DuplicateGroup) == [] and rows(client, MemeDuplicateGroup) == []
    [pair] = rows(client, Duplicate)
    assert {pair.meme_a, pair.meme_b} == {a, b} and pair.is_false_positive
    assert "MARK_NOT_DUPLICATE" in [a.action for a in rows(client, AuditLog)]


def test_marking_the_same_meme_twice_is_harmless(rig):
    client, add, _ = rig
    a, b = add("a.png", SAME), add("b.png", NEAR)
    make_group(client, a, b)

    first = client.post(f"/memes/{a}/mark-not-duplicate")
    second = client.post(f"/memes/{a}/mark-not-duplicate")

    assert (first.status_code, second.status_code) == (200, 200)
    assert second.json()["meme"]["is_false_positive"] is True
    assert len(rows(client, Duplicate)) == 1


def test_marking_with_a_malformed_id_is_404(rig):
    client, _, _ = rig

    assert client.post("/memes/cat.png/mark-not-duplicate").status_code == 404


# ---- merge and delete-group ----

@pytest.mark.parametrize("path", ["/memes/merge-duplicates", "/memes/duplicates/delete-group"])
def test_merging_without_a_store_is_503_and_changes_nothing(rig, path):
    client, add, _ = rig
    keep, dup = add("keep.png", SAME), add("dup.png", NEAR)
    client.app.state.app_instance = SimpleNamespace(store=None)

    assert client.post(path, json={"primary_id": keep, "duplicate_ids": [dup]}).status_code == 503
    assert {m.id for m in rows(client, Meme)} == {keep, dup}


@pytest.mark.parametrize("path", ["/memes/merge-duplicates", "/memes/duplicates/delete-group"])
def test_merge_requests_with_nonsense_payloads_are_422(rig, path):
    client, add, _ = rig
    keep = add("keep.png", SAME)

    for body in ({}, {"primary_id": keep}, {"duplicate_ids": [keep]}, {"primary_id": keep, "duplicate_ids": "x"},
                 {"primary_id": keep, "duplicate_ids": [keep.upper()]}, {"primary_id": None, "duplicate_ids": [keep]}):
        assert client.post(path, json=body).status_code == 422, body


@pytest.mark.parametrize("path", ["/memes/merge-duplicates", "/memes/duplicates/delete-group"])
def test_a_request_that_only_lists_the_primary_merges_nothing_and_is_404(rig, path):
    client, add, _ = rig
    keep = add("keep.png", SAME)

    assert client.post(path, json={"primary_id": keep, "duplicate_ids": [keep]}).status_code == 404
    assert [m.id for m in rows(client, Meme)] == [keep]


def test_merging_into_an_unknown_primary_deletes_nothing(rig):
    client, add, _ = rig
    dup = add("dup.png", NEAR)

    response = client.post("/memes/merge-duplicates", json={"primary_id": NO_SUCH_ID, "duplicate_ids": [dup]})

    assert response.status_code == 404 and [m.id for m in rows(client, Meme)] == [dup]


def test_merge_takes_metadata_only_from_the_listed_sources(rig):
    client, add, _ = rig
    keep = add("keep.png", SAME, keywords="own")
    wanted, ignored = add("wanted.png", NEAR, keywords="from-wanted"), add("ignored.png", NEAR, keywords="from-ignored")

    response = client.post("/memes/merge-duplicates", json={
        "primary_id": keep, "duplicate_ids": [wanted, ignored], "metadata_sources": [wanted]})

    assert response.status_code == 200 and "Merged 2" in response.json()["message"]
    [primary] = rows(client, Meme)
    assert "from-wanted" in primary.keywords and "from-ignored" not in primary.keywords


def test_merge_can_skip_the_metadata_altogether(rig):
    client, add, _ = rig
    keep, dup = add("keep.png", SAME, keywords="own"), add("dup.png", NEAR, keywords="from-dup")

    client.post("/memes/merge-duplicates", json={"primary_id": keep, "duplicate_ids": [dup], "merge_metadata": False})

    [primary] = rows(client, Meme)
    assert primary.id == keep and primary.keywords == "own"


def test_delete_group_audits_and_reports_what_it_deleted(rig):
    client, add, _ = rig
    keep, dup = add("keep.png", SAME), add("dup.png", NEAR)

    body = client.post("/memes/duplicates/delete-group", json={"primary_id": keep, "duplicate_ids": [dup]}).json()

    assert (body["deleted_count"], body["primary_id"]) == (1, keep)
    [entry] = [a for a in rows(client, AuditLog) if a.action == "DELETE_DUPLICATE_GROUP"]
    assert entry.resource == keep and dup in entry.details


def test_delete_group_never_merges_metadata(rig):
    client, add, _ = rig
    keep, dup = add("keep.png", SAME, keywords="own"), add("dup.png", NEAR, keywords="from-dup")

    client.post("/memes/duplicates/delete-group", json={"primary_id": keep, "duplicate_ids": [dup], "merge_metadata": True})

    assert rows(client, Meme)[0].keywords == "own"


# ---- pair exceptions ----

def test_creating_the_same_pair_twice_in_either_order_keeps_one_row(rig):
    client, add, _ = rig
    a, b = add("a.png", SAME), add("b.png", NEAR)

    first = client.post("/duplicates/pairs", json={"meme_a": a, "meme_b": b}).json()["pair"]
    second = client.post("/duplicates/pairs", json={"meme_a": b, "meme_b": a}).json()["pair"]

    assert first["id"] == second["id"] and first["is_false_positive"] is True
    assert len(rows(client, Duplicate)) == 1


def test_a_meme_cannot_be_paired_with_itself(rig):
    client, add, _ = rig
    mid = add("a.png", SAME)

    response = client.post("/duplicates/pairs", json={"meme_a": mid, "meme_b": mid})

    assert response.status_code == 422
    assert client.get("/duplicates/pairs").json() == {"total": 0, "pairs": []}


def test_listing_pairs_of_an_empty_library_and_deleting_twice(rig):
    client, add, _ = rig
    a, b = add("a.png", SAME), add("b.png", NEAR)
    assert client.get("/duplicates/pairs").json() == {"total": 0, "pairs": []}
    client.post("/duplicates/pairs", json={"meme_a": a, "meme_b": b})

    first = client.request("DELETE", "/duplicates/pairs", json={"meme_a": a, "meme_b": b})
    second = client.request("DELETE", "/duplicates/pairs", json={"meme_a": a, "meme_b": b})

    assert (first.status_code, second.status_code) == (200, 404)
    assert first.json()["deleted"] == {"a": a, "b": b}


@pytest.mark.parametrize("method", ["POST", "DELETE"])
def test_pair_requests_with_nonsense_payloads_are_422(rig, method):
    client, add, _ = rig
    a = add("a.png", SAME)

    for body in ({}, {"meme_a": a}, {"meme_a": a, "meme_b": "a.png"}, {"meme_a": a, "meme_b": None}, [a, a]):
        assert client.request(method, "/duplicates/pairs", json=body).status_code == 422, body


def test_a_pair_with_one_unknown_meme_is_404_and_stores_nothing(rig):
    client, add, _ = rig
    a = add("a.png", SAME)

    assert client.post("/duplicates/pairs", json={"meme_a": NO_SUCH_ID, "meme_b": a}).status_code == 404
    assert rows(client, Duplicate) == []


def test_deleting_a_meme_removes_its_pair_exceptions(rig):
    client, add, _ = rig
    a, b = add("a.png", SAME), add("b.png", NEAR)
    client.post("/duplicates/pairs", json={"meme_a": a, "meme_b": b})

    client.delete(f"/memes/{a}")

    assert client.get("/duplicates/pairs").json()["total"] == 0
