"""Gaps in deduplication coverage: persisting a phash, video hashing, rebuilding the persisted groups, odd inputs."""
import datetime

import pytest
from sqlalchemy import text
from sqlmodel import Session, select

from llm_memedescriber import deduplication
from llm_memedescriber.constants import DUPLICATE_THRESHOLD
from llm_memedescriber.deduplication import (add_pair_exception, calculate_phash, compute_and_persist_phash,
                                             find_duplicate_groups, hamming_distance, phash_of,
                                             rebuild_duplicate_groups)
from llm_memedescriber.models import DuplicateGroup, Meme, MemeDuplicateGroup
from llm_memedescriber.object_store import StorageError
from tests._helpers import RecordingStore, hex_ones, make_image, make_meme

IMAGE = make_image(7)


def stored_meme(engine, store, name="a.png", data=IMAGE, **fields):
    meme = make_meme(name, **fields)
    meme_id = meme.id  # commit() expires the object
    store.put(meme.storage_key, data)
    with Session(engine) as session:
        session.add(meme)
        session.commit()
    return meme_id


def read_meme(engine, meme_id):
    with Session(engine) as session:
        return session.get(Meme, meme_id)


# ---- compute_and_persist_phash ----

def test_the_phash_of_a_stored_image_is_saved_and_returned(db_engine, store):
    meme_id = stored_meme(db_engine, store)
    before = read_meme(db_engine, meme_id)

    result = compute_and_persist_phash(db_engine, store, meme_id)

    after = read_meme(db_engine, meme_id)
    assert result == calculate_phash(IMAGE) and after.phash == result
    assert after.updated_at > before.updated_at


def test_an_unknown_meme_has_no_phash(db_engine, store):
    assert compute_and_persist_phash(db_engine, store, "f" * 64) is None


def test_a_meme_whose_file_is_missing_is_left_without_a_phash(db_engine, store):
    meme_id = stored_meme(db_engine, store, "gone.png")
    store.delete(read_meme(db_engine, meme_id).storage_key)

    assert compute_and_persist_phash(db_engine, store, meme_id) is None
    assert read_meme(db_engine, meme_id).phash is None


def test_a_storage_error_while_reading_is_not_raised(db_engine, tmp_path):
    class Unreadable(RecordingStore):
        def get(self, key):
            raise StorageError("connection reset")
    store = Unreadable(str(tmp_path / "media"))
    meme_id = stored_meme(db_engine, store)

    assert compute_and_persist_phash(db_engine, store, meme_id) is None
    assert read_meme(db_engine, meme_id).phash is None


def test_bytes_that_are_not_an_image_leave_the_phash_unset(db_engine, store):
    meme_id = stored_meme(db_engine, store, data=b"definitely not an image")

    assert compute_and_persist_phash(db_engine, store, meme_id) is None
    assert read_meme(db_engine, meme_id).phash is None


def test_a_meme_deleted_while_it_is_being_hashed_is_not_resurrected(db_engine, tmp_path):
    class DeletesTheRowWhileReading(RecordingStore):
        def get(self, key):
            with Session(db_engine) as session:
                session.delete(session.exec(select(Meme)).one())
                session.commit()
            return super().get(key)
    store = DeletesTheRowWhileReading(str(tmp_path / "media"))
    meme_id = stored_meme(db_engine, store)

    assert compute_and_persist_phash(db_engine, store, meme_id) is None
    assert read_meme(db_engine, meme_id) is None


def test_a_video_meme_is_hashed_from_an_extracted_frame(db_engine, store, monkeypatch):
    meme_id = stored_meme(db_engine, store, "clip.mp4", data=b"video bytes")
    seen = []

    def fake_extract(data, timestamp, label):
        seen.append((data, label))
        return IMAGE
    monkeypatch.setattr(deduplication.media_tools, "extract_video_frame", fake_extract)

    assert compute_and_persist_phash(db_engine, store, meme_id) == calculate_phash(IMAGE)
    assert seen == [(b"video bytes", "clip.mp4")]


# ---- phash_of ----

def test_phash_of_an_image_is_its_phash():
    assert phash_of(IMAGE, video=False) == calculate_phash(IMAGE)


def test_phash_of_a_video_comes_from_the_extracted_frame(monkeypatch):
    monkeypatch.setattr(deduplication.media_tools, "extract_video_frame", lambda data, ts, label: IMAGE)

    assert phash_of(b"video", video=True, label="v.mp4") == calculate_phash(IMAGE)


def test_phash_of_a_video_without_a_frame_is_none(monkeypatch):
    def failing(data, ts, label):
        raise IOError("FFmpeg failed")
    monkeypatch.setattr(deduplication.media_tools, "extract_video_frame", failing)

    assert phash_of(b"video", video=True) is None


# ---- hamming_distance ----

def test_a_negative_hex_number_is_not_a_hash():
    """int() takes a leading minus sign, the hash parser does not."""
    assert hamming_distance("-ffffffffffffff0", "ffffffffffffffff") == 999


# ---- find_duplicate_groups ----

def test_groups_are_still_found_when_the_exceptions_cannot_be_loaded(db_session):
    db_session.add_all([make_meme("a.png", phash=hex_ones(0)), make_meme("b.png", phash=hex_ones(0))])
    db_session.commit()
    db_session.execute(text("DROP TABLE duplicate"))  # the exceptions query fails, the grouping goes on without them

    groups = find_duplicate_groups(db_session)

    assert [sorted(m.filename for m in g) for g in groups] == [["a.png", "b.png"]]


# ---- rebuild_duplicate_groups ----

def group_members(session):
    """{group id: [meme ids]} as persisted."""
    members = {}
    for link in session.exec(select(MemeDuplicateGroup).order_by(MemeDuplicateGroup.id)).all():
        members.setdefault(link.group_id, []).append(link.meme_id)
    return members


def test_rebuilding_persists_each_group_with_its_oldest_meme_first(db_session):
    base = datetime.datetime(2024, 1, 1, tzinfo=datetime.timezone.utc)
    older = make_meme("old.png", phash=hex_ones(0), created_at=base)
    newer = make_meme("new.png", phash=hex_ones(0), created_at=base + datetime.timedelta(days=1))
    other_a = make_meme("x1.png", phash=hex_ones(64), created_at=base)
    other_b = make_meme("x2.png", phash=hex_ones(64), created_at=base + datetime.timedelta(days=1))
    loner = make_meme("loner.png", phash=hex_ones(32), created_at=base)
    db_session.add_all([newer, older, other_a, other_b, loner])
    db_session.commit()

    groups = rebuild_duplicate_groups(db_session)

    assert sorted([m.id for m in g] for g in groups) == sorted([[older.id, newer.id], [other_a.id, other_b.id]])
    persisted = group_members(db_session)
    assert sorted(persisted.values()) == sorted([[older.id, newer.id], [other_a.id, other_b.id]])
    assert loner.id not in {m for ids in persisted.values() for m in ids}


def test_rebuilding_replaces_the_previous_groups_instead_of_adding_to_them(db_session):
    a, b = make_meme("a.png", phash=hex_ones(0)), make_meme("b.png", phash=hex_ones(0))
    db_session.add_all([a, b])
    db_session.commit()
    first = rebuild_duplicate_groups(db_session)
    first_group_ids = set(db_session.exec(select(DuplicateGroup.id)).all())

    second = rebuild_duplicate_groups(db_session)

    assert len(first) == len(second) == 1
    assert len(db_session.exec(select(DuplicateGroup)).all()) == 1
    assert set(db_session.exec(select(DuplicateGroup.id)).all()).isdisjoint(first_group_ids)
    assert len(db_session.exec(select(MemeDuplicateGroup)).all()) == 2


def test_a_group_that_no_longer_holds_is_removed_by_the_next_rebuild(db_session):
    a, b = make_meme("a.png", phash=hex_ones(0)), make_meme("b.png", phash=hex_ones(0))
    db_session.add_all([a, b])
    db_session.commit()
    rebuild_duplicate_groups(db_session)
    b.phash = hex_ones(64)
    db_session.add(b)
    db_session.commit()

    assert rebuild_duplicate_groups(db_session) == []
    assert db_session.exec(select(DuplicateGroup)).all() == []
    assert db_session.exec(select(MemeDuplicateGroup)).all() == []


def test_rebuilding_an_empty_library_makes_no_groups(db_session):
    assert rebuild_duplicate_groups(db_session) == []
    assert db_session.exec(select(DuplicateGroup)).all() == []


def test_rebuilding_respects_the_pairs_marked_as_not_duplicates(db_session):
    a, b = make_meme("a.png", phash=hex_ones(0)), make_meme("b.png", phash=hex_ones(0))
    db_session.add_all([a, b])
    db_session.commit()
    add_pair_exception(db_session, a.id, b.id)

    assert rebuild_duplicate_groups(db_session) == []


# ---- merge_duplicates: metadata edge cases ----

def merge(session, store, primary, *duplicates):
    ids = (primary.id, [d.id for d in duplicates])
    session.add_all([primary, *duplicates])
    session.commit()
    primary_id, duplicate_ids = ids
    assert deduplication.merge_duplicates(session.get_bind(), store, primary_id, duplicate_ids) == len(duplicates)
    session.expire_all()
    return session.get(Meme, primary_id)


def test_a_duplicate_without_keywords_still_contributes_its_description(db_session, store):
    primary = make_meme("p.png", description="mine", keywords="a")
    dup = make_meme("d.png", description="theirs")

    merged = merge(db_session, store, primary, dup)

    assert merged.description == "mine\n---\ntheirs" and merged.keywords == "a"


def test_identical_descriptions_are_merged_once_and_fill_an_empty_one(db_session, store):
    primary = make_meme("p.png")
    first = make_meme("d1.png", description="same")
    second = make_meme("d2.png", description="same")

    merged = merge(db_session, store, primary, first, second)

    assert merged.description == "same"


def test_merging_memes_without_any_metadata_leaves_the_primary_without_it(db_session, store):
    merged = merge(db_session, store, make_meme("p.png"), make_meme("d.png"))

    assert merged.keywords is None and merged.description is None


@pytest.mark.parametrize("distance, grouped", [(DUPLICATE_THRESHOLD, True), (DUPLICATE_THRESHOLD + 1, False)])
def test_the_duplicate_threshold_is_inclusive(db_session, distance, grouped):
    db_session.add_all([make_meme("near.png", phash=hex_ones(0)), make_meme("far.png", phash=hex_ones(distance))])
    db_session.commit()

    assert bool(find_duplicate_groups(db_session)) is grouped
