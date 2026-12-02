"""Tests for deduplication functionality (phash, grouping, merging).

This file intentionally keeps all deduplication-related tests in one place
for readability and easier local runs. Helper utilities are defined here to
avoid scattering small helpers across multiple files.
"""

import os
import logging
import pytest
from sqlalchemy.exc import OperationalError
from sqlmodel import select

from llm_memedescriber.deduplication import (
    calculate_phash,
    hamming_distance,
    find_duplicate_groups,
    mark_false_positive,
    merge_duplicates,
    add_pair_exception,
    remove_pair_exception,
    list_pair_exceptions,
)
from llm_memedescriber.models import Meme, Duplicate, DuplicateGroup, MemeDuplicateGroup
from llm_memedescriber.constants import DUPLICATE_THRESHOLD

from llm_memedescriber.layout import preview_key

from tests._helpers import (
    hex_ones,
    hex_from_val,
    DATA_DIR,
    RecordingStore,
    make_meme,
    meme_id,
)


def test_calculate_phash_returns_hex_for_rgb_image(load_test_image):
    data = load_test_image("rgb.png")
    phash = calculate_phash(data)
    assert phash is not None
    assert isinstance(phash, str)
    assert len(phash) == 16


def test_calculate_phash_handles_alpha_channel(load_test_image):
    data = load_test_image("rgba.png")
    phash = calculate_phash(data)
    assert phash is not None


def test_calculate_phash_handles_paletted_images(load_test_image):
    phash = calculate_phash(load_test_image("paletted.png"))
    assert phash is not None


def test_calculate_phash_is_same_for_identical_images(load_test_image):
    data1 = load_test_image("rgb.png")
    data2 = load_test_image("rgb.png")
    
    phash1 = calculate_phash(data1)
    phash2 = calculate_phash(data2)
    assert phash1 == phash2


def test_calculate_phash_returns_none_on_invalid_input():
    assert calculate_phash(b"") is None  # empty
    assert calculate_phash(b"12345") is None  # too small
    assert calculate_phash(b"not an image" * 20) is None  # corrupted


def test_calculate_phash_differs_for_different_images(load_test_image):
    data1 = load_test_image("rgb.png")
    data2 = load_test_image("rgb_variant2.png")

    phash1 = calculate_phash(data1)
    phash2 = calculate_phash(data2)
    assert phash1 != phash2


def test_calculate_phash_handles_grayscale_image(load_test_image):
    data = load_test_image("grayscale.png")
    phash = calculate_phash(data)
    assert phash is not None


def test_calculate_phash_handles_image_formats(load_test_image):
    files = os.listdir(DATA_DIR)
    for fname in files:
        path = os.path.join(DATA_DIR, fname)
        if not os.path.exists(path):
            Warning(f"Test image {fname} not found, skipping.")
            continue
        data = load_test_image(fname)
        phash = calculate_phash(data)
        assert phash is not None


def test_hamming_distance_zero_for_identical_hashes(load_test_image):
    phash = calculate_phash(load_test_image("rgb.png"))
    assert phash is not None
    assert hamming_distance(phash, phash) == 0


def test_hamming_distance_positive_for_different_images(load_test_image):
    phash1 = calculate_phash(load_test_image("rgb.png"))
    phash2 = calculate_phash(load_test_image("rgb_variant2.png"))
    assert phash1 is not None and phash2 is not None
    d = hamming_distance(phash1, phash2)
    assert d > 0 and d <= 64


def test_hamming_distance_returns_999_for_empty_or_none():
    assert hamming_distance("", "") == 999
    assert hamming_distance(None, "abc") == 999
    assert hamming_distance("abc", None) == 999


def test_hamming_distance_returns_999_on_invalid_hex():
    assert hamming_distance("zzzz", "abcd") == 999


def test_hamming_distance_is_symmetric(load_test_image):
    phash1 = calculate_phash(load_test_image("rgb.png"))
    phash2 = calculate_phash(load_test_image("rgb_variant2.png"))
    assert phash1 is not None and phash2 is not None
    d1 = hamming_distance(phash1, phash2)
    d2 = hamming_distance(phash2, phash1)
    assert d1 == d2


def test_hamming_distance_max_distance():
    phash1 = "0000000000000000"
    phash2 = "ffffffffffffffff"
    d = hamming_distance(phash1, phash2)
    assert d == 64


def test_hamming_distance_invalid_length():
    phash1 = "1234"
    phash2 = "abcd"
    d = hamming_distance(phash1, phash2)
    assert d == 999

def test_hamming_distance_not_str():
    d = hamming_distance(1234567890, "abcd")
    assert d == 999
    
    d = hamming_distance("abcd", 123.456)
    assert d == 999
    
    phash1 = "00000000000000.1"
    phash2 = "ffffffffffffffff"
    d = hamming_distance(phash1, phash2)
    assert d == 999



def _ids(groups):
    return [{m.id for m in g} for g in groups]


def test_find_duplicate_groups_detects_similar_memes(db_session):
    T = DUPLICATE_THRESHOLD
    small_k = 1 if T >= 1 else 0

    session = db_session
    a = make_meme("a.png", phash=hex_ones(0))
    b = make_meme("b.png", phash=hex_ones(small_k))
    c = make_meme("c.png", phash=hex_ones(64))
    session.add_all([a, b, c])
    session.commit()

    # sanity checks based on dynamic threshold
    assert hamming_distance(a.phash, b.phash) <= T
    assert hamming_distance(a.phash, c.phash) > T

    groups_sets = _ids(find_duplicate_groups(session))
    assert {a.id, b.id} in groups_sets
    assert not any(c.id in s for s in groups_sets)


def test_find_duplicate_groups_transitive_not_merged(db_session):
    T = DUPLICATE_THRESHOLD
    session = db_session
    a_ph = hex_ones(0)
    b_ph = hex_ones(1)  # one-bit diff
    c_ph = hex_ones(T + 1)  # includes b's bit; d(a,c) = T+1 > T, d(b,c) = T <= T

    m1 = make_meme("ta.png", phash=a_ph)
    m2 = make_meme("tb.png", phash=b_ph)
    m3 = make_meme("tc.png", phash=c_ph)
    session.add_all([m1, m2, m3])
    session.commit()

    assert hamming_distance(a_ph, b_ph) <= T
    assert hamming_distance(b_ph, c_ph) <= T
    assert hamming_distance(a_ph, c_ph) > T

    groups_sets = _ids(find_duplicate_groups(session))
    assert {m1.id, m2.id} in groups_sets
    assert not any(m3.id in s for s in groups_sets)


def test_find_duplicate_groups_multiple_groups(db_session):
    T = DUPLICATE_THRESHOLD
    session = db_session
    # group1: low bits
    a = make_meme("g1_a.png", phash=hex_ones(0))
    b = make_meme("g1_b.png", phash=hex_ones(1))
    # group2: high bits (shifted) with T+1 ones -> far from group1
    shift = 64 - (T + 1)
    c = make_meme("g2_c.png", phash=hex_ones(T + 1, shift=shift))
    d_val = (int(c.phash, 16) ^ 1)  # flip one low bit of c -> distance 1
    d = make_meme("g2_d.png", phash=hex_from_val(d_val))

    session.add_all([a, b, c, d])
    session.commit()

    assert hamming_distance(a.phash, b.phash) <= T
    assert hamming_distance(c.phash, d.phash) <= T
    assert hamming_distance(a.phash, c.phash) > T

    groups_sets = _ids(find_duplicate_groups(session))
    assert {a.id, b.id} in groups_sets
    assert {c.id, d.id} in groups_sets


def test_find_duplicate_groups_pair_exception_with_alternate_partner(db_session):
    T = DUPLICATE_THRESHOLD
    session = db_session
    a = make_meme("ex_a.png", phash=hex_ones(0))
    b = make_meme("ex_b.png", phash=hex_ones(1))
    c = make_meme("ex_c.png", phash=hex_ones(2))
    session.add_all([a, b, c])
    session.commit()

    # sanity
    assert hamming_distance(a.phash, b.phash) <= T
    assert hamming_distance(a.phash, c.phash) <= T

    # add pairwise exception between a and b
    session.add(Duplicate(meme_a=a.id, meme_b=b.id, is_false_positive=True))
    session.commit()

    groups_sets = _ids(find_duplicate_groups(session))
    assert {a.id, c.id} in groups_sets
    assert not any(b.id in s for s in groups_sets)


def test_find_duplicate_groups_includes_false_positive_flagged_memes(db_session):
    session = db_session
    m1 = make_meme("fp_a.png", phash="0000000000000000", is_false_positive=True)
    m2 = make_meme("fp_b.png", phash="0000000000000001")
    session.add_all([m1, m2])
    session.commit()

    assert {m1.id, m2.id} in _ids(find_duplicate_groups(session))


def test_find_duplicate_groups_no_duplicates(db_session):
    session = db_session
    a = make_meme("solo_a.png", phash=hex_ones(0))
    b = make_meme("solo_b.png", phash=hex_ones(64))
    session.add_all([a, b])
    session.commit()

    assert hamming_distance(a.phash, b.phash) > DUPLICATE_THRESHOLD

    assert len(find_duplicate_groups(session)) == 0


def test_find_duplicate_groups_empty_db(db_session):
    assert len(find_duplicate_groups(db_session)) == 0


def test_find_duplicate_groups_single_meme(db_session):
    session = db_session
    session.add(make_meme("only.png", phash=hex_ones(0)))
    session.commit()

    assert len(find_duplicate_groups(session)) == 0


def test_find_duplicate_groups_no_phashes(db_session):
    session = db_session
    session.add_all([make_meme("nophash1.png", phash=None), make_meme("nophash2.png", phash=None)])
    session.commit()

    assert len(find_duplicate_groups(session)) == 0


def test_find_duplicate_groups_ignores_memes_without_phash(db_session):
    T = DUPLICATE_THRESHOLD
    session = db_session
    a = make_meme("nophash_a.png", phash=None)
    b = make_meme("nophash_b.png", phash=hex_ones(0))
    c = make_meme("nophash_c.png", phash=hex_ones(T - 1))
    session.add_all([a, b, c])
    session.commit()

    groups_sets = _ids(find_duplicate_groups(session))
    assert not any(a.id in s for s in groups_sets)
    assert {b.id, c.id} in groups_sets


def test_mark_false_positive_returns_false_for_missing(db_session):
    assert mark_false_positive(db_session, meme_id("no_such_file.png")) is False


def test_mark_false_positive_sets_flag_and_removes_links(db_session):
    session = db_session
    m = make_meme("mark_me.png", phash=hex_ones(0))
    other = make_meme("other.png", phash=hex_ones(0))
    groups = [DuplicateGroup(), DuplicateGroup(), DuplicateGroup()]
    session.add_all([m, other, *groups])
    session.commit()
    session.add_all([
        MemeDuplicateGroup(group_id=groups[0].id, meme_id=m.id),
        MemeDuplicateGroup(group_id=groups[1].id, meme_id=m.id),
        MemeDuplicateGroup(group_id=groups[2].id, meme_id=other.id),
    ])
    session.commit()

    orig_updated = session.get(Meme, m.id).updated_at

    assert mark_false_positive(session, m.id) is True

    m_after = session.get(Meme, m.id)
    assert m_after.is_false_positive is True
    assert m_after.updated_at is not None
    assert m_after.updated_at >= orig_updated
    remaining = session.exec(select(MemeDuplicateGroup).where(MemeDuplicateGroup.meme_id == m.id)).all()
    assert remaining == []

    other_remaining = session.exec(select(MemeDuplicateGroup).where(MemeDuplicateGroup.meme_id == other.id)).all()
    assert len(other_remaining) == 1


def test_merge_duplicates_primary_missing_returns_false(db_session, store):
    assert merge_duplicates(db_session.get_bind(), store, meme_id("nope.png"), [meme_id("a.png")]) == 0


def test_merge_duplicates_no_duplicates_returns_false(db_session, store):
    session = db_session
    primary = make_meme("p.png", phash=hex_ones(0))
    session.add(primary)
    session.commit()

    assert merge_duplicates(session.get_bind(), store, primary.id, [meme_id("missing.png")]) == 0
    assert store.deleted == []


def test_merge_duplicates_never_deletes_primary_listed_among_duplicates(db_session, store):
    session = db_session
    primary = make_meme("selfp.png", phash=hex_ones(0))
    session.add(primary)
    session.commit()

    assert merge_duplicates(session.get_bind(), store, primary.id, [primary.id]) == 0

    assert session.get(Meme, primary.id) is not None
    assert store.deleted == []


def test_merge_duplicates_merges_metadata_and_deletes(db_session, store):
    session = db_session
    primary = make_meme("prim.png", phash=hex_ones(0), keywords="k1", description="desc1")
    d1 = make_meme("dup1.png", phash=hex_ones(0), keywords="k2", description="desc2")
    d2 = make_meme("dup2.png", phash=hex_ones(0), keywords="k3", description="desc3")
    session.add_all([primary, d1, d2])
    session.commit()
    d1_id, d1_key, d2_id, d2_key = d1.id, d1.storage_key, d2.id, d2.storage_key

    res = merge_duplicates(session.get_bind(), store, primary.id, [d1_id, d2_id], merge_metadata=True)
    assert res == 2
    session.expire_all()  # the merge committed on sessions of its own

    p = session.get(Meme, primary.id)
    assert p is not None
    assert "k1" in (p.keywords or "")
    assert "k2" in (p.keywords or "")
    assert "k3" in (p.keywords or "")
    assert "desc2" in (p.description or "")
    assert "desc3" in (p.description or "")

    assert session.get(Meme, d1_id) is None
    assert session.get(Meme, d2_id) is None
    assert d1_key in store.deleted and d2_key in store.deleted
    assert primary.storage_key not in store.deleted


def test_merge_duplicates_deletes_previews_of_duplicates(db_session, store):
    session = db_session
    primary = make_meme("pvprim.png", phash=hex_ones(0))
    dup = make_meme("pvdup.png", phash=hex_ones(0))
    session.add_all([primary, dup])
    session.commit()
    dup_id, dup_key = dup.id, dup.storage_key
    dup_preview = preview_key(dup_id, 200)
    primary_preview = preview_key(primary.id, 200)
    store.put(dup_preview, b"x")
    store.put(primary_preview, b"x")

    assert merge_duplicates(session.get_bind(), store, primary.id, [dup_id], merge_metadata=False) == 1

    assert dup_preview in store.deleted and dup_key in store.deleted
    assert not store.exists(dup_preview)
    assert store.exists(primary_preview)


def test_merge_duplicates_respects_metadata_sources(db_session, store):
    session = db_session
    primary = make_meme("prim2.png", phash=hex_ones(0), keywords=None, description=None)
    d1 = make_meme("dupA.png", phash=hex_ones(0), keywords="ka", description="da")
    d2 = make_meme("dupB.png", phash=hex_ones(0), keywords="kb", description="db")
    session.add_all([primary, d1, d2])
    session.commit()

    res = merge_duplicates(session.get_bind(), store, primary.id, [d1.id, d2.id], merge_metadata=True, metadata_sources=[d1.id])
    session.expire_all()
    assert res == 2

    p = session.get(Meme, primary.id)
    assert p is not None
    assert "ka" in (p.keywords or "")
    assert "kb" not in (p.keywords or "")


def test_a_duplicate_whose_file_cannot_be_deleted_stays_intact_while_the_others_are_merged(db_session, tmp_path):
    session = db_session
    primary = make_meme("p3.png", phash=hex_ones(0), keywords="mine")
    good = make_meme("good.png", phash=hex_ones(0), keywords="from-good")
    bad = make_meme("bad.png", phash=hex_ones(0), keywords="from-bad")
    session.add_all([primary, good, bad])
    session.commit()
    primary_id, good_id, bad_id, bad_key = primary.id, good.id, bad.id, bad.storage_key

    failing_store = RecordingStore(str(tmp_path / "media"), fail_delete_on=[bad_key])
    with pytest.raises(OSError, match="try again"):
        merge_duplicates(session.get_bind(), failing_store, primary_id, [good_id, bad_id])

    session.expire_all()
    assert session.get(Meme, good_id) is None                      # merged and removed as asked
    assert session.get(Meme, bad_id) is not None                   # untouched: it can be retried
    keywords = session.get(Meme, primary_id).keywords
    assert "from-good" in keywords and "from-bad" not in keywords  # only what was actually merged

    assert merge_duplicates(session.get_bind(), RecordingStore(str(tmp_path / "media")), primary_id, [bad_id]) == 1
    session.expire_all()
    assert session.get(Meme, bad_id) is None and "from-bad" in session.get(Meme, primary_id).keywords


def test_merge_duplicates_cleans_up_groups(db_session, store):
    session = db_session
    g = DuplicateGroup()
    primary = make_meme("gprim.png", phash=hex_ones(0))
    dup1 = make_meme("gdup1.png", phash=hex_ones(0))
    dup2 = make_meme("gdup2.png", phash=hex_ones(0))
    session.add_all([g, primary, dup1, dup2])
    session.commit()
    group_id, dup1_id, dup2_id = g.id, dup1.id, dup2.id

    session.add_all([
        MemeDuplicateGroup(group_id=group_id, meme_id=primary.id),
        MemeDuplicateGroup(group_id=group_id, meme_id=dup1_id),
        MemeDuplicateGroup(group_id=group_id, meme_id=dup2_id),
    ])
    session.commit()

    res = merge_duplicates(session.get_bind(), store, primary.id, [dup1_id], merge_metadata=False)
    assert res == 1

    remaining = session.exec(select(MemeDuplicateGroup).where(MemeDuplicateGroup.group_id == group_id)).all()
    assert len(remaining) == 2
    assert session.get(DuplicateGroup, group_id) is not None

    res2 = merge_duplicates(session.get_bind(), store, primary.id, [dup2_id], merge_metadata=False)
    assert res2 == 1

    # A group left with a single member is dropped
    assert session.exec(select(DuplicateGroup)).all() == []
    assert session.exec(select(MemeDuplicateGroup)).all() == []


def test_a_database_error_while_merging_rolls_everything_back_and_is_raised(monkeypatch, db_session, store):
    from sqlmodel import Session as SqlSession
    session = db_session
    primary = make_meme("rprim.png", phash=hex_ones(0), keywords="mine")
    dup = make_meme("rdup.png", phash=hex_ones(0), keywords="theirs")
    session.add_all([primary, dup])
    session.commit()
    primary_id, dup_id = primary.id, dup.id
    monkeypatch.setattr("llm_memedescriber.deduplication.time.sleep", lambda s: None)

    def bad_commit(self):
        raise OperationalError("COMMIT", {}, Exception("connection lost"))
    monkeypatch.setattr(SqlSession, "commit", bad_commit)

    with pytest.raises(OperationalError):  # a database error is an error, not "nothing to merge"
        merge_duplicates(session.get_bind(), store, primary_id, [dup_id])

    monkeypatch.undo()
    session.expire_all()
    assert session.get(Meme, dup_id) is not None and session.get(Meme, primary_id).keywords == "mine"


def test_a_transient_database_error_after_the_files_are_gone_is_retried_not_lost(monkeypatch, db_session, store):
    from sqlmodel import Session as SqlSession
    session = db_session
    primary = make_meme("tprim.png", phash=hex_ones(0), keywords="mine")
    dup = make_meme("tdup.png", phash=hex_ones(0), keywords="theirs")
    session.add_all([primary, dup])
    session.commit()
    primary_id, dup_id = primary.id, dup.id
    monkeypatch.setattr("llm_memedescriber.deduplication.time.sleep", lambda s: None)
    real_commit, calls = SqlSession.commit, []

    def flaky_commit(self):
        calls.append(1)
        if len(calls) == 1:
            raise OperationalError("COMMIT", {}, Exception("deadlock detected"))
        return real_commit(self)
    monkeypatch.setattr(SqlSession, "commit", flaky_commit)

    assert merge_duplicates(session.get_bind(), store, primary_id, [dup_id]) == 1

    monkeypatch.undo()
    session.expire_all()
    assert session.get(Meme, dup_id) is None and "theirs" in session.get(Meme, primary_id).keywords


def test_list_pair_exceptions_empty(db_session):
    res = list_pair_exceptions(db_session)
    assert isinstance(res, list)
    assert res == []


def test_list_pair_exceptions_returns_all(db_session):
    session = db_session
    memes = {n: make_meme(n) for n in ("a.png", "b.png", "c.png", "d.png")}
    session.add_all(memes.values())
    session.commit()
    ids = {n: m.id for n, m in memes.items()}
    session.add_all([
        Duplicate(meme_a=ids["a.png"], meme_b=ids["b.png"], is_false_positive=True),
        Duplicate(meme_a=ids["c.png"], meme_b=ids["d.png"], is_false_positive=False),
    ])
    session.commit()

    res = list_pair_exceptions(session)
    assert isinstance(res, list)
    assert len(res) == 2
    pairs = {(r.meme_a, r.meme_b, r.is_false_positive) for r in res}
    assert (ids["a.png"], ids["b.png"], True) in pairs
    assert (ids["c.png"], ids["d.png"], False) in pairs


def test_add_pair_exception_creates_new_duplicate(db_session):
    session = db_session
    a, b = make_meme("a.png"), make_meme("b.png")
    session.add_all([a, b])
    session.commit()

    dup = add_pair_exception(session, a.id, b.id)
    assert isinstance(dup, Duplicate)
    assert dup.is_false_positive is True

    found = session.exec(select(Duplicate).where((Duplicate.meme_a == a.id) & (Duplicate.meme_b == b.id))).first()
    assert found is not None


def test_add_pair_exception_updates_existing_and_is_idempotent(db_session):
    session = db_session
    x, y = make_meme("x.png"), make_meme("y.png")
    session.add_all([x, y])
    session.commit()
    existing = Duplicate(meme_a=x.id, meme_b=y.id, is_false_positive=False)
    session.add(existing)
    session.commit()

    dup = add_pair_exception(session, y.id, x.id)
    assert dup.id == existing.id
    assert dup.is_false_positive is True

    dup2 = add_pair_exception(session, x.id, y.id)
    assert dup2.id == existing.id
    assert len(session.exec(select(Duplicate)).all()) == 1


def test_remove_pair_exception_returns_false_when_missing(db_session):
    assert remove_pair_exception(db_session, meme_id("no.png"), meme_id("no2.png")) is False


def test_remove_pair_exception_deletes_and_returns_true_order_insensitive(db_session):
    session = db_session
    r1, r2 = make_meme("r1.png"), make_meme("r2.png")
    session.add_all([r1, r2])
    session.commit()
    session.add(Duplicate(meme_a=r1.id, meme_b=r2.id, is_false_positive=True))
    session.commit()

    res = remove_pair_exception(session, r2.id, r1.id)
    assert res is True
    remaining = session.exec(select(Duplicate).where((Duplicate.meme_a == r1.id) | (Duplicate.meme_b == r1.id))).all()
    assert remaining == []


def test_deleting_a_meme_removes_its_pairs_and_group_links(db_session):
    """The foreign keys cascade: nothing dangling is left behind when a meme row goes."""
    session = db_session
    a, b = make_meme("ca.png", phash=hex_ones(0)), make_meme("cb.png", phash=hex_ones(0))
    g = DuplicateGroup()
    session.add_all([a, b, g])
    session.commit()
    a_id = a.id
    session.add_all([
        Duplicate(meme_a=a_id, meme_b=b.id, is_false_positive=True),
        MemeDuplicateGroup(group_id=g.id, meme_id=a_id),
        MemeDuplicateGroup(group_id=g.id, meme_id=b.id),
    ])
    session.commit()

    session.delete(a)
    session.commit()

    assert session.exec(select(Duplicate)).all() == []
    assert [l.meme_id for l in session.exec(select(MemeDuplicateGroup)).all()] == [b.id]
