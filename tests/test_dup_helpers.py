import pytest

from llm_memedescriber.dup_helpers import get_group_members, get_groups_for_meme
from llm_memedescriber.models import DuplicateGroup, MemeDuplicateGroup

from tests._helpers import make_meme, meme_id


def _setup(session, memberships):
    """memberships: {group_index: [file names]}; creates memes, groups and links; returns ({index: group id}, {name: meme id})."""
    names = sorted({n for members in memberships.values() for n in members})
    memes = {n: make_meme(n) for n in names}
    groups = {i: DuplicateGroup() for i in memberships}
    session.add_all([*memes.values(), *groups.values()])
    session.commit()
    for i, members in memberships.items():
        for n in members:
            session.add(MemeDuplicateGroup(group_id=groups[i].id, meme_id=memes[n].id))
    session.commit()
    return {i: g.id for i, g in groups.items()}, {n: m.id for n, m in memes.items()}


def test_get_group_members_and_groups_for_meme_empty(db_session):
    session = db_session
    assert get_group_members(session, 1) == []
    assert get_groups_for_meme(session, meme_id("nope.png")) == []


def test_getters_return_members_and_groups(db_session):
    session = db_session
    groups, ids = _setup(session, {0: ["a.png", "b.png"]})

    assert set(get_group_members(session, groups[0])) == {ids["a.png"], ids["b.png"]}
    assert groups[0] in get_groups_for_meme(session, ids["a.png"])


def test_get_group_members_and_groups_with_multiple_groups(db_session):
    session = db_session
    groups, ids = _setup(session, {0: ["m.png", "n.png"], 1: ["n.png", "o.png"]})

    assert set(get_group_members(session, groups[0])) == {ids["m.png"], ids["n.png"]}
    assert set(get_group_members(session, groups[1])) == {ids["n.png"], ids["o.png"]}
    assert set(get_groups_for_meme(session, ids["n.png"])) == {groups[0], groups[1]}


def test_get_group_members_raises_on_non_int(db_session):
    with pytest.raises(TypeError):
        get_group_members(db_session, "not-an-int")


def test_get_groups_for_meme_raises_on_non_str(db_session):
    with pytest.raises(TypeError):
        get_groups_for_meme(db_session, None)
