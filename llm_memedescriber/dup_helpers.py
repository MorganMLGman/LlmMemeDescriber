from typing import List
from sqlmodel import select

from .models import MemeDuplicateGroup


def get_group_members(session, group_id: int) -> List[str]:
    """Ids of the memes in a duplicate group."""
    if not isinstance(group_id, int):
        raise TypeError("group_id must be an int")
    rows = session.exec(select(MemeDuplicateGroup).where(MemeDuplicateGroup.group_id == group_id)).all()
    return [r.meme_id for r in rows]


def get_groups_for_meme(session, meme_id: str) -> List[int]:
    if not isinstance(meme_id, str):
        raise TypeError("meme_id must be a str")
    rows = session.exec(select(MemeDuplicateGroup).where(MemeDuplicateGroup.meme_id == meme_id)).all()
    return [r.group_id for r in rows]
