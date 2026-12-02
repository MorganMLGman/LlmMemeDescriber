"""Where things live in the object store.

Everything sits under one of four prefixes: inbox/ (files waiting to be ingested), originals/ (the library, one
object per meme), previews/ (thumbnails, disposable) and rejected/ (inbox files that could not be ingested, kept
for the operator to look at).
"""
from typing import List

from .constants import PREVIEW_SIZES
from .object_store import ObjectStore

INBOX_PREFIX = "inbox/"
ORIGINALS_PREFIX = "originals/"
PREVIEWS_PREFIX = "previews/"
REJECTED_PREFIX = "rejected/"
UPLOADS_PREFIX = "inbox/uploads/"  # inbox files the app wrote itself, atomically: ready at once, no settle wait



def original_key(meme_id: str, extension: str) -> str:
    """Object key of a meme's file: fanned out over two directory levels so no folder grows huge."""
    return f"{ORIGINALS_PREFIX}{meme_id[:2]}/{meme_id[2:4]}/{meme_id}.{extension}"


def preview_key(meme_id: str, size: int) -> str:
    return f"{PREVIEWS_PREFIX}{meme_id}_{size}.jpg"


def snap_preview_size(size: int) -> int:
    """The smallest allowed thumbnail width that is at least `size` (the largest one for anything bigger)."""
    return next((allowed for allowed in PREVIEW_SIZES if allowed >= size), PREVIEW_SIZES[-1])


def preview_keys(store: ObjectStore, meme_id: str) -> List[str]:
    return [o.key for o in store.list(f"{PREVIEWS_PREFIX}{meme_id}_")]


def delete_meme_files(store: ObjectStore, meme_id: str, storage_key: str) -> None:
    """Remove a meme's original and all its thumbnails from the store."""
    for key in preview_keys(store, meme_id):
        store.delete(key)
    store.delete(storage_key)
