"""Thumbnails: generated from the original on first request and kept in the object store next to it."""
import logging
from concurrent.futures import ThreadPoolExecutor
from io import BytesIO

from PIL import Image
from sqlmodel import select

from . import media_tools
from .constants import PREVIEW_JPEG_QUALITY_IMAGE, PREVIEW_SIZE, VIDEO_FRAME_TIMESTAMP
from .db_helpers import session_scope
from .layout import preview_key, snap_preview_size
from .models import Meme
from .object_store import ObjectStore

logger = logging.getLogger(__name__)


def render_preview(data: bytes, video: bool, size: int, label: str = "media") -> bytes:
    """JPEG thumbnail no larger than `size` pixels on either side, from an image or the first frame of a video."""
    if video:
        data = media_tools.extract_video_frame(data, VIDEO_FRAME_TIMESTAMP, label=label)
    img = Image.open(BytesIO(data))
    img.thumbnail((size, size), Image.Resampling.LANCZOS)
    if img.mode in ('RGBA', 'LA', 'P'):
        background = Image.new('RGB', img.size, (255, 255, 255))
        background.paste(img, mask=img.split()[-1] if img.mode in ('RGBA', 'LA') else None)
        img = background
    elif img.mode != 'RGB':
        img = img.convert('RGB')
    with BytesIO() as out:
        img.save(out, format='JPEG', quality=PREVIEW_JPEG_QUALITY_IMAGE)
        return out.getvalue()


def get_preview(store: ObjectStore, meme: Meme, size: int = PREVIEW_SIZE) -> bytes:
    """The thumbnail of `meme` at (the allowed size nearest above) `size`, made and stored if it does not exist yet.

    Raises FileNotFoundError when the original is missing from the store.
    """
    key = preview_key(meme.id, snap_preview_size(size))
    try:
        return store.get(key)
    except FileNotFoundError:
        pass

    preview = render_preview(store.get(meme.storage_key), meme.content_type.startswith("video/"),
                             snap_preview_size(size), label=meme.filename)
    try:
        store.put(key, preview, content_type="image/jpeg")
    except OSError as exc:  # serving the thumbnail matters more than caching it
        logger.warning("Could not store the preview %s: %s", key, exc)
    return preview


def pregenerate_previews(engine, store: ObjectStore, workers: int, size: int = PREVIEW_SIZE) -> int:
    """Make the thumbnails that do not exist yet, `workers` at a time; returns how many were made."""
    key_size = snap_preview_size(size)
    with session_scope(engine) as session:
        memes = session.exec(select(Meme)).all()
    missing = [m for m in memes if not store.exists(preview_key(m.id, key_size))]
    if not missing:
        return 0

    def one(meme: Meme) -> bool:
        try:
            get_preview(store, meme, size)
            return True
        except Exception:
            logger.exception("Could not make a preview for %s", meme.id)
            return False

    with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        made = sum(pool.map(one, missing))
    logger.info("Preview generation complete: %d made, %d failed", made, len(missing) - made)
    return made
