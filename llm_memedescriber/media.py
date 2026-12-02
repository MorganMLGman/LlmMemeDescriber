"""Serving a meme's bytes over HTTP."""
import logging

from fastapi import HTTPException
from fastapi.responses import StreamingResponse

from .models import Meme
from .object_store import ObjectStore, StorageError

logger = logging.getLogger(__name__)


def stream_meme(store: ObjectStore, meme: Meme) -> StreamingResponse:
    """The original file as a streaming response; the store is read in chunks, never held in memory whole."""
    try:
        chunks = store.stream(meme.storage_key)
    except FileNotFoundError:
        logger.warning("The file of meme %s is missing from the store (%s)", meme.id, meme.storage_key)
        raise HTTPException(status_code=404, detail='File not found in storage')
    except StorageError as exc:
        logger.error("Storage error for %s: %s", meme.id, exc)
        raise HTTPException(status_code=503, detail='Storage error')
    return StreamingResponse(chunks, media_type=meme.content_type, headers={"Content-Length": str(meme.size)})
