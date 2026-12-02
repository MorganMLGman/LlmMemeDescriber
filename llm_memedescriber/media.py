"""Helpers for serving media bytes: MIME types, streaming and async preview generation."""
import logging
from typing import Any

from fastapi import HTTPException
from fastapi.responses import StreamingResponse

from .constants import _get_extension
from .preview_helpers import async_generate_preview

logger = logging.getLogger(__name__)


_MIME_TYPES = {
    'jpg': 'image/jpeg',
    'jpeg': 'image/jpeg',
    'png': 'image/png',
    'webp': 'image/webp',
    'gif': 'image/gif',
    'bmp': 'image/bmp',
    'tiff': 'image/tiff',
    'mp4': 'video/mp4',
    'webm': 'video/webm',
    'mov': 'video/quicktime',
    'mkv': 'video/x-matroska',
    'avi': 'video/x-msvideo',
    'flv': 'video/x-flv',
}


def get_mime_type(ext: str) -> str:
    """MIME type for a file extension (without the dot)."""
    return _MIME_TYPES.get(ext.lower(), 'application/octet-stream')


async def aget_or_generate_preview(filename: str, is_vid: bool, storage: Any, size: int = 300) -> bytes:
    """Async wrapper for preview generation that uses storage async methods when available."""
    try:
        return await async_generate_preview(filename, is_vid, storage, size=size)
    except FileNotFoundError:
        logger.info('File not found: %s', filename)
        raise HTTPException(status_code=404, detail='File not found in storage')
    except HTTPException:
        raise
    except Exception as exc:
        logger.exception('Storage/FFmpeg error for %s: %s', filename, exc)
        raise HTTPException(status_code=503, detail='Storage/FFmpeg error')


async def stream_from_storage(storage, filename: str):
    """Create a StreamingResponse that streams file from storage in chunks."""
    ext = _get_extension(filename)
    ctype = get_mime_type(ext)
    stream_gen = storage.async_stream_file(filename)
    file_size = await stream_gen.__anext__()
    headers = {}
    if file_size is not None:
        headers["Content-Length"] = str(file_size)

    async def chunk_generator():
        async for chunk in stream_gen:
            yield chunk

    return StreamingResponse(chunk_generator(), media_type=ctype, headers=headers)
