import io
import logging
from typing import Any, Dict, List, Optional

from webdav4.client import Client

from . import media_tools
from .constants import VIDEO_FRAME_TIMESTAMP

logger = logging.getLogger(__name__)

def _remote(path: str) -> str:
    """Absolute WebDAV path for `path`."""
    return path if str(path).startswith('/') else '/' + str(path).lstrip('/')


def _raise_storage_error(exc: Exception, remote: str, verb: str) -> None:
    """Translate a webdav4/httpx failure: "not found" becomes FileNotFoundError, anything else IOError."""
    message = str(exc).lower()
    if any(x in message for x in ('404', 'not found', 'does not exist', 'resource not found')) \
            or 'notfound' in exc.__class__.__name__.lower():
        raise FileNotFoundError(f"File not found: {remote}") from exc
    raise IOError(f"Failed to {verb} {remote}: {exc}") from exc


class WebDavStorage:
    def __init__(self, base_url: str, auth: Optional[tuple] = None):
        self.client = Client(base_url, auth=auth)

    def list_files(self, path: str, recursive: bool = False) -> List[Dict[str, Any]]:
        results: List[Dict[str, Any]] = []
        entries = self.client.ls(path)
        for entry in entries:
            if isinstance(entry, dict):
                rel = entry.get('name') or entry.get('href')
                if rel is None:
                    continue
                rel = str(rel)
                full_path = rel if rel.startswith('/') else path.rstrip('/') + '/' + rel.lstrip('/')
                name = rel.rstrip('/').split('/')[-1]
                typ = entry.get('type') or entry.get('resource_type')
                is_dir = None
                if typ is not None:
                    is_dir = str(typ).lower() == 'directory'
            elif isinstance(entry, str):
                rel = entry
                full_path = rel if rel.startswith('/') else path.rstrip('/') + '/' + rel.lstrip('/')
                name = full_path.rstrip('/').split('/')[-1]
                is_dir = None
            else:
                continue

            if is_dir is None:
                is_dir = str(full_path).endswith('/')

            meta = {
                'path': full_path,
                'name': name,
                'is_dir': is_dir,
            }
            try:
                if isinstance(entry, dict):
                    for k in ('getlastmodified', 'modified', 'creationdate', 'getcreationdate', 'getcontentlength', 'size'):
                        if k in entry and entry.get(k) is not None:
                            if k == 'getcontentlength':
                                try:
                                    meta['size'] = int(entry.get(k))
                                except (ValueError, TypeError):
                                    meta['size'] = 0
                            else:
                                meta[k] = entry.get(k)
            except Exception:
                pass
            results.append(meta)

            if recursive and meta['is_dir']:
                try:
                    subresults = self.list_files(full_path, recursive=recursive)
                    results.extend(subresults)
                except Exception as exc:
                    logger.warning("Could not list %s, its files are missing from this listing: %s", full_path, exc)

        return results

    def download_file(self, path: str) -> bytes:
        remote = _remote(path)
        try:
            with self.client.open(remote, mode='rb') as f:
                data = f.read()
        except FileNotFoundError:
            raise
        except Exception as exc:
            _raise_storage_error(exc, remote, "download")
        if isinstance(data, str):
            return data.encode('utf-8')
        return data

    def stream_file(self, path: str, chunk_size: int = 2**22):
        """Stream file from WebDAV in chunks. Yields file_size first, then bytes chunks."""
        remote = _remote(path)
        from webdav4.stream import IterStream
        iter_stream = IterStream(self.client, self.client.join_url(remote), chunk_size=chunk_size)
        try:
            iter_stream.__enter__()
            yield iter_stream.size
            while True:
                chunk = iter_stream.read(chunk_size)
                if not chunk:
                    break
                yield chunk
        except FileNotFoundError:
            raise
        except Exception as exc:
            _raise_storage_error(exc, remote, "stream")
        finally:
            try:
                iter_stream.close()
            except Exception:
                pass

    def upload_fileobj(self, path: str, data: bytes, overwrite: bool = True) -> None:
        try:
            self.client.upload_fileobj(io.BytesIO(data), _remote(path), overwrite=overwrite)
        except FileNotFoundError:
            raise
        except Exception as exc:
            raise IOError(f"Failed to upload {path}: {exc}") from exc

    def open(self, path: str, mode: str = 'rb'):
        remote = _remote(path)
        return self.client.open(remote, mode=mode)

    def delete_file(self, path: str) -> None:
        """Delete a file from WebDAV storage."""
        remote = _remote(path)
        try:
            self.client.remove(remote)
        except FileNotFoundError:
            raise
        except Exception as exc:
            _raise_storage_error(exc, remote, "delete")

    def extract_video_frame(self, video_path: str, timestamp: float = VIDEO_FRAME_TIMESTAMP) -> bytes:
        """JPEG of one frame of the video at `video_path` (FileNotFoundError if missing, IOError if ffmpeg fails)."""
        return media_tools.extract_video_frame(self.download_file(video_path), timestamp, label=video_path)

    def transcode_mkv_to_mp4(self, mkv_path: str) -> tuple[bytes, str]:
        """(MP4 bytes, new file name with the .mp4 extension) for the MKV at `mkv_path`."""
        mp4_data = media_tools.transcode_mkv_to_mp4(self.download_file(mkv_path), label=mkv_path)
        base_name = mkv_path.rsplit('.', 1)[0] if '.' in mkv_path else mkv_path
        return mp4_data, f"{base_name}.mp4"
