"""Object storage for meme files: one small interface, a local-disk and an S3 implementation.

A key is a relative, '/'-separated name such as ``originals/ab/cd/abcd….jpg``. Missing objects raise
FileNotFoundError, any other backend failure raises StorageError (an OSError), a malformed key raises InvalidKey.
All calls block; callers that must not block the event loop run them in a worker thread.
"""
import abc
import contextlib
import datetime
import logging
import os
import secrets
import shutil
import stat
from dataclasses import dataclass
from typing import BinaryIO, Iterator, Optional, Union

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

logger = logging.getLogger(__name__)

CHUNK_SIZE = 1024 * 1024
MAX_KEY_BYTES = 1024  # S3's limit; the local backend keeps to it so a key valid in one is valid in the other
PARTIAL_PREFIX = ".part-"  # in-flight local writes; never listed
_MISSING_CODES = {"NoSuchKey", "404", "NotFound"}


class StorageError(OSError):
    """The backend failed (permissions, network, credentials, full disk...)."""


class InvalidKey(ValueError):
    """The key is not a plain relative path: empty, absolute, or containing empty, '.' or '..' segments."""


@dataclass(frozen=True)
class ObjectInfo:
    key: str
    size: int
    last_modified: datetime.datetime  # timezone-aware, UTC


def validate_key(key: str) -> str:
    """The key itself when it is a safe relative '/'-separated path; InvalidKey otherwise."""
    if not isinstance(key, str) or not key:
        raise InvalidKey("A key must be a non-empty string")
    if len(key.encode("utf-8", errors="replace")) > MAX_KEY_BYTES:
        raise InvalidKey(f"A key must be at most {MAX_KEY_BYTES} bytes")
    if "\x00" in key or "\\" in key:
        raise InvalidKey(f"Key contains a forbidden character: {key!r}")
    parts = key.split("/")
    if any(part in ("", ".", "..") for part in parts):
        raise InvalidKey(f"Key must be a relative path without empty, '.' or '..' segments: {key!r}")
    if any(part.startswith(PARTIAL_PREFIX) for part in parts):
        raise InvalidKey(f"Key segments must not start with {PARTIAL_PREFIX!r} (reserved for in-flight writes): {key!r}")
    return key


def _validate_prefix(prefix: str) -> str:
    """A listing prefix: like a key, but it may be empty and may end in '/' or stop mid-name."""
    if not isinstance(prefix, str):
        raise InvalidKey("A prefix must be a string")
    if prefix:
        validate_key(prefix[:-1] if prefix.endswith("/") else prefix)
    return prefix


def _utc(timestamp: float) -> datetime.datetime:
    return datetime.datetime.fromtimestamp(timestamp, datetime.timezone.utc)


class ObjectStore(abc.ABC):
    @abc.abstractmethod
    def put(self, key: str, data: Union[bytes, BinaryIO], content_type: Optional[str] = None) -> None:
        """Store `data` (bytes or a readable binary file) under `key`, replacing any object there.

        `content_type` is recorded by S3 and ignored on disk (the key's extension says it there)."""

    @abc.abstractmethod
    def get(self, key: str) -> bytes:
        """The whole object."""

    @abc.abstractmethod
    def stream(self, key: str, chunk_size: int = CHUNK_SIZE) -> Iterator[bytes]:
        """The object in chunks. A missing object raises here, not on the first chunk."""

    @abc.abstractmethod
    def stat(self, key: str) -> ObjectInfo:
        """Size and modification time of the object."""

    @abc.abstractmethod
    def delete(self, key: str) -> None:
        """Remove the object; removing one that does not exist is not an error."""

    @abc.abstractmethod
    def list(self, prefix: str = "") -> Iterator[ObjectInfo]:
        """Objects whose key starts with `prefix` (a plain string prefix, like S3), in no particular order."""

    @abc.abstractmethod
    def check(self) -> None:
        """Raise StorageError unless the store is reachable and writable. For startup, so a typo fails at once."""

    def exists(self, key: str) -> bool:
        try:
            self.stat(key)
        except FileNotFoundError:
            return False
        return True


class LocalObjectStore(ObjectStore):
    """Objects are files under `root`. Writes go to a temporary file in the same directory and are renamed into
    place, so a reader never sees a half-written object and a crash leaves no partial one under its real key."""

    def __init__(self, root: str):
        self.root = os.path.realpath(root)
        try:
            os.makedirs(self.root, exist_ok=True)
        except OSError as exc:
            raise StorageError(f"Cannot create the media directory {root}: {exc}") from exc

    def _path(self, key: str) -> str:
        path = os.path.realpath(os.path.join(self.root, validate_key(key)))
        if os.path.commonpath([self.root, path]) != self.root:
            raise InvalidKey(f"Key resolves outside the media directory: {key!r}")  # e.g. through a symlink
        return path

    def put(self, key, data, content_type=None):
        path = self._path(key)
        directory = os.path.dirname(path)
        partial = os.path.join(directory, f"{PARTIAL_PREFIX}{secrets.token_hex(8)}")
        try:
            os.makedirs(directory, exist_ok=True)
            with open(partial, "wb") as out:
                if isinstance(data, (bytes, bytearray, memoryview)):
                    out.write(data)
                else:
                    shutil.copyfileobj(data, out, CHUNK_SIZE)
                out.flush()
                os.fsync(out.fileno())
            os.replace(partial, path)
        except BaseException as exc:
            with contextlib.suppress(OSError):
                os.unlink(partial)
            if isinstance(exc, OSError) and not isinstance(exc, StorageError):
                raise StorageError(f"Failed to write {key}: {exc}") from exc
            raise

    def get(self, key):
        path = self._path(key)
        try:
            with open(path, "rb") as f:
                return f.read()
        except (FileNotFoundError, IsADirectoryError, NotADirectoryError) as exc:
            raise FileNotFoundError(f"No such object: {key}") from exc
        except OSError as exc:
            raise StorageError(f"Failed to read {key}: {exc}") from exc

    def stream(self, key, chunk_size=CHUNK_SIZE):
        path = self._path(key)
        try:
            f = open(path, "rb")
        except (FileNotFoundError, IsADirectoryError, NotADirectoryError) as exc:
            raise FileNotFoundError(f"No such object: {key}") from exc
        except OSError as exc:
            raise StorageError(f"Failed to read {key}: {exc}") from exc

        def chunks():
            with f:
                try:
                    while chunk := f.read(chunk_size):
                        yield chunk
                except OSError as exc:
                    raise StorageError(f"Failed to read {key}: {exc}") from exc
        return chunks()

    def stat(self, key):
        path = self._path(key)
        try:
            st = os.stat(path)
        except (FileNotFoundError, NotADirectoryError) as exc:
            raise FileNotFoundError(f"No such object: {key}") from exc
        except OSError as exc:
            raise StorageError(f"Failed to stat {key}: {exc}") from exc
        if not os.path.isfile(path):
            raise FileNotFoundError(f"No such object: {key}")
        return ObjectInfo(key, st.st_size, _utc(st.st_mtime))

    def delete(self, key):
        try:
            os.unlink(self._path(key))
        except (FileNotFoundError, IsADirectoryError, NotADirectoryError):
            pass
        except OSError as exc:
            raise StorageError(f"Failed to delete {key}: {exc}") from exc

    def list(self, prefix=""):
        _validate_prefix(prefix)
        start = prefix.rsplit("/", 1)[0] if "/" in prefix else ""
        top = self._path(start) if start else self.root  # also refuses a prefix that is a symlink out of the root
        for directory, subdirs, files in os.walk(top, onerror=self._walk_failed):
            subdirs[:] = [d for d in subdirs if not os.path.islink(os.path.join(directory, d))]
            for name in files:
                full = os.path.join(directory, name)
                if name.startswith(PARTIAL_PREFIX):
                    continue
                key = os.path.relpath(full, self.root).replace(os.sep, "/")
                if not key.startswith(prefix):
                    continue
                try:
                    st = os.lstat(full)
                except FileNotFoundError:
                    continue  # deleted while listing
                except OSError as exc:
                    raise StorageError(f"Failed to list: {exc}") from exc
                # Only regular files are objects: a symlink (get/stat refuse those) or a directory that took the
                # name of a deleted file while we were walking is not one.
                if stat.S_ISREG(st.st_mode):
                    yield ObjectInfo(key, st.st_size, _utc(st.st_mtime))

    @staticmethod
    def _walk_failed(exc: OSError) -> None:
        # A missing directory, or a prefix running through a file, is just an empty listing.
        if not isinstance(exc, (FileNotFoundError, NotADirectoryError)):
            raise StorageError(f"Failed to list: {exc}") from exc

    def check(self):
        probe = os.path.join(self.root, f"{PARTIAL_PREFIX}check-{secrets.token_hex(4)}")
        try:
            with open(probe, "wb") as f:
                f.write(b"ok")
            os.unlink(probe)
        except OSError as exc:
            raise StorageError(f"The media directory {self.root} is not writable: {exc}") from exc


class S3ObjectStore(ObjectStore):
    """Objects in an S3 bucket (AWS, or anything speaking the S3 API via `endpoint_url`, e.g. MinIO).

    `prefix` places every key under a folder of the bucket. Credentials fall back to boto3's usual chain
    (environment, instance role...) when `access_key_id` is not given.
    """

    def __init__(self, bucket: str, prefix: str = "", endpoint_url: Optional[str] = None,
                 region: Optional[str] = None, access_key_id: Optional[str] = None,
                 secret_access_key: Optional[str] = None, client=None):
        self.bucket = bucket
        self.prefix = prefix.strip("/") + "/" if prefix.strip("/") else ""
        self.client = client or boto3.client(
            "s3", endpoint_url=endpoint_url or None, region_name=region or None,
            aws_access_key_id=access_key_id or None, aws_secret_access_key=secret_access_key or None,
            config=Config(retries={"max_attempts": 5, "mode": "standard"}, connect_timeout=5, read_timeout=60,
                          # Self-hosted servers usually have no wildcard DNS for bucket.host names.
                          s3={"addressing_style": "path" if endpoint_url else "auto"}))

    def _full(self, key: str) -> str:
        return self.prefix + validate_key(key)

    @staticmethod
    def _fail(exc: Exception, key: str, verb: str):
        if isinstance(exc, ClientError) and exc.response.get("Error", {}).get("Code") in _MISSING_CODES:
            raise FileNotFoundError(f"No such object: {key}") from exc
        raise StorageError(f"Failed to {verb} {key}: {exc}") from exc

    def put(self, key, data, content_type=None):
        extra = {"ContentType": content_type} if content_type else {}
        try:
            if isinstance(data, (bytes, bytearray, memoryview)):
                self.client.put_object(Bucket=self.bucket, Key=self._full(key), Body=bytes(data), **extra)
            else:
                self.client.upload_fileobj(data, self.bucket, self._full(key), ExtraArgs=extra or None)
        except (ClientError, BotoCoreError) as exc:
            self._fail(exc, key, "write")

    def _open(self, key: str):
        try:
            return self.client.get_object(Bucket=self.bucket, Key=self._full(key))["Body"]
        except (ClientError, BotoCoreError) as exc:
            self._fail(exc, key, "read")

    def get(self, key):
        body = self._open(key)
        try:
            return body.read()
        except (BotoCoreError, OSError) as exc:
            self._fail(exc, key, "read")
        finally:
            body.close()

    def stream(self, key, chunk_size=CHUNK_SIZE):
        body = self._open(key)

        def chunks():
            try:
                yield from body.iter_chunks(chunk_size)
            except (BotoCoreError, OSError) as exc:
                self._fail(exc, key, "read")
            finally:
                body.close()
        return chunks()

    def stat(self, key):
        try:
            head = self.client.head_object(Bucket=self.bucket, Key=self._full(key))
        except (ClientError, BotoCoreError) as exc:
            self._fail(exc, key, "stat")
        return ObjectInfo(key, head["ContentLength"], head["LastModified"].astimezone(datetime.timezone.utc))

    def delete(self, key):
        try:
            self.client.delete_object(Bucket=self.bucket, Key=self._full(key))
        except (ClientError, BotoCoreError) as exc:
            try:
                self._fail(exc, key, "delete")
            except FileNotFoundError:
                pass  # AWS answers 204 for a missing key; some S3-compatible servers answer 404

    def list(self, prefix=""):
        _validate_prefix(prefix)
        try:
            pages = self.client.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=self.prefix + prefix)
            for page in pages:
                for item in page.get("Contents", []):
                    if item["Key"].endswith("/"):
                        continue  # a console-created "folder" marker, not an object
                    yield ObjectInfo(item["Key"][len(self.prefix):], item["Size"],
                                     item["LastModified"].astimezone(datetime.timezone.utc))
        except (ClientError, BotoCoreError) as exc:
            raise StorageError(f"Failed to list {prefix!r}: {exc}") from exc

    def check(self):
        try:
            self.client.head_bucket(Bucket=self.bucket)
        except (ClientError, BotoCoreError) as exc:
            raise StorageError(f"S3 bucket {self.bucket!r} is not reachable: {exc}") from exc


def build_object_store(settings) -> ObjectStore:
    """The store the settings ask for (STORAGE_BACKEND=local|s3)."""
    if settings.storage_backend == "s3":
        def secret(value):
            return value.get_secret_value() if value else None
        return S3ObjectStore(settings.s3_bucket, prefix=settings.s3_prefix, endpoint_url=settings.s3_endpoint_url,
                             region=settings.s3_region, access_key_id=secret(settings.s3_access_key_id),
                             secret_access_key=secret(settings.s3_secret_access_key))
    return LocalObjectStore(settings.media_dir)
