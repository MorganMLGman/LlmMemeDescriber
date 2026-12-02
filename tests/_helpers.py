"""Shared test helpers for image and DB utilities used across tests."""
import os
import subprocess
import time
import uuid
from pathlib import Path
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
import psycopg
import pytest
from fastapi.testclient import TestClient
from sqlalchemy.engine import make_url
from sqlmodel import Session
from cryptography import x509
from cryptography.x509.oid import NameOID
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.hazmat.backends import default_backend

from llm_memedescriber.db import create_db_engine, run_migrations


DATA_DIR = Path(__file__).parent / "data"
PG_IMAGE = "postgres:17-alpine"


def _libpq_url(url, database: str) -> str:
    """`url` (any SQLAlchemy URL) pointing at `database`, in the plain `postgresql://` form psycopg connects with."""
    return url.set(drivername="postgresql", database=database).render_as_string(hide_password=False)


def _sqlalchemy_url(url, database: str) -> str:
    return url.set(drivername="postgresql+psycopg", database=database).render_as_string(hide_password=False)


def _start_container() -> tuple[str, str]:
    """Start a throwaway Postgres; returns (container id, server URL). The caller must remove the container."""
    container = subprocess.run(
        ["docker", "run", "-d", "--rm", "-e", "POSTGRES_PASSWORD=test", "-p", "127.0.0.1::5432",
         "--tmpfs", "/var/lib/postgresql/data", PG_IMAGE,
         "postgres", "-c", "fsync=off", "-c", "synchronous_commit=off", "-c", "full_page_writes=off"],
        check=True, capture_output=True, text=True).stdout.strip()
    try:
        mapping = subprocess.run(["docker", "port", container, "5432/tcp"], check=True,
                                 capture_output=True, text=True).stdout.splitlines()[0]
    except (subprocess.CalledProcessError, IndexError):
        subprocess.run(["docker", "rm", "-f", container], capture_output=True)
        raise
    return container, f"postgresql://postgres:test@127.0.0.1:{mapping.rsplit(':', 1)[1]}/postgres"


@pytest.fixture(scope="session")
def pg_server():
    """Server URL (an SQLAlchemy URL object) the tests may create databases on.

    TEST_DATABASE_URL (CI service container) wins; otherwise a throwaway docker container is started for the run.
    Each run migrates its own template database, so concurrent runs against one server do not collide.
    """
    container = None
    configured = os.environ.get("TEST_DATABASE_URL")
    if configured:
        url = make_url(configured)
    else:
        try:
            container, started = _start_container()
        except (OSError, subprocess.CalledProcessError, IndexError) as exc:
            pytest.fail("No Postgres for the tests: set TEST_DATABASE_URL or make docker available "
                        f"({exc}: {getattr(exc, 'stderr', '')})", pytrace=False)
        url = make_url(started)

    template = f"memes_template_{uuid.uuid4().hex[:8]}"
    try:
        deadline = time.monotonic() + 60
        while True:
            try:
                psycopg.connect(_libpq_url(url, url.database or "postgres"), connect_timeout=2).close()
                break
            except psycopg.OperationalError:
                if time.monotonic() > deadline:
                    raise
                time.sleep(0.3)

        # One database with the migrated schema; every test gets a cheap copy of it.
        with psycopg.connect(_libpq_url(url, url.database or "postgres"), autocommit=True) as admin:
            admin.execute(f"CREATE DATABASE {template}")
        run_migrations(_sqlalchemy_url(url, template))
        yield SimpleNamespace(url=url, template=template)
    finally:
        try:
            with psycopg.connect(_libpq_url(url, url.database or "postgres"), autocommit=True) as admin:
                admin.execute(f"DROP DATABASE IF EXISTS {template} WITH (FORCE)")
        except psycopg.Error:
            pass
        if container:
            subprocess.run(["docker", "rm", "-f", container], capture_output=True)


@pytest.fixture
def make_database(pg_server):
    """Factory `make_database(migrated=True)` -> SQLAlchemy URL of a fresh database, dropped after the test.

    migrated=False gives an empty database (for migration tests).
    """
    created = []
    admin_url = _libpq_url(pg_server.url, pg_server.url.database or "postgres")

    def make(migrated: bool = True) -> str:
        name = f"t_{uuid.uuid4().hex[:12]}"
        with psycopg.connect(admin_url, autocommit=True) as admin:
            admin.execute(f"CREATE DATABASE {name}" + (f" TEMPLATE {pg_server.template}" if migrated else ""))
        created.append(name)
        return _sqlalchemy_url(pg_server.url, name)

    yield make
    with psycopg.connect(admin_url, autocommit=True) as admin:
        for name in created:
            admin.execute(f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")


@pytest.fixture
def make_engine(make_database):
    """Factory `make_engine()` -> an engine on a fresh migrated database; all engines are disposed after the test."""
    engines = []

    def make():
        engine = create_db_engine(make_database())
        engines.append(engine)
        return engine

    yield make
    for engine in engines:
        engine.dispose()


@pytest.fixture
def db_engine(make_engine):
    return make_engine()


@pytest.fixture
def db_session(db_engine):
    """A session on a fresh migrated Postgres database."""
    with Session(db_engine) as session:
        yield session


def load_test_image_bytes(name: str) -> bytes:
    path = DATA_DIR / name
    with open(path, "rb") as f:
        return f.read()


@pytest.fixture
def load_test_image():
    """Fixture that returns a callable to load test images by name."""
    def _loader(name: str) -> bytes:
        return load_test_image_bytes(name)
    return _loader


@pytest.fixture
def fake_storage_factory():
    def _make(fail_on=None):
        return FakeDeleteStorage(fail_on=fail_on)
    return _make


@pytest.fixture
def fake_client_factory():
    def _make(mapping):
        return FakeClient(mapping)
    return _make


@pytest.fixture
def fake_client_open_factory():
    def _make(content=None, raise_on_open=False):
        return FakeClientOpen(content=content, raise_on_open=raise_on_open)
    return _make


@pytest.fixture
def fake_upload_client_factory():
    def _make(fail_times=0, fail_exc=None):
        return FakeUploadClient(fail_times=fail_times, fail_exc=fail_exc)
    return _make


@pytest.fixture
def caplog_set_level(caplog):
    def _set(level, logger=None):
        if logger:
            caplog.set_level(level, logger=logger)
        else:
            caplog.set_level(level)
    return _set


def mask_ones_val(k: int) -> int:
    if k <= 0:
        return 0
    return (1 << k) - 1


def hex_from_val(val: int) -> str:
    return f"{val & ((1 << 64) - 1):016x}"


def hex_ones(k: int, shift: int = 0) -> str:
    val = mask_ones_val(k) << shift
    return hex_from_val(val)


class FakeDeleteStorage:
    def __init__(self, fail_on=None):
        self.deleted = []
        self.fail_on = set(fail_on or [])

    def delete_file(self, name):
        if name in self.fail_on:
            raise IOError("storage failure")  # what WebDavStorage raises for every failure
        self.deleted.append(name)

class FakeStorage:
    def __init__(self, content: bytes = None):
        self.content = content
        self.download_calls = 0
        self.extract_calls = 0

    def download_file(self, filename):
        self.download_calls += 1
        return self.content

    def extract_video_frame(self, filename, timestamp=1.0):
        self.extract_calls += 1
        return self.content


class AsyncFakeStorage(FakeStorage):
    async def async_download_file(self, filename):
        self.download_calls += 1
        return self.content

    async def async_extract_video_frame(self, filename, timestamp=1.0):
        self.extract_calls += 1
        return self.content


@pytest.fixture
def fake_storage_content_factory():
    def _make(content=None):
        return FakeStorage(content=content)
    return _make


@pytest.fixture
def fake_async_storage_factory():
    def _make(content=None):
        return AsyncFakeStorage(content=content)
    return _make


class FakeClient:
    def __init__(self, mapping, file_contents=None, raise_on_open=False, upload_fail_exc=None, remove_fail_exc=None):
        """Simple fake client for directory listings and basic file ops.

        mapping: dict used for ls(path) -> list
        file_contents: dict mapping path -> content (bytes or str) for open()
        raise_on_open: if True, open() raises RuntimeError
        upload_fail_exc: exception instance to raise from upload_fileobj
        remove_fail_exc: exception instance to raise from remove
        """
        self.mapping = mapping
        self.file_contents = file_contents or {}
        self.raise_on_open = raise_on_open
        self.upload_fail_exc = upload_fail_exc
        self.remove_fail_exc = remove_fail_exc
        self.open_calls = []
        self.last_uploaded = None

    def ls(self, path):
        if path == "RAISE":
            raise RuntimeError("boom")
        return self.mapping.get(path, [])

    def open(self, path, mode='r'):
        self.open_calls.append((path, mode))
        if self.raise_on_open:
            raise RuntimeError("open fail")
        if path not in self.file_contents:
            raise FileNotFoundError('not found')
        content = self.file_contents[path]
        if isinstance(content, (bytes, bytearray)):
            from io import BytesIO
            return BytesIO(content)
        from io import StringIO
        return StringIO(content)

    def upload_fileobj(self, fileobj, target_path, overwrite=True):
        if self.upload_fail_exc is not None:
            raise self.upload_fail_exc
        data = fileobj.read()
        if isinstance(data, str):
            data = data.encode('utf-8')
        self.last_uploaded = (target_path, data)
        return True

    def remove(self, path):
        if self.remove_fail_exc is not None:
            raise self.remove_fail_exc
        if path not in self.mapping and path not in self.file_contents:
            raise FileNotFoundError('not found')
        self.file_contents.pop(path, None)
        self.mapping.pop(path, None)
        return True


class FakeClientOpen:
    def __init__(self, content=None, raise_on_open=False):
        self.content = content
        self.raise_on_open = raise_on_open
        self.open_calls = []

    def open(self, path, mode='r'):
        self.open_calls.append((path, mode))
        if self.raise_on_open:
            raise RuntimeError("open fail")
        if isinstance(self.content, (bytes, bytearray)):
            from io import BytesIO
            return BytesIO(self.content)
        from io import StringIO
        return StringIO(self.content if self.content is not None else "")


class FakeUploadClient:
    def __init__(self, fail_times=0, fail_exc=None):
        self.fail_times = fail_times
        self.fail_exc = fail_exc
        self.calls = 0
        self.last_uploaded = None

    def upload_fileobj(self, fileobj, target_path, overwrite=True):
        self.calls += 1
        data = fileobj.read()
        if isinstance(data, str):
            data = data.encode('utf-8')
        self.last_uploaded = (target_path, data)
        if self.calls <= self.fail_times:
            if self.fail_exc is not None:
                raise self.fail_exc
            raise Exception('Locked or temporarily unavailable (423)')
        return True


def snapshot_logging():
    import logging
    root = logging.getLogger()
    snapshot = {
        'root_level': root.level,
        'root_handlers': list(root.handlers),
        'levels': {},
        'handlers': {},
    }
    names = ['alembic', 'alembic.runtime', 'google_genai', 'google_genai.models', 'uvicorn', 'uvicorn.error']
    for n in names:
        lg = logging.getLogger(n)
        snapshot['levels'][n] = lg.level
        snapshot['handlers'][n] = list(lg.handlers)
    return snapshot


def restore_logging(snapshot):
    import logging
    root = logging.getLogger()
    root.handlers[:] = []
    for h in snapshot['root_handlers']:
        root.addHandler(h)
    root.setLevel(snapshot['root_level'])

    for n, lvl in snapshot['levels'].items():
        lg = logging.getLogger(n)
        lg.setLevel(lvl)
        lg.handlers[:] = []
        for h in snapshot['handlers'][n]:
            lg.addHandler(h)


def make_fake_open(secret_path: str, secret_content: str):
    import builtins, io, os
    real_open = builtins.open

    def fake_open(path, mode='r', encoding=None, *args, **kwargs):
        if os.path.normpath(path) == os.path.normpath(secret_path):
            return io.StringIO(secret_content)
        return real_open(path, mode, encoding=encoding, *args, **kwargs)

    return fake_open


def setup_oidc_secrets_monkeypatch(monkeypatch, secrets_dict):
    """Setup monkeypatch for multiple OIDC secrets.
    
    Args:
        monkeypatch: pytest monkeypatch fixture
        secrets_dict: Dict mapping secret paths to their content
                     e.g., {'/run/secrets/oidc_client_secret': 'secret123', ...}
    """
    import builtins, io, os
    real_open = builtins.open
    
    def isfile(p):
        return os.path.normpath(p) in [os.path.normpath(path) for path in secrets_dict.keys()]
    
    def fake_open(path, mode='r', encoding=None, *args, **kwargs):
        norm = os.path.normpath(path)
        for secret_path, content in secrets_dict.items():
            if norm == os.path.normpath(secret_path):
                return io.StringIO(content)
        return real_open(path, mode, encoding=encoding, *args, **kwargs)
    
    monkeypatch.setattr(os.path, "isfile", isfile)
    monkeypatch.setattr(builtins, "open", fake_open)


def create_oidc_settings(override_dict=None):
    """Create a Settings instance with standard OIDC configuration.

    Args:
        override_dict: Optional dict to override default OIDC settings

    Returns:
        Settings instance with OIDC enabled and default values
    """
    from llm_memedescriber.config import Settings

    defaults = {
        'oidc_enabled': True,
        'oidc_provider_url': 'https://auth.example.com',
        'oidc_client_id': 'client123',
        'oidc_client_secret': 'env-client-secret',
        'oidc_redirect_uri': 'https://app.example.com/callback',
        'jwt_secret': 'env-jwt-secret',
        'csrf_secret': 'test-csrf-secret',  # Required for CSRF protection when auth is enabled
    }

    if override_dict:
        defaults.update(override_dict)

    return Settings(**defaults)


def create_memes(session, items, model=None):
    """Create multiple model instances from dicts; defaults to Meme if model not provided."""
    if model is None:
        from llm_memedescriber.models import Meme
        model = Meme
    objs = [model(**i) for i in items]
    session.add_all(objs)
    return objs


def set_caplog_level(caplog, level, logger=None):
    if logger:
        caplog.set_level(level, logger=logger)
    else:
        caplog.set_level(level)

def create_test_cert(
    cert_path: str,
    key_path: str,
    days_valid: int = 365,
    self_signed: bool = True,
    issuer_cn: str | None = None,
) -> tuple[str, str]:
    """Helper to create a test certificate.
    
    Args:
        cert_path: Path where certificate should be written
        key_path: Path where private key should be written
        days_valid: Number of days certificate is valid (negative for expired)
        self_signed: Whether certificate is self-signed
        issuer_cn: Common name for issuer (if not self-signed)
    
    Returns:
        Tuple of (cert_path, key_path)
    """
    private_key = rsa.generate_private_key(
        public_exponent=65537, key_size=2048, backend=default_backend()
    )

    subject = x509.Name(
        [
            x509.NameAttribute(NameOID.COUNTRY_NAME, "US"),
            x509.NameAttribute(NameOID.STATE_OR_PROVINCE_NAME, "Test"),
            x509.NameAttribute(NameOID.LOCALITY_NAME, "Test"),
            x509.NameAttribute(NameOID.ORGANIZATION_NAME, "Test"),
            x509.NameAttribute(NameOID.COMMON_NAME, "test.example.com"),
        ]
    )

    issuer = subject if self_signed else x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, issuer_cn or "CA")])

    if days_valid < 0:
        not_valid_before = datetime.now(timezone.utc) + timedelta(days=days_valid * 2)
        not_valid_after = datetime.now(timezone.utc) + timedelta(days=days_valid)
    else:
        not_valid_before = datetime.now(timezone.utc)
        not_valid_after = datetime.now(timezone.utc) + timedelta(days=days_valid)

    cert = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(issuer)
        .public_key(private_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(not_valid_before)
        .not_valid_after(not_valid_after)
        .sign(private_key, hashes.SHA256(), default_backend())
    )

    Path(cert_path).parent.mkdir(parents=True, exist_ok=True)
    with open(cert_path, "wb") as f:
        f.write(cert.public_bytes(serialization.Encoding.PEM))

    with open(key_path, "wb") as f:
        f.write(
            private_key.private_bytes(
                encoding=serialization.Encoding.PEM,
                format=serialization.PrivateFormat.TraditionalOpenSSL,
                encryption_algorithm=serialization.NoEncryption(),
            )
        )

    return cert_path, key_path


@pytest.fixture
def app_client(monkeypatch, make_engine):
    """Factory `app_client(**env)` -> TestClient for the real app (no lifespan) on a fresh Postgres database.

    Env defaults to public mode; the settings and auth singletons are reset so `env` takes effect.
    """
    def make(**env):
        for key, value in {"PUBLIC_MODE": "true", "WEBDAV_URL": "http://dav.test", **env}.items():
            monkeypatch.setenv(key, str(value))
        from llm_memedescriber import auth, config
        monkeypatch.setattr(auth.OIDCAuthContext, "_instance", None)
        monkeypatch.setattr(config, "_settings_cache", None)
        from llm_memedescriber.app import app

        app.state.engine = make_engine()
        app.state.limiter.reset()  # the rate limiter is process-global; keep tests independent
        return TestClient(app, base_url="https://testserver")
    return make
