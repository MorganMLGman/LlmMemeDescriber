"""The container entrypoint: /data is optional scratch space, certificates come from the operator or are generated."""
import os

import pytest

import entrypoint


@pytest.fixture(autouse=True)
def clean_env(monkeypatch):
    for name in ("DATA_DIR", "SSL_CERT_FILE", "SSL_KEY_FILE"):
        monkeypatch.delenv(name, raising=False)


def test_a_writable_data_dir_is_used_as_it_is(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_DIR", str(tmp_path / "data"))

    assert entrypoint.choose_data_dir() == str(tmp_path / "data")
    assert os.environ["DATA_DIR"] == str(tmp_path / "data")


def test_an_unwritable_data_dir_falls_back_to_a_temporary_directory(tmp_path, monkeypatch, capsys):
    (tmp_path / "file").write_text("x")
    monkeypatch.setenv("DATA_DIR", str(tmp_path / "file" / "data"))  # cannot be created: its parent is a file
    monkeypatch.setattr(entrypoint.tempfile, "gettempdir", lambda: str(tmp_path / "tmp"))

    chosen = entrypoint.choose_data_dir()

    assert chosen == str(tmp_path / "tmp" / "llm-meme-data") == os.environ["DATA_DIR"]
    assert "rebuilt on every start" in capsys.readouterr().out


def test_no_usable_directory_at_all_is_fatal(tmp_path, monkeypatch):
    (tmp_path / "file").write_text("x")
    monkeypatch.setenv("DATA_DIR", str(tmp_path / "file" / "data"))
    monkeypatch.setattr(entrypoint.tempfile, "gettempdir", lambda: str(tmp_path / "file"))

    with pytest.raises(SystemExit):
        entrypoint.choose_data_dir()


def test_the_operators_certificate_paths_are_read_from_the_environment(monkeypatch):
    monkeypatch.setenv("SSL_CERT_FILE", "/run/secrets/ssl_cert_file")

    assert entrypoint.configured_path("SSL_CERT_FILE") == "/run/secrets/ssl_cert_file"
    assert entrypoint.configured_path("SSL_KEY_FILE") is None


def test_a_distribution_ca_bundle_default_is_not_a_server_certificate(monkeypatch):
    monkeypatch.setenv("SSL_CERT_FILE", "/etc/ssl/certs/ca-certificates.crt")

    assert entrypoint.configured_path("SSL_CERT_FILE") is None


def test_uvicorn_gets_the_certificate_flags_unless_it_brings_its_own():
    cmd = ["python", "-m", "uvicorn", "app:app", "--port", "8443"]

    assert entrypoint.with_tls_flags(cmd, "/c.crt", "/c.key") == cmd + ["--ssl-certfile=/c.crt", "--ssl-keyfile=/c.key"]
    own = cmd + ["--ssl-certfile=/mine.crt", "--ssl-keyfile=/mine.key"]
    assert entrypoint.with_tls_flags(own, "/c.crt", "/c.key") == own
    assert entrypoint.with_tls_flags(["sleep", "5"], "/c.crt", "/c.key") == ["sleep", "5"]


def test_a_self_signed_certificate_is_generated_under_the_data_dir(tmp_path, monkeypatch):
    from llm_memedescriber import ssl_helpers
    monkeypatch.setattr(ssl_helpers, "DATA_DIR", str(tmp_path))

    cert, key = ssl_helpers.get_or_create_self_signed_cert(key_size=2048)

    assert cert == str(tmp_path / "certs" / "server.crt") and os.path.isfile(cert) and os.path.isfile(key)
