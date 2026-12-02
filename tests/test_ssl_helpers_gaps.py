"""Gaps in ssl_helpers coverage: unknown PEM kinds, unreadable files, corrupt certificates, an uncreatable directory."""
import logging

import pytest

from llm_memedescriber import ssl_helpers
from llm_memedescriber.ssl_helpers import (_validate_cert_key_match, _validate_pem_format,
                                           get_or_create_self_signed_cert, validate_certificate_files)
from tests._helpers import create_test_cert


@pytest.fixture
def pair(tmp_path):
    return create_test_cert(str(tmp_path / "server.crt"), str(tmp_path / "server.key"), days_valid=365)


# ---- _validate_pem_format ----

def test_an_unknown_kind_is_only_checked_for_being_readable(tmp_path):
    readable = tmp_path / "anything.pem"
    readable.write_bytes(b"not pem at all")

    assert _validate_pem_format(str(readable), "bundle") is True
    with pytest.raises(ValueError, match="Invalid PEM format for bundle"):
        _validate_pem_format(str(tmp_path / "missing.pem"), "bundle")


# ---- _validate_cert_key_match ----

@pytest.mark.parametrize("missing", ["cert", "key"])
def test_an_unreadable_file_is_reported_as_a_validation_failure(pair, tmp_path, missing):
    cert, key = pair
    paths = {"cert": cert, "key": key}
    paths[missing] = str(tmp_path / "gone")

    with pytest.raises(ValueError, match="Failed to validate certificate/key match"):
        _validate_cert_key_match(paths["cert"], paths["key"])


def test_a_key_of_another_type_is_reported_as_a_validation_failure(pair, tmp_path):
    """Only RSA keys carry the numbers that are compared; anything else must fail with a clear ValueError."""
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import ec
    cert, _ = pair
    other = tmp_path / "ec.key"
    other.write_bytes(ec.generate_private_key(ec.SECP256R1()).private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.TraditionalOpenSSL, serialization.NoEncryption()))

    with pytest.raises(ValueError, match="Failed to validate certificate/key match"):
        _validate_cert_key_match(cert, str(other))


# ---- get_or_create_self_signed_cert ----

def test_an_unreadable_expiry_keeps_the_existing_certificate(tmp_path, caplog):
    (tmp_path / "server.crt").write_text("garbage, not a certificate")
    (tmp_path / "server.key").write_text("garbage, not a key")

    with caplog.at_level(logging.INFO, logger=ssl_helpers.logger.name):
        result = get_or_create_self_signed_cert(str(tmp_path), key_size=2048)

    assert result == (str(tmp_path / "server.crt"), str(tmp_path / "server.key"))
    assert (tmp_path / "server.crt").read_text() == "garbage, not a certificate"  # nothing was regenerated
    assert "Using existing self-signed certificate" in caplog.text


def test_a_certificate_directory_that_cannot_be_created_is_a_runtime_error(tmp_path):
    (tmp_path / "a-file").write_text("x")

    with pytest.raises(RuntimeError, match="Failed to create certificate directory"):
        get_or_create_self_signed_cert(str(tmp_path / "a-file" / "certs"), key_size=2048)


# ---- validate_certificate_files ----

def test_a_provided_pair_whose_expiry_cannot_be_read_is_still_accepted(pair, monkeypatch):
    """The expiry is read in a second step; if that fails the pair already passed the PEM and match checks."""
    monkeypatch.setattr(ssl_helpers, "_get_certificate_expiration", lambda path: None)

    assert validate_certificate_files(*pair) == pair
