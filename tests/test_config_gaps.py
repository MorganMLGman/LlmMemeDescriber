"""Settings validators that reject a bad combination: JWT lifetime, auth mode, S3 storage, CSRF secret."""
import pytest
from pydantic import ValidationError

from llm_memedescriber.config import Settings


@pytest.fixture(autouse=True)
def clean_environment(monkeypatch):
    """Nothing from the developer's or CI's environment may decide which validator fires."""
    for name in ("PUBLIC_MODE", "OIDC_ENABLED", "BASIC_AUTH", "CSRF_SECRET", "JWT_SECRET", "JWT_EXPIRY_DAYS",
                 "STORAGE_BACKEND", "S3_BUCKET", "S3_ACCESS_KEY_ID", "S3_SECRET_ACCESS_KEY"):
        monkeypatch.delenv(name, raising=False)


# ---- jwt_expiry_days ----

@pytest.mark.parametrize("days, expected", [(1, 1), (365, 365), ("30", 30)])
def test_a_jwt_lifetime_within_the_limits_is_accepted(days, expected):
    assert Settings(public_mode=True, jwt_expiry_days=days).jwt_expiry_days == expected


@pytest.mark.parametrize("days, message", [(0, ">= 1"), (-5, ">= 1"), (366, "<= 365")])
def test_a_jwt_lifetime_outside_the_limits_is_rejected(days, message):
    with pytest.raises(ValidationError, match=message):
        Settings(public_mode=True, jwt_expiry_days=days)


# ---- authentication mode ----

def test_no_authentication_mode_at_all_is_rejected():
    with pytest.raises(ValidationError, match="At least one authentication mode"):
        Settings(public_mode=False, oidc_enabled=False, basic_auth=False)


# ---- S3 storage ----

def test_the_s3_backend_needs_a_bucket():
    with pytest.raises(ValidationError, match="s3_bucket is required"):
        Settings(public_mode=True, storage_backend="s3")


@pytest.mark.parametrize("credentials", [{"s3_access_key_id": "id"}, {"s3_secret_access_key": "secret"}],
                         ids=["only-the-id", "only-the-secret"])
def test_s3_credentials_must_come_as_a_pair(credentials):
    with pytest.raises(ValidationError, match="must be set together"):
        Settings(public_mode=True, storage_backend="s3", s3_bucket="b", **credentials)


@pytest.mark.parametrize("credentials", [{}, {"s3_access_key_id": "id", "s3_secret_access_key": "secret"}],
                         ids=["default-chain", "explicit-pair"])
def test_s3_with_a_bucket_and_no_or_both_credentials_is_valid(credentials):
    assert Settings(public_mode=True, storage_backend="s3", s3_bucket="b", **credentials).s3_bucket == "b"


def test_the_local_backend_ignores_s3_settings():
    assert Settings(public_mode=True, s3_access_key_id="id").storage_backend == "local"


# ---- CSRF secret ----

def test_authentication_without_a_csrf_secret_is_rejected():
    with pytest.raises(ValidationError, match="csrf_secret is required"):
        Settings(basic_auth=True, jwt_secret="jwt")


def test_authentication_with_a_csrf_secret_is_accepted():
    assert Settings(basic_auth=True, jwt_secret="jwt", csrf_secret="csrf").basic_auth is True


def test_public_mode_needs_no_csrf_secret():
    assert Settings(public_mode=True).csrf_secret is None


def test_basic_auth_without_a_jwt_secret_is_rejected():
    with pytest.raises(ValidationError, match="jwt_secret is required"):
        Settings(basic_auth=True, csrf_secret="csrf")
