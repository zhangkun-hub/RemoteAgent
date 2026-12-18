import time

import pytest
from argon2 import PasswordHasher

from backend.security.password import (
    MAX_PASSWORD_LENGTH,
    MIN_PASSWORD_LENGTH,
    PasswordPolicyError,
    dummy_verify,
    hash_password,
    password_needs_rehash,
    validate_password,
    verify_password,
)

VALID_PASSWORD = "correct horse battery staple"


def test_hash_and_verify_roundtrip():
    digest = hash_password(VALID_PASSWORD)
    assert digest != VALID_PASSWORD
    assert VALID_PASSWORD not in digest
    assert verify_password(VALID_PASSWORD, digest) is True
    assert verify_password("wrong password value here", digest) is False


def test_hash_is_argon2id_phc_with_owasp_parameters():
    digest = hash_password(VALID_PASSWORD)
    assert digest.startswith("$argon2id$")
    assert "m=19456,t=2,p=1" in digest


def test_same_password_gets_unique_salt():
    first = hash_password(VALID_PASSWORD)
    second = hash_password(VALID_PASSWORD)
    assert first != second
    assert verify_password(VALID_PASSWORD, first)
    assert verify_password(VALID_PASSWORD, second)


def test_password_length_policy():
    with pytest.raises(PasswordPolicyError):
        hash_password("a" * (MIN_PASSWORD_LENGTH - 1))
    assert verify_password(
        "a" * (MIN_PASSWORD_LENGTH - 1), hash_password("a" * MIN_PASSWORD_LENGTH)
    ) is False
    assert hash_password("a" * MIN_PASSWORD_LENGTH)
    assert hash_password("a" * MAX_PASSWORD_LENGTH)
    with pytest.raises(PasswordPolicyError):
        hash_password("a" * (MAX_PASSWORD_LENGTH + 1))


def test_no_complexity_requirement_and_spaces_allowed():
    password = "all lowercase with spaces"
    digest = hash_password(password)
    assert verify_password(password, digest) is True


def test_unicode_and_nfc_normalization():
    composed = "café pässword 密码 12345"
    decomposed = "cafe\u0301 pa\u0308ssword 密码 12345"
    assert len(composed) >= MIN_PASSWORD_LENGTH
    digest = hash_password(composed)
    assert verify_password(decomposed, digest) is True
    assert validate_password(composed) == validate_password(composed)


def test_no_silent_truncation():
    base = "x" * MAX_PASSWORD_LENGTH
    digest = hash_password(base)
    assert verify_password(base + "y", digest) is False


def test_rehash_detection_and_upgrade_path():
    legacy_hasher = PasswordHasher(time_cost=1, memory_cost=8192, parallelism=1, hash_len=32, salt_len=16)
    legacy_digest = legacy_hasher.hash(VALID_PASSWORD)
    assert verify_password(VALID_PASSWORD, legacy_digest) is True
    assert password_needs_rehash(legacy_digest) is True
    current = hash_password(VALID_PASSWORD)
    assert password_needs_rehash(current) is False


def test_null_or_invalid_hash_never_verifies():
    assert verify_password(VALID_PASSWORD, None) is False
    assert verify_password(VALID_PASSWORD, "") is False
    assert verify_password(VALID_PASSWORD, "not-a-phc-string") is False
    assert password_needs_rehash(None) is False
    assert password_needs_rehash("not-a-phc-string") is True


def test_dummy_verify_does_not_raise():
    dummy_verify(VALID_PASSWORD)
    dummy_verify("")
    dummy_verify("x" * 5000)


def test_hash_cost_is_measured_and_reasonable():
    started = time.perf_counter()
    hash_password(VALID_PASSWORD)
    elapsed = time.perf_counter() - started
    # Argon2id 19456 KiB / t=2 should be measurable but not pathological.
    assert elapsed < 2.0
