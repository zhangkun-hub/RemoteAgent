"""Argon2id password hashing and password policy for RemoteAgent.

Passwords are normalized with Unicode NFC before length checks, hashing and
verification so creation and verification always process the same input.
"""

from __future__ import annotations

import unicodedata

from argon2 import PasswordHasher
from argon2.exceptions import InvalidHashError, VerificationError, VerifyMismatchError

MIN_PASSWORD_LENGTH = 15
MAX_PASSWORD_LENGTH = 128
MAX_PASSWORD_UTF8_BYTES = 1024

# OWASP-recommended minimum Argon2id configuration: 19 MiB, 2 iterations, 1 lane.
_hasher = PasswordHasher(
    time_cost=2,
    memory_cost=19456,
    parallelism=1,
    hash_len=32,
    salt_len=16,
)

# Precomputed hash used to equalize timing for unknown users / missing hashes.
_DUMMY_HASH = _hasher.hash("remoteagent-dummy-password-for-timing")


class PasswordPolicyError(ValueError):
    """The supplied password does not satisfy the password policy."""


def normalize_password(password: str) -> str:
    if not isinstance(password, str):
        raise PasswordPolicyError("Password must be a string")
    return unicodedata.normalize("NFC", password)


def validate_password(password: str) -> str:
    normalized = normalize_password(password)
    length = len(normalized)
    if length < MIN_PASSWORD_LENGTH:
        raise PasswordPolicyError(
            f"Password must be at least {MIN_PASSWORD_LENGTH} characters"
        )
    if length > MAX_PASSWORD_LENGTH:
        raise PasswordPolicyError(
            f"Password must be at most {MAX_PASSWORD_LENGTH} characters"
        )
    if len(normalized.encode("utf-8")) > MAX_PASSWORD_UTF8_BYTES:
        raise PasswordPolicyError("Password is too large")
    return normalized


def hash_password(password: str) -> str:
    normalized = validate_password(password)
    return _hasher.hash(normalized)


def verify_password(password: str, password_hash: str | None) -> bool:
    if not password_hash:
        return False
    try:
        normalized = normalize_password(password)
    except PasswordPolicyError:
        return False
    if len(normalized) > MAX_PASSWORD_LENGTH:
        return False
    if len(normalized.encode("utf-8")) > MAX_PASSWORD_UTF8_BYTES:
        return False
    try:
        return _hasher.verify(password_hash, normalized)
    except (VerifyMismatchError, InvalidHashError, VerificationError):
        return False


def password_needs_rehash(password_hash: str | None) -> bool:
    if not password_hash:
        return False
    try:
        return _hasher.check_needs_rehash(password_hash)
    except InvalidHashError:
        return True


def dummy_verify(password: str) -> None:
    """Spend one Argon2id verification to reduce username enumeration timing."""
    try:
        normalized = normalize_password(password)
    except PasswordPolicyError:
        return
    if (
        len(normalized) > MAX_PASSWORD_LENGTH
        or len(normalized.encode("utf-8")) > MAX_PASSWORD_UTF8_BYTES
    ):
        return
    try:
        _hasher.verify(_DUMMY_HASH, normalized)
    except (VerifyMismatchError, InvalidHashError, VerificationError):
        pass
