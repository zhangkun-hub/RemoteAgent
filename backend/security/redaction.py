"""Redact labeled and known exact-secret values from persisted output."""

from collections.abc import Iterable, Mapping
import re
from typing import Any

_SECRET = re.compile(r"(?i)(\b(?:token|password|secret|api[_-]?key)\b\s*[=:]\s*)[^\s,;]+")
_SECRET_ENV_NAME = re.compile(
    r"(?i)(?:^|_)(?:api[_-]?key|access[_-]?token|secret|password|token)$"
)
_REDACTED = b"[REDACTED]"


def _normalize_exact_secrets(
    secrets: Iterable[str | bytes] | None,
) -> tuple[bytes, ...]:
    if secrets is None:
        return ()
    normalized: set[bytes] = set()
    for value in secrets:
        if value is None:
            continue
        if isinstance(value, str):
            encoded = value.encode("utf-8")
        elif isinstance(value, bytes):
            encoded = value
        else:
            raise TypeError("secrets must contain strings or bytes")
        if encoded:
            normalized.add(encoded)
    return tuple(sorted(normalized, key=lambda item: (-len(item), item)))


def secret_values_from_env(
    env: Mapping[str, str] | None,
) -> tuple[str, ...]:
    """Return sensitive values already present in a trusted child env mapping.

    Values are kept only in memory and are returned in deterministic order.
    Environment variable names are not logged.
    """
    if not env:
        return ()
    values = {
        value
        for key, value in env.items()
        if isinstance(key, str)
        and isinstance(value, str)
        and value
        and _SECRET_ENV_NAME.search(key)
    }
    return tuple(sorted(values, key=lambda item: (-len(item), item)))


class SecretRedactor:
    """Bounded streaming exact-value redactor for bytes.

    The redactor retains only the longest suffix that could still become one
    of the configured secrets. It therefore handles arbitrary chunk boundaries
    without buffering an entire process stream.
    """

    def __init__(self, secrets: Iterable[str | bytes] | None = None):
        self._secrets = _normalize_exact_secrets(secrets)
        self._max_secret_len = max((len(item) for item in self._secrets), default=0)
        self._buffer = bytearray()
        self._finalized = False

    def feed(self, data: bytes | bytearray) -> bytes:
        if self._finalized:
            raise RuntimeError("secret redactor has already been finalized")
        if not isinstance(data, (bytes, bytearray)):
            raise TypeError("stream data must be bytes")
        if not data:
            return b""
        if not self._secrets:
            return bytes(data)
        self._buffer.extend(data)
        return self._drain(hold_partial=True)

    def finalize(self) -> bytes:
        if self._finalized:
            return b""
        self._finalized = True
        if not self._secrets:
            remaining = bytes(self._buffer)
            self._buffer.clear()
            return remaining
        return self._drain(hold_partial=False)

    def release(self) -> None:
        """Release secret and buffered references held by this stream."""
        self._finalized = True
        self._buffer.clear()
        self._secrets = ()
        self._max_secret_len = 0

    @property
    def pending_bytes(self) -> int:
        return len(self._buffer)

    def _drain(self, *, hold_partial: bool) -> bytes:
        output = bytearray()
        cursor = 0
        total = len(self._buffer)
        while cursor < total:
            match_start: int | None = None
            match_secret: bytes | None = None
            for secret in self._secrets:
                index = self._buffer.find(secret, cursor)
                if index < 0:
                    continue
                if (
                    match_start is None
                    or index < match_start
                    or (
                        index == match_start
                        and match_secret is not None
                        and len(secret) > len(match_secret)
                    )
                ):
                    match_start = index
                    match_secret = secret
            if match_start is None or match_secret is None:
                break
            output.extend(self._buffer[cursor:match_start])
            output.extend(_REDACTED)
            cursor = match_start + len(match_secret)

        remaining = self._buffer[cursor:]
        hold = self._partial_prefix_length(remaining) if hold_partial else 0
        emit_end = len(remaining) - hold
        if emit_end > 0:
            output.extend(remaining[:emit_end])
        self._buffer = bytearray(remaining[emit_end:])
        return bytes(output)

    def _partial_prefix_length(self, data: bytearray) -> int:
        max_hold = min(self._max_secret_len - 1, len(data))
        for length in range(max_hold, 0, -1):
            suffix = bytes(data[-length:])
            if any(secret.startswith(suffix) for secret in self._secrets):
                return length
        return 0


def redact_bytes(
    value: bytes | bytearray,
    secrets: Iterable[str | bytes] | None = None,
) -> bytes:
    redactor = SecretRedactor(secrets)
    output = redactor.feed(value)
    output += redactor.finalize()
    redactor.release()
    return output


def redact_text(
    value: str,
    secrets: Iterable[str | bytes] | None = None,
) -> str:
    if secrets is not None:
        redactor = SecretRedactor(secrets)
        output = redactor.feed(value.encode("utf-8"))
        output += redactor.finalize()
        redactor.release()
        value = output.decode("utf-8")
    return _SECRET.sub(r"\1[REDACTED]", value)


def redact_metadata(
    value: Any,
    secrets: Iterable[str | bytes] | None = None,
) -> Any:
    exact = _normalize_exact_secrets(secrets)
    if isinstance(value, str):
        return redact_text(value, exact)
    if isinstance(value, dict):
        cleaned = {}
        for key, item in value.items():
            key_text = redact_text(str(key), exact)
            if re.search(r"(?i)(token|password|secret|api[_-]?key)", key_text):
                cleaned[key_text] = "[REDACTED]"
            else:
                cleaned[key_text] = redact_metadata(item, exact)
        return cleaned
    if isinstance(value, list):
        return [redact_metadata(item, exact) for item in value]
    return value
