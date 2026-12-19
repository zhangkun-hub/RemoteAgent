import json

import pytest

from backend.security.redaction import (
    SecretRedactor,
    redact_bytes,
    redact_metadata,
    redact_text,
    secret_values_from_env,
)


SECRET = "sk-test-remoteagent-123456789"
SECRET_BYTES = SECRET.encode("utf-8")


def _one_shot(value: bytes, secrets=(SECRET,)) -> bytes:
    redactor = SecretRedactor(secrets)
    return redactor.feed(value) + redactor.finalize()


def test_exact_secret_is_redacted_in_all_text_forms():
    payloads = [
        SECRET_BYTES,
        f"DEEPSEEK_API_KEY={SECRET}".encode(),
        json.dumps({"DEEPSEEK_API_KEY": SECRET}).encode(),
        json.dumps({"outer": {"credential": SECRET}}).encode(),
        f"api_key: {SECRET}".encode(),
        f"request failed with credential {SECRET}".encode(),
    ]
    for payload in payloads:
        result = _one_shot(payload)
        assert SECRET_BYTES not in result
        assert b"[REDACTED]" in result


def test_multiple_overlapping_and_duplicate_secrets_prefer_longest_match():
    secrets = ("abc", "abcdef", "abcdef", "bc", "def")
    assert _one_shot(b"abcdef", secrets) == b"[REDACTED]"
    assert _one_shot(b"xabcdefy", secrets) == b"x[REDACTED]y"
    assert _one_shot(b"abc-def-abc", secrets) == (
        b"[REDACTED]-[REDACTED]-[REDACTED]"
    )


def test_none_and_empty_secrets_are_ignored():
    redactor = SecretRedactor([None, "", b""])
    assert redactor.feed(b"plain output") == b"plain output"
    assert redactor.finalize() == b""
    assert redactor.pending_bytes == 0


@pytest.mark.parametrize("cut", range(1, len(SECRET)))
def test_secret_is_redacted_across_every_two_chunk_boundary(cut):
    payload = f"DEEPSEEK_API_KEY={SECRET}".encode()
    redactor = SecretRedactor([SECRET])
    result = redactor.feed(payload[:cut])
    result += redactor.feed(payload[cut:])
    result += redactor.finalize()
    assert result == b"DEEPSEEK_API_KEY=[REDACTED]"


def test_secret_is_redacted_when_fed_one_byte_at_a_time():
    payload = b"prefix-" + SECRET_BYTES + b"-suffix"
    redactor = SecretRedactor([SECRET])
    output = bytearray()
    for index in range(len(payload)):
        output.extend(redactor.feed(payload[index : index + 1]))
    output.extend(redactor.finalize())
    assert bytes(output) == b"prefix-[REDACTED]-suffix"


@pytest.mark.parametrize("cut", range(1, len("科研项目".encode("utf-8")) + len(SECRET_BYTES)))
def test_secret_is_redacted_across_utf8_and_secret_boundaries(cut):
    prefix = "科研项目".encode("utf-8")
    suffix = "完成".encode("utf-8")
    payload = prefix + SECRET_BYTES + suffix
    redactor = SecretRedactor([SECRET])
    output = redactor.feed(payload[:cut]) + redactor.feed(payload[cut:])
    output += redactor.finalize()
    assert output == prefix + b"[REDACTED]" + suffix


def test_stream_redactor_keeps_only_a_bounded_partial_secret_suffix():
    redactor = SecretRedactor([SECRET])
    output = redactor.feed((b"safe-output-" * 100_000) + SECRET_BYTES[:10])
    assert SECRET_BYTES[:10] not in output
    assert redactor.pending_bytes == 10
    assert len(output) == 1_200_000
    finished = redactor.finalize()
    assert finished == SECRET_BYTES[:10]
    assert redactor.pending_bytes == 0


def test_stdout_and_stderr_redactors_have_independent_state():
    stdout = SecretRedactor([SECRET])
    stderr = SecretRedactor([SECRET])
    first = SECRET_BYTES[:10]
    second = SECRET_BYTES[10:]

    assert stdout.feed(b"stdout-" + first) == b"stdout-"
    assert stdout.feed(b"not-a-secret\n") == first + b"not-a-secret\n"
    assert stderr.feed(b"stderr-" + first) == b"stderr-"
    assert stderr.feed(second) == b"[REDACTED]"
    assert stdout.finalize() == b""
    assert stderr.finalize() == b""


def test_redact_bytes_and_text_preserve_non_secret_content():
    raw = f"before {SECRET} after".encode()
    assert redact_bytes(raw, [SECRET]) == b"before [REDACTED] after"
    assert redact_text(f"before {SECRET} after", [SECRET]) == (
        "before [REDACTED] after"
    )
    assert redact_text(f"DEEPSEEK_API_KEY={SECRET}", [SECRET]) == (
        "DEEPSEEK_API_KEY=[REDACTED]"
    )


def test_redact_metadata_handles_nested_values_and_keys():
    value = {
        "DEEPSEEK_API_KEY": SECRET,
        "nested": {"message": f"credential {SECRET}"},
        "items": [SECRET, {"safe": "ok"}],
    }
    result = redact_metadata(value, [SECRET])
    serialized = json.dumps(result)
    assert SECRET not in serialized
    assert result == {
        "DEEPSEEK_API_KEY": "[REDACTED]",
        "nested": {"message": "credential [REDACTED]"},
        "items": ["[REDACTED]", {"safe": "ok"}],
    }


def test_secret_values_from_env_extracts_only_sensitive_values():
    env = {
        "PATH": "C:/Windows",
        "DEEPSEEK_API_KEY": "synthetic-deepseek",
        "OPENAI_API_KEY": "synthetic-openai",
        "CODEX_ACCESS_TOKEN": "synthetic-token",
        "CODEX_API_KEY": "synthetic-codex",
        "EMPTY_SECRET": "",
        "NO_PROXY": "localhost",
    }
    assert set(secret_values_from_env(env)) == {
        "synthetic-deepseek",
        "synthetic-openai",
        "synthetic-token",
        "synthetic-codex",
    }
