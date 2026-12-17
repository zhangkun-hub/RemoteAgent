"""Redact common credential values from persisted task-event text."""

import re
from typing import Any

_SECRET = re.compile(r"(?i)(\b(?:token|password|secret|api[_-]?key)\b\s*[=:]\s*)[^\s,;]+")


def redact_text(value: str) -> str:
    return _SECRET.sub(r"\1[REDACTED]", value)


def redact_metadata(value: Any) -> Any:
    if isinstance(value, str):
        return redact_text(value)
    if isinstance(value, dict):
        cleaned = {}
        for key, item in value.items():
            key_text = str(key)
            if re.search(r"(?i)(token|password|secret|api[_-]?key)", key_text):
                cleaned[key_text] = "[REDACTED]"
            else:
                cleaned[key_text] = redact_metadata(item)
        return cleaned
    if isinstance(value, list):
        return [redact_metadata(item) for item in value]
    return value
