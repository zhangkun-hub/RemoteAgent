"""Strict extraction of explicit create-directory/create-file requests."""

from __future__ import annotations

from collections.abc import Mapping
import re
from typing import Any


_FENCED_CONTENT = re.compile(
    r"```(?:text|txt|plaintext)?[ \t]*\r?\n(?P<body>.*?)\r?\n```",
    re.IGNORECASE | re.DOTALL,
)
_DIRECTORY_TOKEN = re.compile(
    r"(?:目录|directory)[^\r\n`]{0,80}`(?P<path>[^`\r\n]+)`",
    re.IGNORECASE,
)
_FILE_TOKEN = re.compile(
    r"(?:文件|file)[^\r\n`]{0,80}`(?P<path>[^`\r\n]+)`",
    re.IGNORECASE,
)
_UNSUPPORTED_ENCODING = re.compile(
    r"\b(?:binary|gbk|gb2312|utf-16|utf-32|latin-?1|base64)\b",
    re.IGNORECASE,
)


def parse_file_operation_intent(
    text: object,
) -> tuple[dict[str, Any], ...] | None:
    """Return a deterministic operation candidate, or None to request clarify."""
    if not isinstance(text, str) or not text.strip():
        return None
    if _UNSUPPORTED_ENCODING.search(text):
        return None
    directories = [
        match.group("path").strip()
        for match in _DIRECTORY_TOKEN.finditer(text)
        if match.group("path").strip()
    ]
    files = [
        match.group("path").strip()
        for match in _FILE_TOKEN.finditer(text)
        if match.group("path").strip()
    ]
    contents = [
        match.group("body")
        for match in _FENCED_CONTENT.finditer(text)
    ]
    if (
        len(directories) != 1
        or len(files) != 1
        or len(contents) != 1
    ):
        return None
    directory = directories[0].replace("\\", "/").rstrip("/")
    file_path = files[0].replace("\\", "/").lstrip("/")
    if not directory or not file_path or not contents[0].strip():
        return None
    if "/" not in file_path:
        file_path = f"{directory}/{file_path}"
    return (
        {
            "operation": "create_directory",
            "relative_path": directory,
            "overwrite": False,
            "maximum_size": 1024 * 1024,
        },
        {
            "operation": "create_file",
            "relative_path": file_path,
            "encoding": "utf-8",
            "content": contents[0],
            "overwrite": False,
            "maximum_size": 1024 * 1024,
        },
    )


__all__ = ["parse_file_operation_intent"]
