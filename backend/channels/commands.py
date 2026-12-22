"""Strict parsing for the first supported channel command."""

from __future__ import annotations

import re
from typing import Any
from uuid import UUID


_MAX_COMMAND_BYTES = 512
_UUID_TOKEN = re.compile(
    r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-"
    r"[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
)
_TEMPLATE_ID = re.compile(r"[a-z0-9][a-z0-9_.-]{0,127}")


class CommandParseError(ValueError):
    """Fixed command error that never embeds the original message."""

    def __init__(self, error_code: str = "invalid_command") -> None:
        self.error_code = error_code
        super().__init__(error_code)


def parse_command(text: str) -> dict[str, Any]:
    """Parse one strict, fixed-shape channel command."""
    if not isinstance(text, str) or not text:
        raise CommandParseError()
    try:
        encoded = text.encode("utf-8")
    except UnicodeEncodeError:
        raise CommandParseError() from None
    if len(encoded) > _MAX_COMMAND_BYTES:
        raise CommandParseError()
    if text != text.strip() or any(ord(character) < 32 or ord(character) == 127 for character in text):
        raise CommandParseError()
    parts = text.split(" ")
    if not parts or any(not part for part in parts):
        raise CommandParseError()
    if parts[0] == "/run":
        if len(parts) != 4:
            raise CommandParseError()
        project_token, session_token, template_id = parts[1:]
        if (
            not _UUID_TOKEN.fullmatch(project_token)
            or not _UUID_TOKEN.fullmatch(session_token)
            or not _TEMPLATE_ID.fullmatch(template_id)
        ):
            raise CommandParseError()
        try:
            project_id = str(UUID(project_token.lower()))
            session_id = str(UUID(session_token.lower()))
        except ValueError:
            raise CommandParseError() from None
        return {
            "name": "run",
            "version": 1,
            "project_id": project_id,
            "session_id": session_id,
            "template_id": template_id,
        }
    if parts[0] == "/status":
        if len(parts) != 2 or not _UUID_TOKEN.fullmatch(parts[1]):
            raise CommandParseError()
        try:
            task_id = str(UUID(parts[1].lower()))
        except ValueError:
            raise CommandParseError() from None
        return {
            "name": "status",
            "version": 1,
            "task_id": task_id,
        }
    raise CommandParseError()
