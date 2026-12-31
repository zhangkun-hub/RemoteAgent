"""Strict parsing for the first supported channel command."""

from __future__ import annotations

import re
from typing import Any
from uuid import UUID


_MAX_COMMAND_BYTES = 2048
_UUID_TOKEN = re.compile(
    r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-"
    r"[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
)
_TEMPLATE_ID = re.compile(r"[a-z0-9][a-z0-9_.-]{0,127}")
_SELECTOR_INDEX = re.compile(r"[1-9][0-9]{0,8}")


def _selector(value: str) -> str:
    selector = value.strip()
    if not selector or len(selector) > 1024:
        raise CommandParseError()
    if _UUID_TOKEN.fullmatch(selector):
        try:
            return str(UUID(selector.lower()))
        except ValueError:
            raise CommandParseError() from None
    return selector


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
    if text == "/list":
        return {"name": "conversation_list", "version": 1}
    if text == "/current":
        return {"name": "conversation_current", "version": 1}
    if text == "/archive":
        return {"name": "conversation_archive", "version": 1}
    if text == "/help":
        return {"name": "conversation_help", "version": 1}
    if text == "/projects":
        return {
            "name": "project_list",
            "version": 1,
            "status": "all",
        }
    if text.startswith("/projects "):
        status = text[10:].strip()
        if status not in {"active", "archived", "all"}:
            raise CommandParseError()
        return {
            "name": "project_list",
            "version": 1,
            "status": status,
        }
    if text == "/project":
        return {"name": "project_current", "version": 1}
    if text == "/project clear":
        return {"name": "project_clear", "version": 1}
    if text.startswith("/project create "):
        payload = text[16:].strip()
        if not payload:
            raise CommandParseError()
        if "|" in payload:
            name, root_path = (part.strip() for part in payload.split("|", 1))
            if not name or not root_path:
                raise CommandParseError()
        else:
            name, root_path = payload, None
        if not name or len(name) > 160:
            raise CommandParseError()
        return {
            "name": "project_create",
            "version": 1,
            "project_name": name,
            "root_path": root_path,
        }
    if text.startswith("/project switch "):
        return {
            "name": "project_switch",
            "version": 1,
            "selector": _selector(text[16:]),
        }
    if text.startswith("/project archive "):
        return {
            "name": "project_archive",
            "version": 1,
            "selector": _selector(text[17:]),
        }
    if text.startswith("/project restore "):
        return {
            "name": "project_restore",
            "version": 1,
            "selector": _selector(text[17:]),
        }
    if text.startswith("/project rename "):
        payload = text[16:].strip()
        if "|" in payload:
            selector_raw, new_name = (
                part.strip() for part in payload.split("|", 1)
            )
        else:
            parts = payload.split(None, 1)
            if len(parts) != 2:
                raise CommandParseError()
            selector_raw, new_name = parts
        if not new_name or len(new_name) > 160:
            raise CommandParseError()
        return {
            "name": "project_rename",
            "version": 1,
            "selector": _selector(selector_raw),
            "new_name": new_name,
        }
    if text.startswith("/project "):
        return {
            "name": "project_detail",
            "version": 1,
            "selector": _selector(text[9:]),
        }
    if text == "/approvals":
        return {"name": "approval_list", "version": 1}
    if text == "/tasks":
        return {"name": "task_list", "version": 1}
    if text == "/new":
        return {"name": "conversation_new", "version": 1, "title": None}
    if text.startswith("/new "):
        title = text[5:].strip()
        if not title or len(title) > 200:
            raise CommandParseError()
        return {
            "name": "conversation_new",
            "version": 1,
            "title": title,
        }
    if text.startswith("/rename "):
        title = text[8:].strip()
        if not title or len(title) > 200:
            raise CommandParseError()
        return {
            "name": "conversation_rename",
            "version": 1,
            "title": title,
        }
    if text.startswith("/switch ") or text.startswith("/restore "):
        command, raw_selector = text.split(" ", 1)
        selector = raw_selector.strip()
        if not selector or " " in selector:
            raise CommandParseError()
        if _SELECTOR_INDEX.fullmatch(selector):
            canonical_selector = str(int(selector))
        elif _UUID_TOKEN.fullmatch(selector):
            try:
                canonical_selector = str(UUID(selector.lower()))
            except ValueError:
                raise CommandParseError() from None
        else:
            raise CommandParseError()
        return {
            "name": (
                "conversation_switch"
                if command == "/switch"
                else "conversation_restore"
            ),
            "version": 1,
            "selector": canonical_selector,
        }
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
    if parts[0] in {"/approve", "/reject"}:
        if len(parts) != 2 or not _UUID_TOKEN.fullmatch(parts[1]):
            raise CommandParseError()
        try:
            approval_id = str(UUID(parts[1].lower()))
        except ValueError:
            raise CommandParseError() from None
        return {
            "name": "approval_decide",
            "version": 1,
            "approval_id": approval_id,
            "approve": parts[0] == "/approve",
        }
    raise CommandParseError()
