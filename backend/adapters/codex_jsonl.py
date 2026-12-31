"""Streaming, byte-preserving parser for Codex ``exec --json`` output.

The parser splits raw bytes on newlines, so UTF-8 multi-byte sequences that
arrive across stdout chunks are reassembled correctly.  A single feed may
contain zero, one, or many JSONL records.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from typing import Any


class CodexJsonlError(ValueError):
    """Malformed or oversized JSONL output that cannot be interpreted safely."""


@dataclass(frozen=True)
class CodexEvent:
    type: str
    data: dict[str, Any]


class CodexJsonlParser:
    def __init__(self, max_record_bytes: int = 1_000_000):
        self.max_record_bytes = max_record_bytes
        self._buffer = bytearray()
        self._events: list[CodexEvent] = []
        self._finalized = False

    def feed(self, data: bytes) -> list[CodexEvent]:
        if self._finalized:
            raise CodexJsonlError("parser has already been finalized")
        if not data:
            return []
        self._buffer.extend(data)
        events: list[CodexEvent] = []
        while True:
            newline = self._buffer.find(b"\n")
            if newline < 0:
                break
            line = bytes(self._buffer[:newline])
            del self._buffer[: newline + 1]
            event = self._parse_line(line)
            if event is not None:
                events.append(event)
        if len(self._buffer) > self.max_record_bytes:
            raise CodexJsonlError("JSONL record exceeds the configured size limit")
        self._events.extend(events)
        return events

    def finalize(self) -> list[CodexEvent]:
        """Flush trailing data at EOF; a non-empty malformed tail is fatal."""
        if self._finalized:
            return []
        self._finalized = True
        tail = bytes(self._buffer)
        self._buffer.clear()
        if not tail.strip():
            return []
        event = self._parse_line(tail)
        if event is not None:
            self._events.append(event)
            return [event]
        return []

    def _parse_line(self, line: bytes) -> CodexEvent | None:
        stripped = line.strip()
        if not stripped:
            return None
        if len(stripped) > self.max_record_bytes:
            raise CodexJsonlError("JSONL record exceeds the configured size limit")
        try:
            text = stripped.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise CodexJsonlError(f"JSONL record is not valid UTF-8: {exc}") from exc
        try:
            obj = json.loads(text)
        except json.JSONDecodeError as exc:
            raise CodexJsonlError(f"Malformed JSONL record: {exc}") from exc
        if not isinstance(obj, dict):
            raise CodexJsonlError("JSONL record is not a JSON object")
        event_type = str(obj.get("type") or obj.get("event") or "unknown")
        return CodexEvent(type=event_type, data=obj)


def extract_thread_id(event: CodexEvent) -> str | None:
    data = event.data
    if isinstance(data.get("thread_id"), str):
        return data["thread_id"]
    thread = data.get("thread")
    if isinstance(thread, dict) and isinstance(thread.get("id"), str):
        return thread["id"]
    return None


def extract_item_type(event: CodexEvent) -> str | None:
    item = event.data.get("item")
    if isinstance(item, dict) and isinstance(item.get("type"), str):
        return item["type"]
    return None


def extract_item_text(event: CodexEvent) -> str:
    item = event.data.get("item")
    if not isinstance(item, dict):
        return ""
    for key in ("text", "content", "message"):
        value = item.get(key)
        if isinstance(value, str):
            return value
    message = item.get("message")
    if isinstance(message, dict):
        for part in message.get("content", []) or []:
            if isinstance(part, dict) and isinstance(part.get("text"), str):
                return part["text"]
    return ""


def extract_mcp_tool_observation(
    event: CodexEvent,
) -> dict[str, str | bool] | None:
    """Return only safe, enumerated MCP item metadata."""
    item = event.data.get("item")
    if not isinstance(item, dict) or item.get("type") != "mcp_tool_call":
        return None
    raw_status = item.get("status")
    status = (
        raw_status
        if isinstance(raw_status, str)
        and raw_status in {"in_progress", "completed", "failed"}
        else "other"
    )
    server = item.get("server")
    tool = item.get("tool")

    def safe_name(value: object) -> str | None:
        if (
            isinstance(value, str)
            and 0 < len(value) <= 128
            and re.fullmatch(r"[A-Za-z0-9_.:-]+", value)
        ):
            return value
        return None

    result = item.get("result")
    result_error = (
        isinstance(result, dict)
        and result.get("isError") is True
    )
    is_error = (
        status == "failed"
        or item.get("error") is not None
        or result_error
    )
    observation: dict[str, str | bool] = {
        "mcp_item_status": status,
        "mcp_is_error": is_error,
    }
    safe_server = safe_name(server)
    safe_tool = safe_name(tool)
    if safe_server is not None:
        observation["mcp_server"] = safe_server
    if safe_tool is not None:
        observation["mcp_tool"] = safe_tool
    if is_error:
        observation["mcp_error_category"] = "mcp_tool_failed"
    return observation


def extract_usage(event: CodexEvent) -> dict[str, Any]:
    usage = event.data.get("usage")
    return usage if isinstance(usage, dict) else {}
