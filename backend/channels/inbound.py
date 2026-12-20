"""Immutable inbound channel message and result objects."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any
from uuid import UUID


INBOUND_REJECTION_CODES = frozenset(
    {
        "invalid_frame",
        "unsupported_command",
        "unsupported_message_type",
        "unsupported_chat_type",
        "bot_mismatch",
        "invalid_message_id",
        "invalid_sender",
        "invalid_text",
    }
)


class InboundRejectedError(Exception):
    """Fixed-code inbound rejection with no source message retained."""

    def __init__(self, error_code: str) -> None:
        if error_code not in INBOUND_REJECTION_CODES:
            raise ValueError("Unknown inbound rejection code")
        self.error_code = error_code
        super().__init__(error_code)


@dataclass(frozen=True, slots=True, repr=False)
class InboundTextMessage:
    connector_id: UUID
    platform_message_id: str
    platform_user_id: str
    text: str

    def __repr__(self) -> str:
        return (
            "InboundTextMessage("
            f"connector_id={self.connector_id}, "
            "platform_message_id=<redacted>, "
            "platform_user_id=<redacted>, "
            "text=<redacted>)"
        )


@dataclass(frozen=True, slots=True, repr=False)
class QueuedInboundCommand:
    connector_id: UUID
    platform_message_id: str
    platform_user_id: str
    normalized_command: Mapping[str, Any]

    def __post_init__(self) -> None:
        if not isinstance(self.normalized_command, Mapping):
            raise TypeError("normalized_command must be a mapping")
        immutable = MappingProxyType(dict(self.normalized_command))
        object.__setattr__(self, "normalized_command", immutable)

    def __repr__(self) -> str:
        return (
            "QueuedInboundCommand("
            f"connector_id={self.connector_id}, "
            "platform_message_id=<redacted>, "
            "platform_user_id=<redacted>, "
            "normalized_command=<redacted>)"
        )


@dataclass(frozen=True, slots=True)
class InboxWorkerSummary:
    outcome: str
    inbound_id: UUID | None
    result_code: str | None
    retryable: bool
