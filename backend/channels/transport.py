"""Minimal transport boundary used by the outbox consumer."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol


@dataclass(frozen=True)
class SendReceipt:
    success: bool
    platform_request_id: str | None = None


class SenderError(Exception):
    """Fixed-code sender failure without retaining the SDK exception."""

    def __init__(
        self,
        error_code: str,
        *,
        retryable: bool,
        delivery_unknown: bool = False,
    ) -> None:
        self.error_code = error_code
        self.retryable = retryable
        self.delivery_unknown = delivery_unknown
        super().__init__(error_code)


class MessageTransport(Protocol):
    @property
    def is_connected(self) -> bool: ...

    @property
    def requires_reset(self) -> bool: ...

    async def send_markdown(self, userid: str, safe_text: str) -> SendReceipt: ...
