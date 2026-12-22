"""WeCom SDK send-message adapter for an already connected client."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from typing import Any, Protocol

from backend.channels.transport import SendReceipt, SenderError


WECOM_SAFE_MARKDOWN_BYTES = 20_000
_MAX_SAFE_MARKDOWN_BYTES = WECOM_SAFE_MARKDOWN_BYTES


class WeComSendClient(Protocol):
    @property
    def is_connected(self) -> bool: ...

    async def send_message(self, chatid: str, body: dict[str, Any]) -> Any: ...


def _valid_request_id(value: object) -> str | None:
    if not isinstance(value, str) or not value or len(value) > 255:
        return None
    if any(ord(character) < 32 for character in value):
        return None
    return value


def _is_explicit_ack_rejection(error: Exception) -> bool:
    return isinstance(error, RuntimeError) and str(error).startswith(
        "Reply ack error:"
    )


def _is_connection_not_established(error: Exception) -> bool:
    return isinstance(error, RuntimeError) and str(error).startswith(
        "WebSocket not connected"
    )


class WeComSdkSender:
    """Calls only the public WSClient.send_message method."""

    def __init__(
        self,
        client: WeComSendClient,
        *,
        hard_timeout_seconds: float = 10.0,
    ) -> None:
        if hard_timeout_seconds <= 0:
            raise ValueError("Sender hard timeout must be positive")
        self._client = client
        self._hard_timeout_seconds = float(hard_timeout_seconds)
        self._requires_reset = False
        self._send_lock = asyncio.Lock()
        self._event_loop: asyncio.AbstractEventLoop | None = None

    @property
    def requires_reset(self) -> bool:
        return self._requires_reset

    @property
    def is_connected(self) -> bool:
        if self._requires_reset:
            return False
        try:
            return bool(self._client.is_connected)
        except Exception:
            return False

    @staticmethod
    def _validate_message(userid: str, safe_text: str) -> None:
        if (
            not isinstance(userid, str)
            or not userid
            or len(userid) > 255
            or any(ord(character) < 32 for character in userid)
        ):
            raise SenderError("recipient_inactive", retryable=False)
        if not isinstance(safe_text, str) or not safe_text.strip():
            raise SenderError("unsupported_message_format", retryable=False)
        if len(safe_text.encode("utf-8")) > _MAX_SAFE_MARKDOWN_BYTES:
            raise SenderError("unsupported_message_format", retryable=False)

    async def send_markdown(self, userid: str, safe_text: str) -> SendReceipt:
        self._validate_message(userid, safe_text)
        running_loop = asyncio.get_running_loop()
        if self._event_loop is None:
            self._event_loop = running_loop
        elif self._event_loop is not running_loop:
            raise RuntimeError("WeComSdkSender cannot be shared across event loops")

        async with self._send_lock:
            if self._requires_reset:
                raise SenderError("network_unavailable", retryable=True)
            try:
                connected = bool(self._client.is_connected)
            except Exception:
                connected = False
            if not connected:
                self._requires_reset = True
                raise SenderError("network_unavailable", retryable=True)

            body = {
                "msgtype": "markdown",
                "markdown": {"content": safe_text},
            }
            try:
                frame = await asyncio.wait_for(
                    self._client.send_message(userid, body),
                    timeout=self._hard_timeout_seconds,
                )
            except asyncio.CancelledError:
                self._requires_reset = True
                raise
            except TimeoutError:
                self._requires_reset = True
                raise SenderError(
                    "delivery_unknown",
                    retryable=False,
                    delivery_unknown=True,
                ) from None
            except Exception as error:
                explicit_rejection = _is_explicit_ack_rejection(error)
                not_established = _is_connection_not_established(error)
                self._requires_reset = True
                if explicit_rejection:
                    raise SenderError(
                        "unknown_platform_error",
                        retryable=False,
                    ) from None
                if not_established:
                    raise SenderError(
                        "network_unavailable",
                        retryable=True,
                    ) from None
                raise SenderError(
                    "delivery_unknown",
                    retryable=False,
                    delivery_unknown=True,
                ) from None

            if not isinstance(frame, Mapping):
                self._requires_reset = True
                raise SenderError(
                    "delivery_unknown",
                    retryable=False,
                    delivery_unknown=True,
                )
            errcode = frame.get("errcode")
            if not isinstance(errcode, int) or isinstance(errcode, bool):
                self._requires_reset = True
                raise SenderError(
                    "delivery_unknown",
                    retryable=False,
                    delivery_unknown=True,
                )
            if errcode != 0:
                raise SenderError(
                    "unknown_platform_error",
                    retryable=False,
                )
            headers = frame.get("headers")
            request_id = None
            if isinstance(headers, Mapping):
                request_id = _valid_request_id(headers.get("req_id"))
            return SendReceipt(success=True, platform_request_id=request_id)
