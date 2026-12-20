"""Safe logger adapter for SDK messages that may contain user content."""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable


SAFE_LOG_EVENTS = frozenset(
    {
        "authentication_failure",
        "authentication_success",
        "connection_established",
        "connection_lost",
        "heartbeat_timeout",
        "sdk_error",
        "sdk_retry_suppressed",
        "sdk_warning",
    }
)

SDK_DEPENDENCY_LOGGERS = (
    "websockets",
    "websockets.client",
    "websockets.protocol",
    "aiohttp",
    "aiohttp.client",
)


def suppress_sdk_dependency_logging() -> None:
    """Suppress known SDK dependencies without touching root or app loggers."""
    level = logging.CRITICAL + 1
    for name in SDK_DEPENDENCY_LOGGERS:
        logging.getLogger(name).setLevel(level)


class SafeSdkLogger:
    """SDK Logger protocol implementation that emits only fixed event codes."""

    def __init__(self, sink: Callable[[str], None] | None = None) -> None:
        self._sink = sink
        self._lock = threading.Lock()
        self._authentication_failed = False
        self._authentication_succeeded = False

    @property
    def authentication_failed_seen(self) -> bool:
        with self._lock:
            return self._authentication_failed

    @property
    def authentication_succeeded_seen(self) -> bool:
        with self._lock:
            return self._authentication_succeeded

    def _emit(self, event_code: str) -> None:
        if event_code not in SAFE_LOG_EVENTS:
            event_code = "sdk_warning"
        with self._lock:
            if event_code == "authentication_failure":
                self._authentication_failed = True
            elif event_code == "authentication_success":
                self._authentication_succeeded = True
        if self._sink is not None:
            try:
                self._sink(event_code)
            except Exception:
                # Logging must never affect SDK operation or leak its input.
                pass

    @staticmethod
    def _message_text(message: object) -> str:
        try:
            return str(message)
        except Exception:
            return ""

    def debug(self, message: str, *args: object) -> None:
        return None

    def info(self, message: str, *args: object) -> None:
        text = self._message_text(message)
        if text == "Authentication successful":
            self._emit("authentication_success")
        elif text.startswith("WebSocket connection established"):
            self._emit("connection_established")

    def warn(self, message: str, *args: object) -> None:
        text = self._message_text(message)
        if text.startswith("No heartbeat ack received"):
            self._emit("heartbeat_timeout")
        elif text.startswith("Authentication failed"):
            self._emit("authentication_failure")
        elif text.startswith("WebSocket connection closed"):
            self._emit("connection_lost")
        elif text.startswith("Max reconnect attempts reached"):
            self._emit("sdk_retry_suppressed")
        else:
            self._emit("sdk_warning")

    def error(self, message: str, *args: object) -> None:
        text = self._message_text(message)
        if text.startswith("Authentication failed"):
            self._emit("authentication_failure")
        elif text.startswith("Max reconnect attempts reached"):
            self._emit("sdk_retry_suppressed")
        elif text.startswith(("WebSocket connection closed", "WebSocket not connected")):
            self._emit("connection_lost")
        else:
            self._emit("sdk_error")
