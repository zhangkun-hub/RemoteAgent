"""Outbound channel transport and delivery runtime.

Exports are loaded lazily so the supervised Worker entry point can configure
logging before importing channel business modules.
"""

from typing import Any


__all__ = [
    "ChannelOutboxConsumer",
    "ConsumerResult",
    "MessageTransport",
    "SendReceipt",
    "SenderError",
    "WeComSdkSender",
]


def __getattr__(name: str) -> Any:
    if name in {"ChannelOutboxConsumer", "ConsumerResult"}:
        from backend.channels.outbox_consumer import (
            ChannelOutboxConsumer,
            ConsumerResult,
        )

        values = {
            "ChannelOutboxConsumer": ChannelOutboxConsumer,
            "ConsumerResult": ConsumerResult,
        }
    elif name in {"MessageTransport", "SendReceipt", "SenderError"}:
        from backend.channels.transport import (
            MessageTransport,
            SendReceipt,
            SenderError,
        )

        values = {
            "MessageTransport": MessageTransport,
            "SendReceipt": SendReceipt,
            "SenderError": SenderError,
        }
    elif name == "WeComSdkSender":
        from backend.channels.wecom_sender import WeComSdkSender

        values = {"WeComSdkSender": WeComSdkSender}
    else:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    globals().update(values)
    return values[name]
