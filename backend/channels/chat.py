"""Contracts and fixed responses for ordinary WeCom chat."""

from __future__ import annotations

from enum import StrEnum
from typing import Protocol


CHAT_RESPONSE_CHARACTER_LIMIT = 4000
CHAT_CLARIFICATION_MESSAGE = (
    "这条消息可能只是普通讨论，也可能需要读取文件或执行操作。"
    "请明确是需要直接回答讨论，还是需要执行本地任务。"
)
CHAT_NO_CONVERSATION_MESSAGE = (
    "当前没有活动聊天，请先使用 /new 创建聊天。"
)
CHAT_BUSY_MESSAGE = (
    "当前聊天正在处理另一条消息，请稍后重试。"
)
CHAT_INTERRUPTED_MESSAGE = (
    "普通聊天生成被中断，未创建任务，请重新发送。"
)
ROUTE_STATE_PENDING = "chat_route_pending"
ROUTE_STATE_CHAT = "chat_route_chat"
ROUTE_STATE_EXECUTE = "chat_route_execute"
ROUTE_STATE_EXECUTE_READ = "chat_route_execute_read"
ROUTE_STATE_EXECUTE_WRITE = "chat_route_execute_write"
ROUTE_STATE_CLARIFY = "chat_route_clarify"
ROUTE_STATE_FAILED = "chat_route_failed"
CHAT_FAILURE_MESSAGES = {
    "chat_timeout": "普通聊天响应超时，未创建任务，请稍后重发。",
    "chat_unavailable": "普通聊天暂不可用，未创建任务。",
    "chat_invalid_output": "普通聊天响应无效，未创建任务，请重新发送。",
    "chat_output_too_long": "普通聊天响应过长，未创建任务，请重新发送。",
    "chat_interrupted": CHAT_INTERRUPTED_MESSAGE,
}


class ChatRoute(StrEnum):
    CHAT = "chat"
    EXECUTE = "execute"
    EXECUTE_READ = "execute_read"
    EXECUTE_WRITE = "execute_write"
    CLARIFY = "clarify"


class ChatAdapterErrorCode(StrEnum):
    TIMEOUT = "chat_timeout"
    UNAVAILABLE = "chat_unavailable"
    INVALID_OUTPUT = "chat_invalid_output"
    OUTPUT_TOO_LONG = "chat_output_too_long"


class ChatAdapterError(RuntimeError):
    """Fixed-code model boundary failure without retaining prompt or output."""

    def __init__(self, code: ChatAdapterErrorCode) -> None:
        if not isinstance(code, ChatAdapterErrorCode):
            raise TypeError("code must be a ChatAdapterErrorCode")
        self.code = code
        super().__init__(code.value)


class ChatModelAdapter(Protocol):
    """Pure text-only model boundary with no execution authority."""

    def classify(
        self,
        *,
        text: str,
        history_text: str = "",
    ) -> ChatRoute: ...

    def respond(
        self,
        *,
        text: str,
        history_text: str = "",
    ) -> str: ...


__all__ = [
    "CHAT_BUSY_MESSAGE",
    "CHAT_CLARIFICATION_MESSAGE",
    "CHAT_FAILURE_MESSAGES",
    "CHAT_INTERRUPTED_MESSAGE",
    "CHAT_NO_CONVERSATION_MESSAGE",
    "CHAT_RESPONSE_CHARACTER_LIMIT",
    "ROUTE_STATE_CHAT",
    "ROUTE_STATE_CLARIFY",
    "ROUTE_STATE_EXECUTE",
    "ROUTE_STATE_EXECUTE_READ",
    "ROUTE_STATE_EXECUTE_WRITE",
    "ROUTE_STATE_FAILED",
    "ROUTE_STATE_PENDING",
    "ChatAdapterError",
    "ChatAdapterErrorCode",
    "ChatModelAdapter",
    "ChatRoute",
]
