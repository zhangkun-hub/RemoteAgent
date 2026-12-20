"""Strict conversion of WeCom SDK text message frames."""

from __future__ import annotations

from collections.abc import Mapping
import re
from typing import Any
from uuid import UUID

from backend.channels.inbound import InboundRejectedError, InboundTextMessage


_PLATFORM_USER_ID = re.compile(r"[A-Za-z0-9_.@-]{1,255}")
_MAX_TEXT_CHARACTERS = 512


class WeComInboundAdapter:
    def __init__(self, connector_id: UUID, expected_bot_id: str) -> None:
        if not isinstance(connector_id, UUID):
            raise ValueError("connector_id must be a UUID")
        if (
            not isinstance(expected_bot_id, str)
            or not expected_bot_id
            or len(expected_bot_id) > 255
            or any(
                character.isspace() or ord(character) < 32
                for character in expected_bot_id
            )
        ):
            raise ValueError("Invalid expected WeCom bot ID")
        self._connector_id = connector_id
        self._expected_bot_id = expected_bot_id

    def parse_text_frame(self, frame: object) -> InboundTextMessage:
        failure_code: str | None = None
        try:
            return self._parse_text_frame(frame)
        except InboundRejectedError as error:
            failure_code = error.error_code
        except Exception:
            failure_code = "invalid_frame"
        assert failure_code is not None
        raise InboundRejectedError(failure_code)

    def _parse_text_frame(self, frame: object) -> InboundTextMessage:
        if not isinstance(frame, Mapping):
            raise InboundRejectedError("invalid_frame")
        if frame.get("cmd") != "aibot_msg_callback":
            raise InboundRejectedError("unsupported_command")

        body = frame.get("body")
        if not isinstance(body, Mapping):
            raise InboundRejectedError("invalid_frame")
        if body.get("msgtype") != "text":
            raise InboundRejectedError("unsupported_message_type")
        if body.get("chattype") != "single" or "chatid" in body:
            raise InboundRejectedError("unsupported_chat_type")
        if body.get("aibotid") != self._expected_bot_id:
            raise InboundRejectedError("bot_mismatch")

        platform_message_id = body.get("msgid")
        if (
            not isinstance(platform_message_id, str)
            or not 1 <= len(platform_message_id) <= 255
            or platform_message_id != platform_message_id.strip()
            or any(
                ord(character) < 32 or ord(character) == 127
                for character in platform_message_id
            )
        ):
            raise InboundRejectedError("invalid_message_id")

        sender = body.get("from")
        if not isinstance(sender, Mapping):
            raise InboundRejectedError("invalid_sender")
        platform_user_id = sender.get("userid")
        if (
            not isinstance(platform_user_id, str)
            or _PLATFORM_USER_ID.fullmatch(platform_user_id) is None
        ):
            raise InboundRejectedError("invalid_sender")

        text = body.get("text")
        if not isinstance(text, Mapping):
            raise InboundRejectedError("invalid_text")
        content = text.get("content")
        if not isinstance(content, str) or len(content) > _MAX_TEXT_CHARACTERS:
            raise InboundRejectedError("invalid_text")

        return InboundTextMessage(
            connector_id=self._connector_id,
            platform_message_id=platform_message_id,
            platform_user_id=platform_user_id,
            text=content,
        )
