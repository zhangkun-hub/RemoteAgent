from __future__ import annotations

from dataclasses import FrozenInstanceError
from types import MappingProxyType
from uuid import uuid4

import pytest

from backend.channels.inbound import (
    InboundRejectedError,
    InboundTextMessage,
    QueuedInboundCommand,
)
from backend.channels.wecom_inbound import WeComInboundAdapter


CONNECTOR_ID = uuid4()
BOT_ID = "bot-123@wecom"
MARKER = "SECRET_MESSAGE_BODY_AND_USER_42"


def _frame(**overrides):
    frame = {
        "cmd": "aibot_msg_callback",
        "headers": {"req_id": "HEADER_REQ_ID_MUST_NOT_BE_USED"},
        "body": {
            "msgid": "message-id-123",
            "aibotid": BOT_ID,
            "chattype": "single",
            "from": {"userid": "platform-user_1"},
            "msgtype": "text",
            "text": {"content": "/run project session inspect_project"},
            "response_url": "https://example.invalid/must-not-be-used",
            "quote": {"text": {"content": MARKER}},
            "user_id": "forged-owner-id",
        },
    }
    for path, value in overrides.items():
        target = frame
        parts = path.split(".")
        for part in parts[:-1]:
            target = target[part]
        if value is _DELETE:
            target.pop(parts[-1], None)
        else:
            target[parts[-1]] = value
    return frame


_DELETE = object()


def _adapter():
    return WeComInboundAdapter(CONNECTOR_ID, BOT_ID)


def test_valid_single_chat_text_frame_maps_only_safe_fields():
    frame = _frame()
    original = frame.copy()

    message = _adapter().parse_text_frame(frame)

    assert message == InboundTextMessage(
        connector_id=CONNECTOR_ID,
        platform_message_id="message-id-123",
        platform_user_id="platform-user_1",
        text="/run project session inspect_project",
    )
    assert frame == original
    rendered = repr(message)
    assert "/run project" not in rendered
    assert "platform-user_1" not in rendered
    assert "message-id-123" not in rendered
    assert "connector_id=" in rendered


def test_header_req_id_is_never_used_as_platform_message_id():
    frame = _frame(**{"body.msgid": _DELETE})
    with pytest.raises(InboundRejectedError) as error:
        _adapter().parse_text_frame(frame)
    assert error.value.error_code == "invalid_message_id"
    assert str(error.value) == "invalid_message_id"


def test_adapter_ignores_unknown_fields_and_untrusted_identity_fields():
    frame = _frame()
    frame["body"]["owner_id"] = "forged-owner"
    frame["body"]["username"] = "administrator"
    frame["body"]["role"] = "admin"
    frame["body"]["policy"] = {"risk": "low"}
    message = _adapter().parse_text_frame(frame)
    assert message.platform_user_id == "platform-user_1"
    assert not hasattr(message, "response_url")
    assert not hasattr(message, "quote")
    assert not hasattr(message, "user_id")


@pytest.mark.parametrize(
    ("overrides", "expected_code"),
    [
        ({"cmd": "aibot_event_callback"}, "unsupported_command"),
        ({"body": []}, "invalid_frame"),
        ({"body.msgtype": "image"}, "unsupported_message_type"),
        ({"body.chattype": "group"}, "unsupported_chat_type"),
        ({"body.chattype": _DELETE}, "unsupported_chat_type"),
        ({"body.chatid": "group-chat-id"}, "unsupported_chat_type"),
        ({"body.aibotid": "other-bot"}, "bot_mismatch"),
        ({"body.aibotid": _DELETE}, "bot_mismatch"),
        ({"body.msgid": ""}, "invalid_message_id"),
        ({"body.msgid": " leading"}, "invalid_message_id"),
        ({"body.msgid": "bad\x00id"}, "invalid_message_id"),
        ({"body.msgid": "x" * 256}, "invalid_message_id"),
        ({"body.from": []}, "invalid_sender"),
        ({"body.from.userid": "bad user"}, "invalid_sender"),
        ({"body.from.userid": "x" * 256}, "invalid_sender"),
        ({"body.text": []}, "invalid_text"),
        ({"body.text.content": 123}, "invalid_text"),
        ({"body.text.content": "x" * 513}, "invalid_text"),
    ],
)
def test_invalid_frame_is_rejected_with_fixed_code_and_no_raw_value(
    overrides,
    expected_code,
):
    with pytest.raises(InboundRejectedError) as error:
        _adapter().parse_text_frame(_frame(**overrides))
    assert error.value.error_code == expected_code
    assert str(error.value) == expected_code
    assert error.value.args == (expected_code,)
    assert error.value.__cause__ is None
    assert error.value.__context__ is None
    assert MARKER not in str(error.value)


@pytest.mark.parametrize("frame", [None, [], "raw frame", {}, {"cmd": None}])
def test_non_mapping_or_unknown_frame_errors_are_fixed(frame):
    with pytest.raises(InboundRejectedError) as error:
        _adapter().parse_text_frame(frame)
    assert error.value.error_code in {
        "invalid_frame",
        "unsupported_command",
    }
    assert frame is None or str(frame) not in str(error.value)


@pytest.mark.parametrize(
    ("connector_id", "bot_id"),
    [
        ("not-a-uuid", BOT_ID),
        (uuid4(), ""),
        (uuid4(), "bot with space"),
        (uuid4(), "b" * 256),
    ],
)
def test_adapter_constructor_rejects_invalid_trusted_configuration(
    connector_id,
    bot_id,
):
    with pytest.raises(ValueError):
        WeComInboundAdapter(connector_id, bot_id)


def test_inbound_objects_are_immutable_and_safe_repr():
    message = InboundTextMessage(
        connector_id=CONNECTOR_ID,
        platform_message_id=MARKER,
        platform_user_id=MARKER,
        text=MARKER,
    )
    with pytest.raises(FrozenInstanceError):
        message.text = "changed"

    source = {
        "name": "run",
        "version": 1,
        "project_id": str(uuid4()),
        "session_id": str(uuid4()),
        "template_id": "inspect_project",
    }
    queued = QueuedInboundCommand(
        connector_id=CONNECTOR_ID,
        platform_message_id=MARKER,
        platform_user_id=MARKER,
        normalized_command=source,
    )
    assert isinstance(queued.normalized_command, MappingProxyType)
    source["template_id"] = "changed"
    assert queued.normalized_command["template_id"] == "inspect_project"
    with pytest.raises(TypeError):
        queued.normalized_command["template_id"] = "changed"
    with pytest.raises(FrozenInstanceError):
        queued.platform_user_id = "changed"
    assert MARKER not in repr(queued)
    assert "inspect_project" not in repr(queued)
