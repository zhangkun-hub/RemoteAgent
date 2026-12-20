import asyncio
import inspect

import pytest

from backend.channels.transport import SenderError
from backend.channels.wecom_sender import WeComSdkSender


class FakeWeComClient:
    def __init__(
        self,
        *,
        connected=True,
        response=None,
        exception=None,
        delay=0,
    ):
        self.connected = connected
        self.response = response
        self.exception = exception
        self.delay = delay
        self.calls = []

    @property
    def is_connected(self):
        return self.connected

    async def send_message(self, chatid, body):
        self.calls.append((chatid, body))
        if self.delay:
            await asyncio.sleep(self.delay)
        if self.exception is not None:
            raise self.exception
        return self.response


def test_sender_uses_public_method_fixed_markdown_and_returns_req_id():
    client = FakeWeComClient(
        response={
            "headers": {"req_id": "aibot_send_msg-123"},
            "errcode": 0,
            "errmsg": "ok",
        }
    )
    sender = WeComSdkSender(client)
    receipt = asyncio.run(sender.send_markdown("wecom-user", "安全摘要"))
    assert receipt.success is True
    assert receipt.platform_request_id == "aibot_send_msg-123"
    assert client.calls == [
        (
            "wecom-user",
            {
                "msgtype": "markdown",
                "markdown": {"content": "安全摘要"},
            },
        )
    ]
    assert sender.is_connected is True
    assert sender.requires_reset is False
    assert "body" not in inspect.signature(sender.send_markdown).parameters


def test_nonzero_ack_is_unknown_permanent_without_raw_platform_text(capsys):
    client = FakeWeComClient(
        response={
            "headers": {"req_id": "req"},
            "errcode": 9999,
            "errmsg": "RAW_PLATFORM_DETAIL_MUST_NOT_LEAK",
        }
    )
    sender = WeComSdkSender(client)
    with pytest.raises(SenderError) as error:
        asyncio.run(sender.send_markdown("wecom-user", "安全摘要"))
    assert error.value.error_code == "unknown_platform_error"
    assert error.value.retryable is False
    assert str(error.value) == "unknown_platform_error"
    captured = capsys.readouterr()
    assert "RAW_PLATFORM_DETAIL" not in captured.out + captured.err


def test_sdk_timeout_and_outer_timeout_mark_transport_for_reset():
    sdk_timeout_client = FakeWeComClient(exception=TimeoutError())
    sdk_sender = WeComSdkSender(sdk_timeout_client)
    with pytest.raises(SenderError) as sdk_error:
        asyncio.run(sdk_sender.send_markdown("user", "safe"))
    assert sdk_error.value.error_code == "request_timeout"
    assert sdk_error.value.retryable is True
    assert sdk_sender.requires_reset is True

    with pytest.raises(SenderError) as reused:
        asyncio.run(sdk_sender.send_markdown("user", "safe"))
    assert reused.value.error_code == "network_unavailable"
    assert len(sdk_timeout_client.calls) == 1

    slow_client = FakeWeComClient(
        response={"headers": {"req_id": "never"}, "errcode": 0},
        delay=0.2,
    )
    slow_sender = WeComSdkSender(slow_client, hard_timeout_seconds=0.01)
    with pytest.raises(SenderError) as timeout:
        asyncio.run(slow_sender.send_markdown("user", "safe"))
    assert timeout.value.error_code == "request_timeout"
    assert timeout.value.retryable is True
    assert slow_sender.requires_reset is True


def test_disconnected_client_is_not_called_and_transport_is_unusable():
    client = FakeWeComClient(connected=False)
    sender = WeComSdkSender(client)
    for _ in range(2):
        with pytest.raises(SenderError) as error:
            asyncio.run(sender.send_markdown("user", "safe"))
        assert error.value.error_code == "network_unavailable"
        assert error.value.retryable is True
    assert client.calls == []
    assert sender.requires_reset is True


def test_message_length_is_checked_in_utf8_bytes_without_truncation():
    client = FakeWeComClient(response={"headers": {}, "errcode": 0})
    sender = WeComSdkSender(client)
    # Each Chinese character is three bytes in UTF-8.
    with pytest.raises(SenderError) as error:
        asyncio.run(sender.send_markdown("user", "中" * 7000))
    assert error.value.error_code == "unsupported_message_format"
    assert error.value.retryable is False
    assert client.calls == []


def test_unknown_sdk_exception_is_sanitized_and_never_retried(capsys):
    raw = "SDK_RAW_SECRET_TEXT_MUST_NOT_BE_RETAINED"
    client = FakeWeComClient(exception=RuntimeError(raw))
    sender = WeComSdkSender(client)
    with pytest.raises(SenderError) as error:
        asyncio.run(sender.send_markdown("user", "safe"))
    assert error.value.error_code == "unknown_platform_error"
    assert error.value.retryable is False
    assert raw not in str(error.value)
    assert error.value.__cause__ is None
    captured = capsys.readouterr()
    assert raw not in captured.out + captured.err
    assert sender.requires_reset is True
    assert "secret" not in inspect.signature(WeComSdkSender).parameters


def test_cancellation_propagates_and_marks_transport_for_reset():
    async def scenario():
        client = FakeWeComClient(delay=10)
        sender = WeComSdkSender(client, hard_timeout_seconds=20)
        task = asyncio.create_task(sender.send_markdown("user", "safe"))
        await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert sender.requires_reset is True

    asyncio.run(scenario())
