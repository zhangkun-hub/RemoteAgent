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


class GatedWeComClient:
    def __init__(self, *, timeout_after=None):
        self.connected = True
        self.calls = []
        self.active = 0
        self.max_active = 0
        self.entered = asyncio.Event()
        self.release = asyncio.Event()
        self.timeout_after = timeout_after

    @property
    def is_connected(self):
        return self.connected

    async def send_message(self, chatid, body):
        self.calls.append((chatid, body))
        self.active += 1
        self.max_active = max(self.max_active, self.active)
        self.entered.set()
        try:
            if self.timeout_after is not None:
                await asyncio.sleep(self.timeout_after)
            else:
                await self.release.wait()
            return {"headers": {"req_id": f"req-{len(self.calls)}"}, "errcode": 0}
        finally:
            self.active -= 1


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
    assert error.value.delivery_unknown is False
    assert str(error.value) == "unknown_platform_error"
    captured = capsys.readouterr()
    assert "RAW_PLATFORM_DETAIL" not in captured.out + captured.err


@pytest.mark.parametrize(
    "response",
    [
        None,
        {},
        {"errcode": False},
        {"errcode": "0"},
    ],
)
def test_malformed_or_missing_ack_is_delivery_unknown(response):
    client = FakeWeComClient(response=response)
    sender = WeComSdkSender(client)
    with pytest.raises(SenderError) as error:
        asyncio.run(sender.send_markdown("user", "safe"))
    assert error.value.error_code == "delivery_unknown"
    assert error.value.retryable is False
    assert error.value.delivery_unknown is True
    assert sender.requires_reset is True


def test_sdk_timeout_and_outer_timeout_mark_transport_for_reset():
    async def scenario():
        sdk_timeout_client = FakeWeComClient(exception=TimeoutError())
        sdk_sender = WeComSdkSender(sdk_timeout_client)
        with pytest.raises(SenderError) as sdk_error:
            await sdk_sender.send_markdown("user", "safe")
        assert sdk_error.value.error_code == "delivery_unknown"
        assert sdk_error.value.retryable is False
        assert sdk_error.value.delivery_unknown is True
        assert sdk_sender.requires_reset is True

        with pytest.raises(SenderError) as reused:
            await sdk_sender.send_markdown("user", "safe")
        assert reused.value.error_code == "network_unavailable"
        assert len(sdk_timeout_client.calls) == 1

        slow_client = FakeWeComClient(
            response={"headers": {"req_id": "never"}, "errcode": 0},
            delay=0.2,
        )
        slow_sender = WeComSdkSender(slow_client, hard_timeout_seconds=0.01)
        with pytest.raises(SenderError) as timeout:
            await slow_sender.send_markdown("user", "safe")
        assert timeout.value.error_code == "delivery_unknown"
        assert timeout.value.retryable is False
        assert timeout.value.delivery_unknown is True
        assert slow_sender.requires_reset is True

    asyncio.run(scenario())


def test_disconnected_client_is_not_called_and_transport_is_unusable():
    async def scenario():
        client = FakeWeComClient(connected=False)
        sender = WeComSdkSender(client)
        for _ in range(2):
            with pytest.raises(SenderError) as error:
                await sender.send_markdown("user", "safe")
            assert error.value.error_code == "network_unavailable"
            assert error.value.retryable is True
            assert error.value.delivery_unknown is False
        assert client.calls == []
        assert sender.requires_reset is True

    asyncio.run(scenario())


def test_message_length_is_checked_in_utf8_bytes_without_truncation():
    client = FakeWeComClient(response={"headers": {}, "errcode": 0})
    sender = WeComSdkSender(client)
    # Each Chinese character is three bytes in UTF-8.
    with pytest.raises(SenderError) as error:
        asyncio.run(sender.send_markdown("user", "中" * 7000))
    assert error.value.error_code == "unsupported_message_format"
    assert error.value.retryable is False
    assert client.calls == []


def test_unknown_sdk_exception_marks_delivery_unknown_without_retaining_text(capsys):
    raw = "SDK_RAW_SECRET_TEXT_MUST_NOT_BE_RETAINED"
    client = FakeWeComClient(exception=RuntimeError(raw))
    sender = WeComSdkSender(client)
    with pytest.raises(SenderError) as error:
        asyncio.run(sender.send_markdown("user", "safe"))
    assert error.value.error_code == "delivery_unknown"
    assert error.value.retryable is False
    assert error.value.delivery_unknown is True
    assert raw not in str(error.value)
    assert error.value.__cause__ is None
    captured = capsys.readouterr()
    assert raw not in captured.out + captured.err
    assert sender.requires_reset is True
    assert "secret" not in inspect.signature(WeComSdkSender).parameters


@pytest.mark.parametrize(
    ("exception", "expected_code", "retryable", "delivery_unknown"),
    [
        (
            RuntimeError(
                "Reply ack error: errcode=40001, errmsg=explicit rejection"
            ),
            "unknown_platform_error",
            False,
            False,
        ),
        (
            RuntimeError("WebSocket not connected, unable to send data"),
            "network_unavailable",
            True,
            False,
        ),
    ],
)
def test_sender_distinguishes_explicit_failures_from_ambiguous_timeouts(
    exception,
    expected_code,
    retryable,
    delivery_unknown,
):
    client = FakeWeComClient(exception=exception)
    sender = WeComSdkSender(client)
    with pytest.raises(SenderError) as error:
        asyncio.run(sender.send_markdown("user", "safe"))
    assert error.value.error_code == expected_code
    assert error.value.retryable is retryable
    assert error.value.delivery_unknown is delivery_unknown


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


def test_concurrent_send_calls_are_serialized_by_sender_lock():
    async def scenario():
        client = GatedWeComClient()
        sender = WeComSdkSender(client, hard_timeout_seconds=1)
        first = asyncio.create_task(sender.send_markdown("user", "first"))
        await client.entered.wait()
        second = asyncio.create_task(sender.send_markdown("user", "second"))
        await asyncio.sleep(0)
        assert len(client.calls) == 1
        assert client.max_active == 1
        client.release.set()
        receipts = await asyncio.gather(first, second)
        assert [item.platform_request_id for item in receipts] == ["req-1", "req-2"]
        assert len(client.calls) == 2
        assert client.max_active == 1

    asyncio.run(scenario())


def test_waiting_sender_does_not_call_client_after_first_timeout():
    async def scenario():
        client = GatedWeComClient()
        sender = WeComSdkSender(client, hard_timeout_seconds=0.02)
        first = asyncio.create_task(sender.send_markdown("user", "first"))
        await client.entered.wait()
        second = asyncio.create_task(sender.send_markdown("user", "second"))
        with pytest.raises(SenderError) as first_error:
            await first
        assert first_error.value.error_code == "delivery_unknown"
        assert first_error.value.delivery_unknown is True
        with pytest.raises(SenderError) as second_error:
            await second
        assert second_error.value.error_code == "network_unavailable"
        assert len(client.calls) == 1
        assert sender.requires_reset is True

    asyncio.run(scenario())


def test_cancel_releases_lock_and_waiting_call_observes_reset():
    async def scenario():
        client = GatedWeComClient()
        sender = WeComSdkSender(client, hard_timeout_seconds=20)
        first = asyncio.create_task(sender.send_markdown("user", "first"))
        await client.entered.wait()
        second = asyncio.create_task(sender.send_markdown("user", "second"))
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        with pytest.raises(SenderError) as second_error:
            await asyncio.wait_for(second, timeout=1)
        assert second_error.value.error_code == "network_unavailable"
        assert len(client.calls) == 1
        assert sender.requires_reset is True

    asyncio.run(scenario())


def test_cancelling_lock_waiter_does_not_reset_or_disrupt_holder():
    async def scenario():
        client = GatedWeComClient()
        sender = WeComSdkSender(client, hard_timeout_seconds=20)
        holder = asyncio.create_task(sender.send_markdown("user", "first"))
        await client.entered.wait()
        waiter = asyncio.create_task(sender.send_markdown("user", "second"))
        await asyncio.sleep(0)
        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter

        assert sender.requires_reset is False
        assert len(client.calls) == 1
        assert holder.done() is False

        client.release.set()
        receipt = await holder
        assert receipt.success is True
        assert len(client.calls) == 1

        follow_up = await sender.send_markdown("user", "third")
        assert follow_up.success is True
        assert len(client.calls) == 2
        assert client.max_active == 1
        assert sender.requires_reset is False

    asyncio.run(scenario())


def test_sender_rejects_sharing_across_event_loops():
    client = FakeWeComClient(response={"headers": {}, "errcode": 0})
    sender = WeComSdkSender(client)
    asyncio.run(sender.send_markdown("user", "one"))
    with pytest.raises(RuntimeError, match="event loops"):
        asyncio.run(sender.send_markdown("user", "two"))
    assert len(client.calls) == 1
