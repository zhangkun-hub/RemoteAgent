from __future__ import annotations

import asyncio
import threading
from uuid import uuid4

import pytest

from backend.channels.connector import ConnectorRuntime, ConnectorState
from backend.channels.inbound import (
    InboxWorkerSummary,
    QueuedInboundCommand,
)
from backend.channels.inbound_staging import (
    InboundStagingQueue,
    StagingState,
)
from backend.channels.inbox_runner import (
    InboxRunResult,
    InboxRunner,
)
from backend.channels.wecom_client import (
    WeComClientHandle,
    WeComClientSetupError,
)


BOT_ID = "staging-bot"
CONNECTOR_ID = uuid4()
PROJECT_ID = uuid4()
SESSION_ID = uuid4()


class CallbackClient:
    def __init__(self):
        self.is_connected = True
        self.handlers = {}

    def on(self, event_name, callback):
        self.handlers.setdefault(event_name, []).append(callback)

    def emit(self, event_name, *args):
        for callback in self.handlers.get(event_name, []):
            callback(*args)


class CallbackFactory:
    def __init__(
        self,
        *,
        messages=(),
        create_block=False,
        create_error=None,
        close_block=False,
    ):
        self.messages = list(messages)
        self.create_block = create_block
        self.create_error = create_error
        self.close_block = close_block
        self.callbacks = None
        self.client = None
        self.handle = None
        self.create_started = asyncio.Event()
        self.create_release = asyncio.Event()
        self.close_started = asyncio.Event()
        self.close_release = asyncio.Event()
        self.create_calls = 0
        self.close_calls = 0

    async def create(self, connector_id):
        self.create_calls += 1
        self.create_started.set()
        if self.create_block:
            await self.create_release.wait()
        client = CallbackClient()
        self.client = client
        if self.callbacks is not None:
            self.callbacks.configure_client(client)
        for frame in self.messages:
            client.emit("message.text", frame)
        if self.create_error is not None:
            raise self.create_error
        handle = WeComClientHandle(
            connector_id=connector_id,
            client=client,
        )
        self.handle = handle
        return handle

    async def close(self, handle):
        self.close_calls += 1
        self.close_started.set()
        if self.close_block:
            await self.close_release.wait()
        handle.closed = True
        handle.client.is_connected = False


class IdleOutboxRunner:
    def __init__(self, *, run_after_stop_block=False):
        self.started = asyncio.Event()
        self.stop_event = asyncio.Event()
        self.run_release = asyncio.Event()
        self.run_after_stop_block = run_after_stop_block
        self.request_stop_entered = asyncio.Event()
        self.request_stop_calls = 0
        self.stop_calls = 0

    async def run_forever(self):
        self.started.set()
        await self.stop_event.wait()
        if self.run_after_stop_block:
            await self.run_release.wait()

    def request_stop(self):
        self.request_stop_calls += 1
        self.stop_event.set()
        self.request_stop_entered.set()

    async def shutdown(self):
        self.stop_calls += 1


class RecordingInboxRunner(InboxRunner):
    def __init__(self, *, queue_capacity=100):
        super().__init__(
            lambda: None,
            CONNECTOR_ID,
            BOT_ID,
            queue_capacity=queue_capacity,
        )
        self.items = []
        self.item_added = asyncio.Event()
        self.run_calls = 0

    async def run_once(self):
        self.run_calls += 1
        item = self._take_next_item()
        if item is None:
            return InboxRunResult(
                outcome="empty",
                inbound_id=None,
                result_code=None,
                retryable=False,
            )
        self.items.append(
            (
                item.platform_message_id,
                item.normalized_command["template_id"],
            )
        )
        self.item_added.set()
        return InboxRunResult(
            outcome="completed",
            inbound_id=uuid4(),
            result_code="task_created",
            retryable=False,
        )


class FailingStagedInboxRunner(RecordingInboxRunner):
    def submit_staged_frame(self, token, frame):
        raise RuntimeError("staged handoff exploded")


def _frame(msgid: str, template_id: str = "inspect_project"):
    return {
        "cmd": "aibot_msg_callback",
        "headers": {"req_id": f"req-{msgid}"},
        "body": {
            "msgid": msgid,
            "aibotid": BOT_ID,
            "chattype": "single",
            "from": {"userid": "platform-user"},
            "msgtype": "text",
            "text": {
                "content": f"/run {PROJECT_ID} {SESSION_ID} {template_id}"
            },
        },
    }


def _runtime(
    factories,
    inbox_runner,
    *,
    staging_factory=None,
    outbox_runner_configs=None,
    staging_drain_timeout_seconds=0.2,
    shutdown_timeout_seconds=0.5,
    inbox_idle_interval=0.01,
):
    outbox_runners = []
    outbox_runner_configs = list(outbox_runner_configs or [])
    events = {
        index: asyncio.Event()
        for index in range(1, len(factories) + 1)
    }

    def factory_builder(callbacks):
        factory = factories[callbacks.generation - 1]
        factory.callbacks = callbacks
        return factory

    def runner_builder(generation, _handle, _sender):
        index = generation - 1
        config = (
            outbox_runner_configs[index]
            if index < len(outbox_runner_configs)
            else {}
        )
        runner = IdleOutboxRunner(**config)
        outbox_runners.append(runner)
        events[generation].set()
        return runner

    async def backoff(_delay):
        return None

    runtime = ConnectorRuntime(
        CONNECTOR_ID,
        factory_builder=factory_builder,
        outbox_runner_builder=runner_builder,
        inbox_runner=inbox_runner,
        staging_factory=staging_factory,
        shutdown_timeout_seconds=shutdown_timeout_seconds,
        staging_drain_timeout_seconds=staging_drain_timeout_seconds,
        inbox_idle_interval=inbox_idle_interval,
        backoff_sleep=backoff,
    )
    return runtime, outbox_runners, events


def _completed_summary():
    return InboxWorkerSummary(
        outcome="completed",
        inbound_id=uuid4(),
        result_code="task_created",
        retryable=False,
    )


async def _wait_items(runner, count, timeout=1.0):
    async def wait():
        while len(runner.items) < count:
            runner.item_added.clear()
            if len(runner.items) >= count:
                return
            await runner.item_added.wait()

    await asyncio.wait_for(wait(), timeout=timeout)


async def _wait_for_runtime_deadline(runtime):
    generation = runtime._current_generation
    assert generation is not None
    deadline = generation.staging_deadline
    assert deadline is not None
    remaining = deadline - asyncio.get_running_loop().time()
    if remaining > 0:
        await asyncio.sleep(remaining + 0.01)


async def _wait_state(runtime, expected, timeout=1.0):
    async def wait():
        while runtime.state is not expected:
            await asyncio.sleep(0)

    await asyncio.wait_for(wait(), timeout=timeout)


def test_staged_frame_can_submit_while_socket_disconnected_but_normal_cannot():
    runner = RecordingInboxRunner()
    handle = WeComClientHandle(
        connector_id=CONNECTOR_ID,
        client=CallbackClient(),
    )
    token = runner.activate_connection(handle)
    handle.client.is_connected = False

    normal = runner.submit_frame(token, _frame("normal"))
    staged = runner.submit_staged_frame(token, _frame("staged"))
    assert normal.accepted is False
    assert normal.code == "connection_unavailable"
    assert staged.accepted is True

    runner.invalidate_connection(token)
    stale = runner.submit_staged_frame(token, _frame("stale"))
    assert stale.code == "stale_connection"

    second_token = runner.activate_connection(
        WeComClientHandle(
            connector_id=CONNECTOR_ID,
            client=CallbackClient(),
        )
    )
    old_generation = runner.submit_staged_frame(token, _frame("old"))
    assert old_generation.code == "stale_connection"
    assert second_token.generation > token.generation


@pytest.mark.asyncio
async def test_generation_switch_is_rejected_while_inbox_work_is_in_flight():
    runner = RecordingInboxRunner()
    old_handle = WeComClientHandle(
        connector_id=CONNECTOR_ID,
        client=CallbackClient(),
    )
    token = runner.activate_connection(old_handle)
    assert runner.submit_frame(token, _frame("inflight-switch")).accepted
    entered = threading.Event()
    release = threading.Event()

    def controlled(_item):
        entered.set()
        assert release.wait(timeout=2.0)
        return _completed_summary()

    runner._process_item = controlled
    run_task = asyncio.create_task(InboxRunner.run_once(runner))
    try:
        assert await asyncio.wait_for(
            asyncio.to_thread(entered.wait, 1.0),
            timeout=0.5,
        )
        with pytest.raises(RuntimeError, match="in flight"):
            runner.activate_connection(
                WeComClientHandle(
                    connector_id=CONNECTOR_ID,
                    client=CallbackClient(),
                )
            )
        release.set()
        await asyncio.wait_for(run_task, timeout=1.0)
        await asyncio.wait_for(runner.wait_until_idle(), timeout=1.0)
        new_token = runner.activate_connection(
            WeComClientHandle(
                connector_id=CONNECTOR_ID,
                client=CallbackClient(),
            )
        )
        assert new_token.generation > token.generation
    finally:
        release.set()


@pytest.mark.asyncio
async def test_inbox_wait_until_idle_shares_inflight_task_and_preserves_cancel():
    runner = RecordingInboxRunner()
    # Replace run_once with a real shielded worker using the existing queue.
    runner._queue.put_nowait(
        QueuedInboundCommand(
            connector_id=CONNECTOR_ID,
            platform_message_id="inflight",
            platform_user_id="platform-user",
            normalized_command={
                "name": "run",
                "version": 1,
                "project_id": str(PROJECT_ID),
                "session_id": str(SESSION_ID),
                "template_id": "inspect_project",
            },
        )
    )
    entered = threading.Event()
    release = threading.Event()
    calls = 0

    def controlled(_item):
        nonlocal calls
        calls += 1
        entered.set()
        assert release.wait(timeout=2.0)
        return InboxWorkerSummary(
            outcome="completed",
            inbound_id=uuid4(),
            result_code="task_created",
            retryable=False,
        )

    runner._process_item = controlled

    async def scenario():
        run_task = asyncio.create_task(InboxRunner.run_once(runner))
        assert await asyncio.wait_for(
            asyncio.to_thread(entered.wait, 1.0),
            timeout=0.5,
        )
        run_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(run_task, timeout=0.5)
        first = asyncio.create_task(runner.wait_until_idle())
        second = asyncio.create_task(runner.wait_until_idle())
        await asyncio.sleep(0)
        assert first.done() is False
        assert second.done() is False
        release.set()
        await asyncio.wait_for(
            asyncio.gather(first, second),
            timeout=1.0,
        )
        assert calls == 1
        assert runner._inflight_task is None

    await scenario()


@pytest.mark.asyncio
async def test_inbox_wait_until_idle_propagates_worker_exception():
    runner = RecordingInboxRunner()
    runner._queue.put_nowait(
        QueuedInboundCommand(
            connector_id=CONNECTOR_ID,
            platform_message_id="failing",
            platform_user_id="platform-user",
            normalized_command={
                "name": "run",
                "version": 1,
                "project_id": str(PROJECT_ID),
                "session_id": str(SESSION_ID),
                "template_id": "inspect_project",
            },
        )
    )
    entered = asyncio.Event()
    release = asyncio.Event()

    async def failing_worker(_item):
        entered.set()
        await release.wait()
        raise RuntimeError("worker failed")

    runner._run_worker = failing_worker

    async def scenario():
        run_task = asyncio.create_task(InboxRunner.run_once(runner))
        await asyncio.wait_for(entered.wait(), timeout=0.5)
        run_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await run_task
        waiter = asyncio.create_task(runner.wait_until_idle())
        release.set()
        with pytest.raises(RuntimeError, match="worker failed"):
            await asyncio.wait_for(waiter, timeout=1.0)
        assert runner._inflight_task is None

    await scenario()


@pytest.mark.asyncio
async def test_cancelled_idle_waiter_does_not_cancel_inflight_worker():
    runner = RecordingInboxRunner()
    runner._queue.put_nowait(
        QueuedInboundCommand(
            connector_id=CONNECTOR_ID,
            platform_message_id="idle-waiter",
            platform_user_id="platform-user",
            normalized_command={
                "name": "run",
                "version": 1,
                "project_id": str(PROJECT_ID),
                "session_id": str(SESSION_ID),
                "template_id": "inspect_project",
            },
        )
    )
    entered = threading.Event()
    release = threading.Event()
    calls = 0

    def controlled(_item):
        nonlocal calls
        calls += 1
        entered.set()
        assert release.wait(timeout=2.0)
        return _completed_summary()

    runner._process_item = controlled
    run_task = asyncio.create_task(InboxRunner.run_once(runner))
    try:
        assert await asyncio.wait_for(
            asyncio.to_thread(entered.wait, 1.0),
            timeout=0.5,
        )
        waiter = asyncio.create_task(runner.wait_until_idle())
        await asyncio.sleep(0)
        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter
        assert run_task.done() is False
        assert calls == 1

        second_waiter = asyncio.create_task(runner.wait_until_idle())
        await asyncio.sleep(0)
        assert second_waiter.done() is False
        release.set()
        await asyncio.wait_for(
            asyncio.gather(run_task, second_waiter),
            timeout=1.0,
        )
        assert calls == 1
        assert runner._inflight_task is None
    finally:
        release.set()


@pytest.mark.asyncio
async def test_runtime_drains_factory_time_messages_fifo_and_stops():
    inbox = RecordingInboxRunner()
    factory = CallbackFactory(
        messages=[
            _frame("first"),
            _frame("second"),
        ]
    )
    runtime, _outbox, events = _runtime([factory], inbox)
    run_task = asyncio.create_task(runtime.run())
    await asyncio.wait_for(events[1].wait(), timeout=0.5)

    await _wait_items(inbox, 2)
    assert inbox.items == [
        ("first", "inspect_project"),
        ("second", "inspect_project"),
    ]
    assert runtime.state is ConnectorState.RUNNING
    assert runtime.staging_handed_off_count == 2
    assert factory.callbacks.staging.state is StagingState.ACTIVE

    runtime.request_stop()
    assert await asyncio.wait_for(run_task, timeout=1.0) is ConnectorState.STOPPED
    assert factory.callbacks.staging.state is StagingState.CLOSED


@pytest.mark.asyncio
async def test_factory_failure_closes_staging_and_counts_dropped():
    inbox = RecordingInboxRunner()
    factory = CallbackFactory(
        messages=[_frame("one"), _frame("two")],
        create_error=WeComClientSetupError(
            "authentication_failed",
            retryable=False,
        ),
    )
    runtime, _outbox, _events = _runtime([factory], inbox)

    result = await asyncio.wait_for(runtime.run(), timeout=1.0)
    assert result is ConnectorState.FAILED
    assert factory.callbacks.staging.state is StagingState.CLOSED
    assert runtime.staging_dropped_count == 2
    assert inbox.items == []


@pytest.mark.asyncio
async def test_staging_full_rejects_new_frame_without_overwrite():
    inbox = RecordingInboxRunner()
    factory = CallbackFactory(
        messages=[_frame("first"), _frame("second")]
    )

    def small_staging(notify):
        return InboundStagingQueue(
            max_messages=1,
            notify=notify,
        )

    runtime, _outbox, events = _runtime(
        [factory],
        inbox,
        staging_factory=small_staging,
    )
    run_task = asyncio.create_task(runtime.run())
    await asyncio.wait_for(events[1].wait(), timeout=0.5)
    await _wait_items(inbox, 1)

    assert inbox.items == [("first", "inspect_project")]
    counts = factory.callbacks.staging.rejection_counts()
    assert counts["staging_full"] == 1
    runtime.request_stop()
    await asyncio.wait_for(run_task, timeout=1.0)


@pytest.mark.asyncio
async def test_inbox_queue_full_backpressure_drains_all_staged_frames():
    inbox = RecordingInboxRunner(queue_capacity=1)
    factory = CallbackFactory(
        messages=[
            _frame("one"),
            _frame("two"),
            _frame("three"),
        ]
    )
    runtime, _outbox, events = _runtime([factory], inbox)
    run_task = asyncio.create_task(runtime.run())
    await asyncio.wait_for(events[1].wait(), timeout=0.5)
    await _wait_items(inbox, 3)

    assert [item[0] for item in inbox.items] == ["one", "two", "three"]
    assert runtime.staging_handed_off_count == 3
    runtime.request_stop()
    await asyncio.wait_for(run_task, timeout=1.0)


@pytest.mark.asyncio
async def test_reset_closes_old_staging_and_old_callbacks_never_cross_generation():
    inbox = RecordingInboxRunner()
    first_factory = CallbackFactory(close_block=True)
    second_factory = CallbackFactory()
    runtime, _outbox, events = _runtime(
        [first_factory, second_factory],
        inbox,
    )
    run_task = asyncio.create_task(runtime.run())
    await asyncio.wait_for(events[1].wait(), timeout=0.5)
    first_factory.client.emit("message.text", _frame("first-active"))
    await _wait_items(inbox, 1)

    runtime.request_reset(1, "disconnected")
    await asyncio.wait_for(first_factory.close_started.wait(), timeout=0.5)
    first_factory.client.emit("message.text", _frame("first-late"))
    assert first_factory.callbacks.staging.state is StagingState.CLOSED
    first_factory.close_release.set()
    await asyncio.wait_for(events[2].wait(), timeout=0.5)
    second_factory.client.emit("message.text", _frame("second-active"))
    first_factory.client.emit("message.text", _frame("first-older"))
    await _wait_items(inbox, 2)

    assert [item[0] for item in inbox.items] == [
        "first-active",
        "second-active",
    ]
    runtime.request_stop()
    assert await asyncio.wait_for(run_task, timeout=1.0) is ConnectorState.STOPPED


@pytest.mark.asyncio
async def test_reset_waits_current_inbox_database_thread_before_close():
    inbox = InboxRunner(
        lambda: None,
        CONNECTOR_ID,
        BOT_ID,
        queue_capacity=10,
    )
    entered = threading.Event()
    release = threading.Event()
    processed = []

    def controlled(_item):
        processed.append(_item)
        entered.set()
        assert release.wait(timeout=2.0)
        return InboxWorkerSummary(
            outcome="completed",
            inbound_id=uuid4(),
            result_code="task_created",
            retryable=False,
        )

    inbox._process_item = controlled
    first_factory = CallbackFactory(messages=[_frame("blocked")])
    second_factory = CallbackFactory()
    runtime, _outbox, events = _runtime(
        [first_factory, second_factory],
        inbox,
    )
    run_task = asyncio.create_task(runtime.run())
    await asyncio.wait_for(events[1].wait(), timeout=0.5)
    assert await asyncio.wait_for(
        asyncio.to_thread(entered.wait, 1.0),
        timeout=0.5,
    )

    runtime.request_reset(1, "heartbeat_timeout")
    await _wait_state(runtime, ConnectorState.RESET_REQUIRED)
    assert first_factory.close_started.is_set() is False
    assert events[2].is_set() is False
    assert runtime.state is ConnectorState.RESET_REQUIRED

    release.set()
    await asyncio.wait_for(events[2].wait(), timeout=1.0)
    assert len(processed) == 1
    runtime.request_stop()
    assert await asyncio.wait_for(run_task, timeout=1.0) is ConnectorState.STOPPED


@pytest.mark.asyncio
async def test_reset_requests_outbox_stop_before_waiting_for_inbox_drain():
    inbox = InboxRunner(
        lambda: None,
        CONNECTOR_ID,
        BOT_ID,
        queue_capacity=10,
    )
    entered = threading.Event()
    release = threading.Event()
    processed = []

    def controlled(item):
        processed.append(item.platform_message_id)
        entered.set()
        assert release.wait(timeout=2.0)
        return _completed_summary()

    inbox._process_item = controlled
    first_factory = CallbackFactory(
        messages=[_frame("inbox-drain-one"), _frame("inbox-drain-two")]
    )
    second_factory = CallbackFactory()
    runtime, outbox_runners, events = _runtime(
        [first_factory, second_factory],
        inbox,
    )
    run_task = asyncio.create_task(runtime.run())
    try:
        await asyncio.wait_for(events[1].wait(), timeout=0.5)
        assert await asyncio.wait_for(
            asyncio.to_thread(entered.wait, 1.0),
            timeout=0.5,
        )

        runtime.request_reset(1, "heartbeat_timeout")
        old_runner = outbox_runners[0]
        await asyncio.wait_for(
            old_runner.request_stop_entered.wait(),
            timeout=0.5,
        )
        assert old_runner.request_stop_calls == 1
        assert old_runner.stop_calls == 0
        assert processed

        release.set()
        await asyncio.wait_for(events[2].wait(), timeout=1.0)
        assert old_runner.stop_calls == 1
        assert len(processed) == 2

        runtime.request_stop()
        assert await asyncio.wait_for(run_task, timeout=1.0) is ConnectorState.STOPPED
    finally:
        release.set()


@pytest.mark.asyncio
async def test_staging_handoff_exception_fails_runtime_and_retains_remainder():
    inbox = FailingStagedInboxRunner()
    factory = CallbackFactory(messages=[_frame("will-fail")])
    runtime, _outbox, events = _runtime([factory], inbox)

    result = await asyncio.wait_for(runtime.run(), timeout=1.0)
    assert result is ConnectorState.FAILED
    assert runtime.state is ConnectorState.FAILED
    offline_generation = runtime._current_generation
    assert offline_generation is not None
    assert len(offline_generation.staging_remainder) == 1
    assert runtime.staging_dropped_count == 0
    assert factory.handle is not None and factory.handle.closed is True


@pytest.mark.asyncio
async def test_real_inbox_queue_full_retains_staging_until_worker_frees_capacity():
    inbox = InboxRunner(
        lambda: None,
        CONNECTOR_ID,
        BOT_ID,
        queue_capacity=1,
    )
    release_events = [threading.Event() for _ in range(3)]
    entered_events = [threading.Event() for _ in range(3)]
    processed = []

    def controlled(item):
        index = len(processed)
        processed.append(item.platform_message_id)
        entered_events[index].set()
        assert release_events[index].wait(timeout=2.0)
        return _completed_summary()

    inbox._process_item = controlled
    factory = CallbackFactory(
        messages=[
            _frame("one"),
            _frame("two"),
            _frame("three"),
        ]
    )
    runtime, _outbox, events = _runtime([factory], inbox)
    run_task = asyncio.create_task(runtime.run())
    try:
        await asyncio.wait_for(events[1].wait(), timeout=0.5)
        expected_pending = {0: 2, 1: 1, 2: 0}
        for index, expected_handed_off in enumerate((1, 2, 3)):
            assert await asyncio.wait_for(
                asyncio.to_thread(entered_events[index].wait, 1.0),
                timeout=0.5,
            )
            assert factory.callbacks.staging.pending_count == expected_pending[index]
            assert runtime.staging_handed_off_count == expected_handed_off
            release_events[index].set()
            if index < 2:
                await asyncio.wait_for(
                    asyncio.to_thread(entered_events[index + 1].wait, 1.0),
                    timeout=0.5,
                )
        assert processed == ["one", "two", "three"]
        runtime.request_stop()
        assert await asyncio.wait_for(run_task, timeout=1.0) is ConnectorState.STOPPED
    finally:
        for event in release_events:
            event.set()


@pytest.mark.asyncio
async def test_draining_accepts_new_messages_and_switches_active_only_when_empty():
    inbox = InboxRunner(
        lambda: None,
        CONNECTOR_ID,
        BOT_ID,
        queue_capacity=1,
    )
    entered = [threading.Event() for _ in range(3)]
    release = [threading.Event() for _ in range(3)]
    processed = []

    def controlled(item):
        index = len(processed)
        processed.append(item.platform_message_id)
        entered[index].set()
        assert release[index].wait(timeout=2.0)
        return _completed_summary()

    inbox._process_item = controlled
    factory = CallbackFactory(messages=[_frame("one"), _frame("two")])
    runtime, _outbox, events = _runtime([factory], inbox)
    run_task = asyncio.create_task(runtime.run())
    try:
        await asyncio.wait_for(events[1].wait(), timeout=0.5)
        assert await asyncio.wait_for(
            asyncio.to_thread(entered[0].wait, 1.0),
            timeout=0.5,
        )
        assert factory.callbacks.staging.state is StagingState.DRAINING
        assert factory.callbacks.staging.pending_count == 1

        factory.client.emit("message.text", _frame("three"))
        assert factory.callbacks.staging.pending_count == 2
        assert factory.callbacks.staging.state is StagingState.DRAINING

        release[0].set()
        assert await asyncio.wait_for(
            asyncio.to_thread(entered[1].wait, 1.0),
            timeout=0.5,
        )
        assert factory.callbacks.staging.state is StagingState.DRAINING
        release[1].set()
        assert await asyncio.wait_for(
            asyncio.to_thread(entered[2].wait, 1.0),
            timeout=0.5,
        )
        assert factory.callbacks.staging.state is StagingState.ACTIVE
        release[2].set()
        assert processed == ["one", "two", "three"]

        runtime.request_stop()
        assert await asyncio.wait_for(run_task, timeout=1.0) is ConnectorState.STOPPED
    finally:
        for event in release:
            event.set()


@pytest.mark.asyncio
async def test_stop_waits_current_inbox_worker_and_counts_deadline_remainder():
    inbox = InboxRunner(
        lambda: None,
        CONNECTOR_ID,
        BOT_ID,
        queue_capacity=1,
    )
    entered = threading.Event()
    release = threading.Event()
    processed = []

    def controlled(item):
        processed.append(item.platform_message_id)
        entered.set()
        assert release.wait(timeout=2.0)
        return _completed_summary()

    inbox._process_item = controlled
    factory = CallbackFactory(messages=[_frame("one"), _frame("two")])
    runtime, _outbox, events = _runtime(
        [factory],
        inbox,
        staging_drain_timeout_seconds=0.02,
    )
    run_task = asyncio.create_task(runtime.run())
    try:
        await asyncio.wait_for(events[1].wait(), timeout=0.5)
        assert await asyncio.wait_for(
            asyncio.to_thread(entered.wait, 1.0),
            timeout=0.5,
        )
        assert factory.callbacks.staging.pending_count == 1

        generation = runtime._current_generation
        assert generation is not None
        runtime.request_stop()
        await _wait_state(runtime, ConnectorState.STOPPING)
        assert run_task.done() is False
        assert factory.close_started.is_set() is False

        await _wait_for_runtime_deadline(runtime)
        release.set()
        assert await asyncio.wait_for(run_task, timeout=1.0) is ConnectorState.STOPPED
        assert processed == ["one"]
        assert runtime.staging_dropped_count == 1
        assert len(generation.staging_remainder) == 1
        assert factory.close_calls == 1
        assert factory.handle is not None and factory.handle.closed is True
    finally:
        release.set()


@pytest.mark.asyncio
async def test_old_inbox_queue_is_not_consumed_by_new_generation():
    inbox = InboxRunner(
        lambda: None,
        CONNECTOR_ID,
        BOT_ID,
        queue_capacity=10,
    )
    entered = threading.Event()
    release = threading.Event()
    processed = []
    second_entered = threading.Event()

    def controlled(item):
        processed.append(item.platform_message_id)
        if len(processed) == 1:
            entered.set()
            assert release.wait(timeout=2.0)
        else:
            second_entered.set()
        return _completed_summary()

    inbox._process_item = controlled
    first_factory = CallbackFactory(
        messages=[
            _frame("old-one"),
            _frame("old-two"),
            _frame("old-three"),
        ]
    )
    second_factory = CallbackFactory()
    runtime, _outbox, events = _runtime(
        [first_factory, second_factory],
        inbox,
        staging_drain_timeout_seconds=0.02,
    )
    run_task = asyncio.create_task(runtime.run())
    try:
        await asyncio.wait_for(events[1].wait(), timeout=0.5)
        assert await asyncio.wait_for(
            asyncio.to_thread(entered.wait, 1.0),
            timeout=0.5,
        )
        assert runtime.staging_handed_off_count == 3

        runtime.request_reset(1, "heartbeat_timeout")
        await _wait_state(runtime, ConnectorState.RESET_REQUIRED)
        await _wait_for_runtime_deadline(runtime)
        release.set()
        await asyncio.wait_for(events[2].wait(), timeout=1.0)

        assert processed == ["old-one"]
        assert runtime.inbox_dropped_count == 2
        assert inbox.stale_generation_dropped_count == 2

        second_factory.client.emit("message.text", _frame("new-one"))
        assert await asyncio.wait_for(
            asyncio.to_thread(second_entered.wait, 1.0),
            timeout=0.5,
        )
        assert processed == ["old-one", "new-one"]
        assert inbox.stale_generation_dropped_count == 2

        runtime.request_stop()
        assert await asyncio.wait_for(run_task, timeout=1.0) is ConnectorState.STOPPED
    finally:
        release.set()


@pytest.mark.asyncio
async def test_reset_and_callback_race_never_loses_an_accepted_frame():
    inbox = RecordingInboxRunner()
    first_factory = CallbackFactory()
    second_factory = CallbackFactory()
    runtime, _outbox, events = _runtime(
        [first_factory, second_factory],
        inbox,
    )
    run_task = asyncio.create_task(runtime.run())
    await asyncio.wait_for(events[1].wait(), timeout=0.5)
    barrier = threading.Barrier(2)

    def delayed_callback():
        barrier.wait(timeout=2.0)
        first_factory.client.emit("message.text", _frame("race-reset"))

    callback_task = asyncio.create_task(asyncio.to_thread(delayed_callback))
    try:
        await asyncio.to_thread(barrier.wait, 2.0)
        runtime.request_reset(1, "disconnected")
        await asyncio.wait_for(callback_task, timeout=1.0)
        await asyncio.wait_for(events[2].wait(), timeout=1.0)
        await asyncio.wait_for(_wait_state(runtime, ConnectorState.RUNNING), timeout=1.0)

        delivered = [item[0] for item in inbox.items]
        rejected = first_factory.callbacks.staging.rejection_counts()[
            "staging_closed"
        ]
        assert delivered in ([], ["race-reset"])
        assert len(delivered) + rejected == 1

        runtime.request_stop()
        assert await asyncio.wait_for(run_task, timeout=1.0) is ConnectorState.STOPPED
    finally:
        first_factory.close_release.set()
        second_factory.close_release.set()


@pytest.mark.asyncio
async def test_stop_and_callback_race_never_leaks_a_frame_to_a_new_generation():
    inbox = RecordingInboxRunner()
    factory = CallbackFactory()
    runtime, _outbox, events = _runtime([factory], inbox)
    run_task = asyncio.create_task(runtime.run())
    await asyncio.wait_for(events[1].wait(), timeout=0.5)
    barrier = threading.Barrier(2)

    def delayed_callback():
        barrier.wait(timeout=2.0)
        factory.client.emit("message.text", _frame("race-stop"))

    callback_task = asyncio.create_task(asyncio.to_thread(delayed_callback))
    try:
        await asyncio.to_thread(barrier.wait, 2.0)
        runtime.request_stop()
        await asyncio.wait_for(callback_task, timeout=1.0)
        assert await asyncio.wait_for(run_task, timeout=1.0) is ConnectorState.STOPPED

        delivered = [item[0] for item in inbox.items]
        rejected = factory.callbacks.staging.rejection_counts()[
            "staging_closed"
        ]
        assert delivered in ([], ["race-stop"])
        assert len(delivered) + rejected == 1
        assert factory.callbacks.staging.state is StagingState.CLOSED
    finally:
        factory.close_release.set()
