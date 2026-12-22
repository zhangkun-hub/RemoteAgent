from __future__ import annotations

import asyncio
from datetime import UTC, datetime
import sqlite3
from types import SimpleNamespace
from uuid import uuid4
import threading

import pytest
from sqlalchemy import select
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import sessionmaker

from backend.channels.outbox_consumer import ChannelOutboxConsumer, ConsumerResult
from backend.channels.outbox_runner import OutboxRunner
from backend.channels.task_event_scanner import ChannelTaskEventScanner
from backend.channels.transport import SendReceipt
from backend.services.errors import DomainError
from backend.storage.models import (
    ChannelConnector,
    ChannelIdentity,
    ChannelInboundMessage,
    ChannelOutboxMessage,
    User,
)


NOW = datetime(2026, 12, 21, 12, 0, tzinfo=UTC)


class FakeScanner:
    def __init__(self, *, scanned=0, created=0):
        self.scanned = scanned
        self.created = created
        self.calls = 0
        self.thread_ids = []
        self.active = 0
        self.max_active = 0
        self.entered = threading.Event()
        self.release = threading.Event()
        self.block = False
        self.lock = threading.Lock()

    def scan_once(self):
        with self.lock:
            self.calls += 1
            self.active += 1
            self.max_active = max(self.max_active, self.active)
            self.thread_ids.append(threading.get_ident())
        try:
            if self.block:
                self.entered.set()
                assert self.release.wait(timeout=2.0)
            return SimpleNamespace(
                scanned_count=self.scanned,
                created_count=self.created,
                duplicate_count=0,
            )
        finally:
            with self.lock:
                self.active -= 1


class FakeConsumer:
    def __init__(self, *, results=None):
        self.results = list(results or [])
        self.calls = 0
        self.active = 0
        self.max_active = 0
        self.entered = asyncio.Event()
        self.release = asyncio.Event()
        self.block = False
        self.drain_calls = 0
        self.drain_entered = asyncio.Event()
        self.drain_release = asyncio.Event()
        self.block_drain = False
        self.drain_error: BaseException | None = None

    async def run_once(self):
        self.calls += 1
        self.active += 1
        self.max_active = max(self.max_active, self.active)
        try:
            if self.block:
                self.entered.set()
                await self.release.wait()
            action = self.results.pop(0) if self.results else None
            if isinstance(action, BaseException):
                raise action
            return action or ConsumerResult(outcome="idle")
        finally:
            self.active -= 1

    async def wait_for_database_idle(self):
        self.drain_calls += 1
        if self.block_drain:
            self.drain_entered.set()
            await self.drain_release.wait()
        if self.drain_error is not None:
            raise self.drain_error


def _busy_error():
    original = sqlite3.OperationalError("database is locked")
    original.sqlite_errorcode = sqlite3.SQLITE_BUSY
    try:
        raise DomainError(409, "Database busy") from OperationalError(
            "UPDATE outbox",
            {},
            original,
        )
    except DomainError as error:
        return error
@pytest.mark.asyncio
async def test_runner_scans_then_sends_with_bounded_cycle():
    scanner = FakeScanner(scanned=2, created=2)
    consumer = FakeConsumer(
        results=[
            ConsumerResult(outcome="sent", outbox_id=uuid4()),
            ConsumerResult(outcome="idle"),
        ]
    )
    runner = OutboxRunner(
        consumer,
        scanner,
        max_messages_per_cycle=1,
        idle_interval=0.25,
        scanner_interval=2,
    )

    summary = await runner.run_once()

    assert summary.outcome == "processed"
    assert summary.scanned_count == 2
    assert summary.created_count == 2
    assert summary.consumed_count == 1
    assert summary.sent_count == 1
    assert summary.delay_seconds == 0.0
    assert scanner.calls == 1
    assert consumer.calls == 1


@pytest.mark.asyncio
async def test_runner_idle_backoff_and_max_batch():
    scanner = FakeScanner()
    idle_consumer = FakeConsumer()
    idle_runner = OutboxRunner(
        idle_consumer,
        scanner,
        idle_interval=0.75,
        scanner_interval=0.1,
    )
    idle = await idle_runner.run_once()
    assert idle.outcome == "idle"
    assert idle.delay_seconds == 0.75

    always_sent = FakeConsumer(
        results=[ConsumerResult(outcome="sent") for _ in range(3)]
    )
    bounded = OutboxRunner(
        always_sent,
        FakeScanner(),
        max_messages_per_cycle=2,
    )
    summary = await bounded.run_once()
    assert summary.consumed_count == 2
    assert summary.sent_count == 2
    assert always_sent.calls == 2
    assert summary.delay_seconds == 0.0


@pytest.mark.asyncio
async def test_runner_busy_backoff_doubles_caps_and_resets():
    consumer = FakeConsumer(
        results=[
            _busy_error(),
            _busy_error(),
            _busy_error(),
            _busy_error(),
            ConsumerResult(outcome="sent"),
            ConsumerResult(outcome="idle"),
            _busy_error(),
        ]
    )
    runner = OutboxRunner(
        consumer,
        FakeScanner(),
        busy_base=1.0,
        busy_max=3.0,
    )

    delays = []
    for _ in range(4):
        result = await runner.run_once()
        assert result.outcome == "busy"
        assert result.retryable is True
        delays.append(result.delay_seconds)
    assert delays == [1.0, 2.0, 3.0, 3.0]

    assert (await runner.run_once()).outcome == "processed"
    reset = await runner.run_once()
    assert reset.delay_seconds == 1.0


@pytest.mark.asyncio
async def test_runner_scanner_and_network_thread_boundaries(engine, db, user, project, remote_session):
    connector = ChannelConnector(
        channel_type="wecom",
        enabled=True,
        bot_id=f"runner-bot-{uuid4()}",
        secret_target=f"RemoteAgent/Channels/WeCom/{uuid4()}",
    )
    db.add(connector)
    db.flush()
    identity = ChannelIdentity(
        connector_id=connector.id,
        platform_user_id=f"runner-user-{uuid4().hex[:8]}",
        user_id=user.id,
    )
    db.add(identity)
    db.flush()
    inbound = ChannelInboundMessage(
        connector_id=connector.id,
        identity_id=identity.id,
        platform_message_id=f"runner-message-{uuid4()}",
        command_status="rejected",
        result_code="invalid_command",
    )
    db.add(inbound)
    db.flush()
    outbox = ChannelOutboxMessage(
        connector_id=connector.id,
        identity_id=identity.id,
        message_kind="inbound_command_rejected",
        dedupe_key=f"inbound-response:{inbound.id}",
        source_inbound_message_id=inbound.id,
        payload_summary="无法处理该命令。",
    )
    db.add(outbox)
    db.commit()

    send_threads = []

    class Sender:
        is_connected = True
        requires_reset = False

        async def send_markdown(self, _userid, _safe_text):
            send_threads.append(threading.get_ident())
            return SendReceipt(success=True, platform_request_id="runner-req")

    tracking_events = []

    class TrackedContext:
        def __init__(self, session):
            self.session = session

        def __enter__(self):
            tracking_events.append(("enter", threading.get_ident()))
            return self.session.__enter__()

        def __exit__(self, exc_type, exc, traceback):
            tracking_events.append(("exit", threading.get_ident()))
            return self.session.__exit__(exc_type, exc, traceback)

    base_factory = sessionmaker(bind=engine, expire_on_commit=False)

    def tracked_factory():
        return TrackedContext(base_factory())

    scanner = ChannelTaskEventScanner(tracked_factory, connector.id)
    consumer = ChannelOutboxConsumer(
        tracked_factory,
        Sender(),
        connector_id=connector.id,
        claim_owner="runner-thread-check",
        clock=lambda: NOW,
    )
    runner = OutboxRunner(consumer, scanner)

    loop_thread = threading.get_ident()
    summary = await runner.run_once()
    assert summary.sent_count == 1
    assert send_threads == [loop_thread]
    assert tracking_events
    worker_threads = {thread_id for _kind, thread_id in tracking_events}
    assert loop_thread not in worker_threads
    for index in range(0, len(tracking_events), 2):
        assert tracking_events[index][0] == "enter"
        assert tracking_events[index + 1][0] == "exit"
        assert tracking_events[index][1] == tracking_events[index + 1][1]


@pytest.mark.asyncio
async def test_pause_waits_current_send_and_blocks_new_cycle_then_resume():
    scanner = FakeScanner()
    consumer = FakeConsumer(
        results=[
            ConsumerResult(outcome="sent"),
            ConsumerResult(outcome="sent"),
            ConsumerResult(outcome="idle"),
        ]
    )
    consumer.block = True
    runner = OutboxRunner(
        consumer,
        scanner,
        max_messages_per_cycle=4,
        idle_interval=0.05,
    )

    cycle = asyncio.create_task(runner.run_once())
    await asyncio.wait_for(consumer.entered.wait(), timeout=0.5)
    pause_task = asyncio.create_task(runner.pause())
    await asyncio.sleep(0)
    assert pause_task.done() is False
    assert consumer.calls == 1

    consumer.release.set()
    await asyncio.wait_for(cycle, timeout=0.5)
    await asyncio.wait_for(pause_task, timeout=0.5)
    assert consumer.calls == 1
    assert (await runner.run_once()).outcome == "paused"
    assert consumer.calls == 1

    consumer.block = False
    await runner.resume()
    resumed = await runner.run_once()
    assert resumed.outcome == "processed"
    assert consumer.calls == 3
    await runner.stop()


@pytest.mark.asyncio
async def test_pause_waits_scanner_thread_and_never_claims():
    scanner = FakeScanner(scanned=2, created=2)
    scanner.block = True
    consumer = FakeConsumer()
    runner = OutboxRunner(
        consumer,
        scanner,
        max_messages_per_cycle=4,
    )

    cycle = asyncio.create_task(runner.run_once())
    assert await asyncio.wait_for(
        asyncio.to_thread(scanner.entered.wait, 1.0),
        timeout=0.5,
    )
    pause_task = asyncio.create_task(runner.pause())
    await asyncio.sleep(0)
    assert pause_task.done() is False
    scanner.release.set()

    summary, _ = await asyncio.wait_for(
        asyncio.gather(cycle, pause_task),
        timeout=1.0,
    )
    assert summary.outcome == "paused"
    assert summary.scanned_count == 2
    assert summary.created_count == 2
    assert summary.consumed_count == 0
    assert scanner.active == 0
    assert scanner.calls == 1
    assert consumer.calls == 0


@pytest.mark.asyncio
async def test_stop_prevents_current_batch_from_another_claim():
    scanner = FakeScanner()
    consumer = FakeConsumer(
        results=[
            ConsumerResult(outcome="sent"),
            ConsumerResult(outcome="sent"),
            ConsumerResult(outcome="idle"),
        ]
    )
    consumer.block = True
    runner = OutboxRunner(
        consumer,
        scanner,
        max_messages_per_cycle=4,
        idle_interval=0.05,
    )
    cycle = asyncio.create_task(runner.run_once())
    await asyncio.wait_for(consumer.entered.wait(), timeout=0.5)
    stop_task = asyncio.create_task(runner.stop())
    await asyncio.sleep(0)
    assert stop_task.done() is False
    consumer.release.set()

    summary, _ = await asyncio.wait_for(
        asyncio.gather(cycle, stop_task),
        timeout=1.0,
    )
    assert summary.outcome == "processed"
    assert summary.sent_count == 1
    assert summary.consumed_count == 1
    assert consumer.calls == 1

    await runner.resume()
    assert (await runner.run_once()).outcome == "paused"
    assert consumer.calls == 1


@pytest.mark.asyncio
async def test_stop_timeout_keeps_cycle_running_and_later_drain_finishes():
    scanner = FakeScanner()
    consumer = FakeConsumer(
        results=[
            ConsumerResult(outcome="sent"),
            ConsumerResult(outcome="sent"),
        ]
    )
    consumer.block = True
    runner = OutboxRunner(
        consumer,
        scanner,
        max_messages_per_cycle=4,
    )
    cycle = asyncio.create_task(runner.run_once())
    await asyncio.wait_for(consumer.entered.wait(), timeout=0.5)

    with pytest.raises(TimeoutError):
        await asyncio.wait_for(runner.stop(), timeout=0.01)
    assert runner._stop_requested is True
    assert runner._cycle_task is not None
    assert runner._cycle_task.done() is False
    assert cycle.done() is False
    assert consumer.active == 1
    assert consumer.calls == 1

    consumer.release.set()
    await asyncio.wait_for(runner.stop(), timeout=1.0)
    await asyncio.wait_for(runner.shutdown(), timeout=1.0)
    await asyncio.wait_for(runner.stop(), timeout=1.0)
    summary = await asyncio.wait_for(cycle, timeout=1.0)
    assert summary.sent_count == 1
    assert consumer.calls == 1


@pytest.mark.asyncio
async def test_resume_waits_until_pause_finishes_before_restoring_schedule():
    scanner = FakeScanner()
    consumer = FakeConsumer(
        results=[
            ConsumerResult(outcome="sent"),
            ConsumerResult(outcome="sent"),
            ConsumerResult(outcome="idle"),
        ]
    )
    consumer.block = True
    runner = OutboxRunner(
        consumer,
        scanner,
        max_messages_per_cycle=4,
    )
    cycle = asyncio.create_task(runner.run_once())
    await asyncio.wait_for(consumer.entered.wait(), timeout=0.5)

    pause_task = asyncio.create_task(runner.pause())
    await asyncio.sleep(0)
    assert runner._scheduling_enabled is False
    resume_task = asyncio.create_task(runner.resume())
    await asyncio.sleep(0)
    assert pause_task.done() is False
    assert resume_task.done() is False

    consumer.release.set()
    summary, _ = await asyncio.wait_for(
        asyncio.gather(cycle, pause_task),
        timeout=1.0,
    )
    assert summary.sent_count == 1
    assert consumer.calls == 1
    await asyncio.wait_for(resume_task, timeout=0.5)

    resumed = await runner.run_once()
    assert resumed.outcome == "processed"
    assert consumer.calls == 3
    await runner.stop()


@pytest.mark.asyncio
async def test_run_forever_resume_and_stop_priority():
    scanner = FakeScanner()
    consumer = FakeConsumer(
        results=[
            ConsumerResult(outcome="sent"),
            ConsumerResult(outcome="idle"),
        ]
    )
    consumer.block = True
    runner = OutboxRunner(
        consumer,
        scanner,
        max_messages_per_cycle=4,
        idle_interval=0.05,
    )
    await runner.pause()
    running = asyncio.create_task(runner.run_forever())
    await asyncio.sleep(0)
    assert consumer.calls == 0

    await runner.resume()
    await asyncio.wait_for(consumer.entered.wait(), timeout=0.5)
    consumer.release.set()
    await asyncio.wait_for(runner.stop(), timeout=1.0)
    await runner.resume()
    await asyncio.wait_for(running, timeout=0.5)
    assert consumer.calls == 1

    await runner.stop()
    assert (await runner.run_once()).outcome == "paused"


@pytest.mark.asyncio
async def test_stop_waits_for_inflight_database_thread():
    scanner = FakeScanner()
    consumer = FakeConsumer()
    entered = threading.Event()
    release = threading.Event()

    async def blocking_run_once():
        consumer.calls += 1
        await asyncio.to_thread(blocking_database)
        return ConsumerResult(outcome="idle")

    def blocking_database():
        entered.set()
        assert release.wait(timeout=2.0)

    consumer.run_once = blocking_run_once
    runner = OutboxRunner(consumer, scanner, idle_interval=0.05)
    running = asyncio.create_task(runner.run_forever())
    assert await asyncio.wait_for(
        asyncio.to_thread(entered.wait, 1.0),
        timeout=0.5,
    )
    stop_task = asyncio.create_task(runner.stop())
    await asyncio.sleep(0)
    assert stop_task.done() is False
    release.set()
    await asyncio.wait_for(stop_task, timeout=1.0)
    await asyncio.wait_for(running, timeout=0.5)


@pytest.mark.asyncio
async def test_same_runner_never_calls_consumer_concurrently():
    scanner = FakeScanner()
    consumer = FakeConsumer(results=[ConsumerResult(outcome="sent")])
    consumer.block = True
    runner = OutboxRunner(consumer, scanner)

    first = asyncio.create_task(runner.run_once())
    await asyncio.wait_for(consumer.entered.wait(), timeout=0.5)
    second = asyncio.create_task(runner.run_once())
    await asyncio.sleep(0)
    assert consumer.calls == 1
    assert consumer.max_active == 1
    consumer.release.set()
    first_result, second_result = await asyncio.wait_for(
        asyncio.gather(first, second),
        timeout=0.5,
    )
    assert first_result.sent_count == second_result.sent_count == 1


@pytest.mark.asyncio
async def test_cancelled_waiter_does_not_cancel_scanner_thread_or_overlap():
    scanner = FakeScanner()
    scanner.block = True
    consumer = FakeConsumer()
    runner = OutboxRunner(consumer, scanner)

    first = asyncio.create_task(runner.run_once())
    assert await asyncio.wait_for(
        asyncio.to_thread(scanner.entered.wait, 1.0),
        timeout=0.5,
    )
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(first, timeout=0.5)
    assert runner._cycle_task is not None
    assert scanner.active == 1

    second = asyncio.create_task(runner.run_once())
    await asyncio.sleep(0)
    assert scanner.calls == 1
    scanner.release.set()
    summary = await asyncio.wait_for(second, timeout=1.0)
    assert summary.outcome == "idle"
    assert scanner.calls == 1
    assert scanner.max_active == 1


@pytest.mark.asyncio
async def test_permanent_failed_message_does_not_block_next_message():
    scanner = FakeScanner()
    consumer = FakeConsumer(
        results=[
            ConsumerResult(outcome="failed", error_code="unsupported_message_format"),
            ConsumerResult(outcome="sent"),
            ConsumerResult(outcome="idle"),
        ]
    )
    runner = OutboxRunner(consumer, scanner, max_messages_per_cycle=5)
    summary = await runner.run_once()
    assert summary.failed_count == 1
    assert summary.sent_count == 1
    assert summary.consumed_count == 2
    assert consumer.calls == 3


@pytest.mark.asyncio
async def test_delivery_unknown_is_counted_and_does_not_block_next_message():
    scanner = FakeScanner()
    consumer = FakeConsumer(
        results=[
            ConsumerResult(
                outcome="delivery_unknown",
                error_code="delivery_unknown",
            ),
            ConsumerResult(outcome="sent"),
            ConsumerResult(outcome="idle"),
        ]
    )
    runner = OutboxRunner(consumer, scanner, max_messages_per_cycle=5)
    summary = await runner.run_once()
    assert summary.outcome == "processed"
    assert summary.delivery_unknown_count == 1
    assert summary.sent_count == 1
    assert summary.failed_count == 0
    assert summary.consumed_count == 2
    assert consumer.calls == 3


@pytest.mark.asyncio
async def test_cancelled_run_forever_propagates_cancelled_error():
    runner = OutboxRunner(FakeConsumer(), FakeScanner(), idle_interval=1.0)
    await runner.pause()
    running = asyncio.create_task(runner.run_forever())
    await asyncio.sleep(0)
    running.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(running, timeout=0.5)


@pytest.mark.asyncio
async def test_request_stop_is_synchronous_idempotent_and_wakes_paused_runner():
    scanner = FakeScanner()
    consumer = FakeConsumer()
    runner = OutboxRunner(consumer, scanner, idle_interval=30.0)
    await runner.pause()
    running = asyncio.create_task(runner.run_forever())
    await asyncio.sleep(0)

    runner.request_stop()
    assert runner._stop_requested is True
    assert runner._scheduling_enabled is False
    runner.request_stop()
    runner.request_stop()

    await asyncio.wait_for(running, timeout=0.2)
    assert running.cancelled() is False
    assert scanner.calls == 0
    assert consumer.calls == 0


@pytest.mark.asyncio
async def test_request_stop_blocks_new_cycle_scanner_and_claim():
    scanner = FakeScanner(scanned=2, created=2)
    consumer = FakeConsumer(results=[ConsumerResult(outcome="sent")])
    runner = OutboxRunner(consumer, scanner, max_messages_per_cycle=4)

    runner.request_stop()
    paused = await runner.run_once()
    assert paused.outcome == "paused"
    assert scanner.calls == 0
    assert consumer.calls == 0

    blocked_scanner = FakeScanner(scanned=1, created=1)
    blocked_scanner.block = True
    blocked_consumer = FakeConsumer(results=[ConsumerResult(outcome="sent")])
    blocked = OutboxRunner(
        blocked_consumer,
        blocked_scanner,
        max_messages_per_cycle=4,
    )
    cycle = asyncio.create_task(blocked.run_once())
    assert await asyncio.wait_for(
        asyncio.to_thread(blocked_scanner.entered.wait, 1.0),
        timeout=0.5,
    )

    blocked.request_stop()
    blocked_scanner.release.set()
    summary = await asyncio.wait_for(cycle, timeout=1.0)
    assert summary.outcome == "paused"
    assert summary.scanned_count == 1
    assert summary.created_count == 1
    assert summary.consumed_count == 0
    assert blocked_consumer.calls == 0


@pytest.mark.asyncio
async def test_repeated_and_concurrent_shutdown_naturally_drains_current_send():
    scanner = FakeScanner()
    consumer = FakeConsumer(results=[ConsumerResult(outcome="sent")])
    consumer.block = True
    runner = OutboxRunner(
        consumer,
        scanner,
        max_messages_per_cycle=4,
    )
    running = asyncio.create_task(runner.run_forever())
    try:
        await asyncio.wait_for(consumer.entered.wait(), timeout=0.5)
        runner.request_stop()
        first = asyncio.create_task(runner.shutdown())
        second = asyncio.create_task(runner.stop())
        await asyncio.sleep(0)
        assert first.done() is False
        assert second.done() is False
        consumer.release.set()

        await asyncio.wait_for(
            asyncio.gather(first, second, running),
            timeout=1.0,
        )
        await asyncio.wait_for(runner.shutdown(), timeout=0.2)
        await asyncio.wait_for(runner.stop(), timeout=0.2)
        assert consumer.calls == 1
        assert consumer.max_active == 1
        assert running.cancelled() is False
    finally:
        consumer.release.set()
        if not running.done():
            runner.request_stop()
            await asyncio.wait_for(running, timeout=1.0)


@pytest.mark.asyncio
async def test_shutdown_does_not_repeat_historical_cycle_or_database_errors():
    error = RuntimeError("historical outbox database failure")
    scanner = FakeScanner()
    consumer = FakeConsumer(results=[error])
    runner = OutboxRunner(consumer, scanner, idle_interval=0.05)
    running = asyncio.create_task(runner.run_forever())

    with pytest.raises(RuntimeError, match="historical outbox database failure"):
        await asyncio.wait_for(running, timeout=0.5)
    assert running.cancelled() is False

    consumer.drain_error = RuntimeError("same historical database failure")
    await asyncio.wait_for(runner.shutdown(), timeout=0.5)
    await asyncio.wait_for(runner.shutdown(), timeout=0.5)
    await asyncio.wait_for(runner.stop(), timeout=0.5)
    assert consumer.calls == 1
    assert runner._cycle_task is None


@pytest.mark.parametrize(
    "kwargs",
    [
        {"max_messages_per_cycle": 0},
        {"max_messages_per_cycle": 101},
        {"idle_interval": 0},
        {"scanner_interval": -1},
        {"busy_base": 0},
        {"busy_max": 0.5, "busy_base": 1.0},
        {"idle_interval": float("nan")},
    ],
)
def test_runner_parameters_are_bounded(kwargs):
    with pytest.raises(ValueError):
        OutboxRunner(FakeConsumer(), FakeScanner(), **kwargs)
