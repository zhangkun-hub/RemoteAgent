from __future__ import annotations

import asyncio
from types import SimpleNamespace
from uuid import uuid4

import pytest

from backend.channels.connector import ConnectorRuntime, ConnectorState
from backend.channels.outbox_consumer import ConsumerResult
from backend.channels.outbox_runner import OutboxRunner
from backend.channels.wecom_client import WeComClientHandle


class FakeScanner:
    def __init__(self):
        self.calls = 0

    def scan_once(self):
        self.calls += 1
        return SimpleNamespace(
            scanned_count=0,
            created_count=0,
            duplicate_count=0,
        )


class FakeConsumer:
    def __init__(self, *, results):
        self.results = list(results)
        self.calls = 0
        self.entered = asyncio.Event()
        self.release = asyncio.Event()
        self.block = True
        self.drain_error: BaseException | None = None

    async def run_once(self):
        self.calls += 1
        self.entered.set()
        if self.block:
            await self.release.wait()
        result = self.results.pop(0) if self.results else None
        if isinstance(result, BaseException):
            raise result
        return result or ConsumerResult(outcome="idle")

    async def wait_for_database_idle(self):
        if self.drain_error is not None:
            raise self.drain_error


class ObservedOutboxRunner(OutboxRunner):
    def __init__(self, consumer, scanner):
        super().__init__(
            consumer,
            scanner,
            max_messages_per_cycle=4,
            idle_interval=0.01,
        )
        self.request_stop_entered = asyncio.Event()
        self.request_stop_calls = 0
        self.shutdown_calls = 0

    def request_stop(self):
        self.request_stop_calls += 1
        self.request_stop_entered.set()
        super().request_stop()

    async def shutdown(self):
        self.shutdown_calls += 1
        await super().shutdown()


class FakeClient:
    def __init__(self):
        self.is_connected = True


class FakeFactory:
    def __init__(self):
        self.create_calls = 0
        self.close_calls = 0
        self.handles = []

    async def create(self, connector_id):
        self.create_calls += 1
        handle = WeComClientHandle(
            connector_id=connector_id,
            client=FakeClient(),
        )
        self.handles.append(handle)
        return handle

    async def close(self, handle):
        self.close_calls += 1
        handle.closed = True
        handle.client.is_connected = False


def _runtime(consumer):
    factory = FakeFactory()
    scanner = FakeScanner()
    runner = ObservedOutboxRunner(consumer, scanner)
    created = asyncio.Event()

    def factory_builder(_callbacks):
        return factory

    def runner_builder(_generation, _handle, _sender):
        created.set()
        return runner

    async def backoff(_delay):
        return None

    runtime = ConnectorRuntime(
        uuid4(),
        factory_builder=factory_builder,
        outbox_runner_builder=runner_builder,
        shutdown_timeout_seconds=0.5,
        backoff_sleep=backoff,
    )
    return runtime, factory, scanner, runner, created


@pytest.mark.asyncio
async def test_runtime_requests_outbox_stop_during_current_send_without_next_claim():
    consumer = FakeConsumer(
        results=[
            ConsumerResult(outcome="sent"),
            ConsumerResult(outcome="sent"),
        ]
    )
    runtime, factory, scanner, runner, created = _runtime(consumer)
    run_task = asyncio.create_task(runtime.run())
    try:
        await asyncio.wait_for(created.wait(), timeout=0.5)
        await asyncio.wait_for(consumer.entered.wait(), timeout=0.5)
        assert runtime.state is ConnectorState.RUNNING
        assert consumer.calls == 1

        runtime.request_stop()
        await asyncio.wait_for(
            runner.request_stop_entered.wait(),
            timeout=0.5,
        )
        assert consumer.calls == 1
        assert runner.shutdown_calls == 1
        assert factory.close_calls == 0

        consumer.release.set()
        result = await asyncio.wait_for(run_task, timeout=1.0)
    finally:
        consumer.release.set()

    assert result is ConnectorState.STOPPED
    assert consumer.calls == 1
    assert scanner.calls == 1
    assert runner.request_stop_calls == 2
    assert runner.shutdown_calls == 1
    assert factory.close_calls == 1
    assert factory.handles[0].closed is True


@pytest.mark.asyncio
async def test_runtime_observes_outbox_task_failure_and_closes_client():
    error = RuntimeError("outbox cycle failed")
    consumer = FakeConsumer(results=[error])
    consumer.block = False
    runtime, factory, _scanner, runner, created = _runtime(consumer)
    run_task = asyncio.create_task(runtime.run())
    await asyncio.wait_for(created.wait(), timeout=0.5)

    with pytest.raises(RuntimeError, match="outbox cycle failed"):
        await asyncio.wait_for(run_task, timeout=1.0)

    assert runtime.state is ConnectorState.FAILED
    assert runner.request_stop_calls == 2
    assert runner.shutdown_calls == 1
    assert factory.close_calls == 1
    assert factory.handles[0].closed is True


@pytest.mark.asyncio
async def test_historical_database_error_does_not_block_runtime_shutdown():
    consumer = FakeConsumer(results=[ConsumerResult(outcome="sent")])
    consumer.drain_error = RuntimeError("historical database failure")
    runtime, factory, _scanner, runner, created = _runtime(consumer)
    run_task = asyncio.create_task(runtime.run())
    try:
        await asyncio.wait_for(created.wait(), timeout=0.5)
        await asyncio.wait_for(consumer.entered.wait(), timeout=0.5)
        runtime.request_stop()
        await asyncio.wait_for(
            runner.request_stop_entered.wait(),
            timeout=0.5,
        )
        consumer.release.set()
        result = await asyncio.wait_for(run_task, timeout=1.0)
    finally:
        consumer.release.set()

    assert result is ConnectorState.STOPPED
    assert runner.shutdown_calls == 1
    assert factory.close_calls == 1
    assert factory.handles[0].closed is True
