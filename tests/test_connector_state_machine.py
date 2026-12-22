from __future__ import annotations

import asyncio
import logging
from uuid import uuid4

import pytest

from backend.channels.connector import ConnectorRuntime, ConnectorState
from backend.channels.wecom_client import (
    WeComClientHandle,
    WeComClientSetupError,
)
from backend.channels.wecom_sender import WeComSdkSender


@pytest.fixture(autouse=True)
def _enable_connector_logger(monkeypatch):
    logger = logging.getLogger("backend.channels.connector")
    monkeypatch.setattr(logger, "disabled", False)
    monkeypatch.setattr(logger, "propagate", True)


class FakeClient:
    def __init__(self, *, connected: bool = True):
        self.is_connected = connected
        self.handlers = {}

    def on(self, event_name, callback):
        self.handlers.setdefault(event_name, []).append(callback)

    def emit(self, event_name, *args):
        for callback in self.handlers.get(event_name, []):
            callback(*args)


class FakeFactory:
    def __init__(
        self,
        *,
        create_block: bool = False,
        create_error: BaseException | None = None,
        cancel_mode: str = "raise",
        cleanup_timeout: bool = False,
        close_block: bool = False,
        close_error: BaseException | None = None,
        connected: bool = True,
    ):
        self.create_block = create_block
        self.create_error = create_error
        self.cancel_mode = cancel_mode
        self.cleanup_timeout = cleanup_timeout
        self.close_block = close_block
        self.close_error = close_error
        self.connected = connected
        self.create_started = asyncio.Event()
        self.create_release = asyncio.Event()
        self.cancel_seen = asyncio.Event()
        self.cancel_cleanup_done = asyncio.Event()
        self.close_started = asyncio.Event()
        self.close_release = asyncio.Event()
        self.create_calls = 0
        self.close_calls = 0
        self.handles: list[WeComClientHandle] = []
        self.connector_ids = []
        self.callbacks = None

    def _new_handle(self, connector_id):
        client = FakeClient(connected=self.connected)
        if self.callbacks is not None:
            self.callbacks.configure_client(client)
        handle = WeComClientHandle(connector_id=connector_id, client=client)
        self.handles.append(handle)
        return handle

    async def create(self, connector_id):
        self.connector_ids.append(connector_id)
        self.create_calls += 1
        self.create_started.set()
        try:
            if self.create_block:
                await self.create_release.wait()
            if self.create_error is not None:
                raise self.create_error
            return self._new_handle(connector_id)
        except asyncio.CancelledError:
            self.cancel_seen.set()
            if self.cleanup_timeout:
                self.cancel_cleanup_done.set()
                raise WeComClientSetupError(
                    "client_cleanup_timeout",
                    retryable=False,
                ) from None
            if self.cancel_mode == "return_handle":
                handle = self._new_handle(connector_id)
                self.cancel_cleanup_done.set()
                return handle
            self.cancel_cleanup_done.set()
            raise

    async def close(self, handle):
        self.close_calls += 1
        self.close_started.set()
        if self.close_block:
            await self.close_release.wait()
        if self.close_error is not None:
            raise self.close_error
        handle.closed = True
        handle.client.is_connected = False


class FakeRunner:
    def __init__(
        self,
        *,
        run_error: BaseException | None = None,
        run_after_stop_block: bool = False,
        run_error_after_stop: BaseException | None = None,
        stop_block: bool = False,
        stop_error: BaseException | None = None,
    ):
        self.run_error = run_error
        self.run_after_stop_block = run_after_stop_block
        self.run_error_after_stop = run_error_after_stop
        self.stop_block = stop_block
        self.stop_error = stop_error
        self.started = asyncio.Event()
        self.stop_event = asyncio.Event()
        self.run_release = asyncio.Event()
        self.request_stop_entered = asyncio.Event()
        self.stop_entered = asyncio.Event()
        self.stop_release = asyncio.Event()
        self.request_stop_calls = 0
        self.stop_calls = 0
        self.run_finished = False

    async def run_forever(self):
        self.started.set()
        try:
            if self.run_error is not None:
                raise self.run_error
            await self.stop_event.wait()
            if self.run_after_stop_block:
                await self.run_release.wait()
            if self.run_error_after_stop is not None:
                raise self.run_error_after_stop
        finally:
            self.run_finished = True

    def request_stop(self):
        self.request_stop_calls += 1
        self.stop_event.set()
        self.request_stop_entered.set()

    async def shutdown(self):
        self.stop_calls += 1
        self.stop_entered.set()
        if self.stop_block:
            await self.stop_release.wait()
        if self.stop_error is not None:
            raise self.stop_error


def _runtime(
    factories,
    runner_configs=None,
    *,
    delays=None,
    backoff_hook=None,
    shutdown_timeout_seconds=0.2,
):
    runner_configs = list(runner_configs or [])
    runner_records = []
    created_events = {
        index: asyncio.Event()
        for index in range(1, len(factories) + 1)
    }

    def factory_builder(callbacks):
        factory = factories[callbacks.generation - 1]
        factory.callbacks = callbacks
        return factory

    def runner_builder(generation, handle, sender):
        index = generation - 1
        config = runner_configs[index] if index < len(runner_configs) else {}
        runner = FakeRunner(**config)
        runner_records.append((generation, handle, sender, runner))
        event = created_events.setdefault(generation, asyncio.Event())
        event.set()
        return runner

    async def backoff(delay):
        if delays is not None:
            delays.append(delay)
        if backoff_hook is not None:
            result = backoff_hook(delay)
            if asyncio.iscoroutine(result):
                await result

    runtime = ConnectorRuntime(
        uuid4(),
        factory_builder=factory_builder,
        outbox_runner_builder=runner_builder,
        reset_backoff_initial=1.0,
        reset_backoff_max=4.0,
        shutdown_timeout_seconds=shutdown_timeout_seconds,
        backoff_sleep=backoff,
    )
    return runtime, runner_records, created_events


@pytest.mark.asyncio
async def test_normal_start_reaches_running_then_stops_cleanly(caplog):
    caplog.set_level(
        "INFO",
        logger="backend.channels.connector",
    )
    factory = FakeFactory(create_block=True)
    runtime, records, events = _runtime([factory])
    run_task = asyncio.create_task(runtime.run())

    await asyncio.wait_for(factory.create_started.wait(), timeout=0.5)
    assert runtime.state is ConnectorState.CONNECTING
    assert factory.create_calls == 1
    factory.create_release.set()
    await asyncio.wait_for(events[1].wait(), timeout=0.5)
    runner = records[0][3]
    await asyncio.wait_for(runner.started.wait(), timeout=0.5)

    assert runtime.state is ConnectorState.RUNNING
    assert runtime.generation == 1
    assert isinstance(records[0][2], WeComSdkSender)
    assert records[0][1] is factory.handles[0]
    assert records[0][2]._client is factory.handles[0].client

    runtime.request_stop()
    result = await asyncio.wait_for(run_task, timeout=1.0)
    assert result is ConnectorState.STOPPED
    assert runtime.state is ConnectorState.STOPPED
    assert runner.stop_calls == 1
    assert runner.run_finished is True
    assert factory.handles[0].closed is True
    assert factory.close_calls == 1
    assert f"connector_id={runtime._connector_id}" in caplog.text
    for state in ("CONNECTING", "RUNNING", "STOPPING", "STOPPED"):
        assert f"state={state}" in caplog.text


@pytest.mark.asyncio
async def test_authentication_failure_never_enters_running():
    factory = FakeFactory(
        create_error=WeComClientSetupError(
            "authentication_failed",
            retryable=False,
        )
    )
    runtime, records, _events = _runtime([factory])

    result = await asyncio.wait_for(runtime.run(), timeout=1.0)
    assert result is ConnectorState.FAILED
    assert ConnectorState.RUNNING not in runtime.state_history
    assert records == []
    assert factory.handles == []


@pytest.mark.asyncio
async def test_retryable_factory_failures_use_capped_backoff_then_rebuild(
    caplog,
):
    caplog.set_level(
        "INFO",
        logger="backend.channels.connector",
    )
    factories = [
        FakeFactory(
            create_error=WeComClientSetupError(
                "connection_failed",
                retryable=True,
            )
        ),
        FakeFactory(
            create_error=WeComClientSetupError(
                "authentication_timeout",
                retryable=True,
            )
        ),
        FakeFactory(create_block=True),
    ]
    delays = []
    runtime, records, events = _runtime(factories, delays=delays)
    run_task = asyncio.create_task(runtime.run())

    await asyncio.wait_for(factories[2].create_started.wait(), timeout=1.0)
    assert delays == [1.0, 2.0]
    assert runtime.generation == 3
    assert runtime.state is ConnectorState.CONNECTING
    factories[2].create_release.set()
    await asyncio.wait_for(events[3].wait(), timeout=0.5)
    await asyncio.wait_for(records[0][3].started.wait(), timeout=0.5)
    assert runtime.state is ConnectorState.RUNNING

    runtime.request_stop()
    assert await asyncio.wait_for(run_task, timeout=1.0) is ConnectorState.STOPPED
    assert "connector_reconnect_scheduled" in caplog.text
    assert "attempt=1 delay_seconds=1.0" in caplog.text
    assert "attempt=2 delay_seconds=2.0" in caplog.text


@pytest.mark.asyncio
async def test_connecting_stop_cancels_factory_and_waits_for_cleanup():
    factory = FakeFactory(create_block=True)
    runtime, records, _events = _runtime([factory])
    run_task = asyncio.create_task(runtime.run())
    await asyncio.wait_for(factory.create_started.wait(), timeout=0.5)

    runtime.request_stop()
    result = await asyncio.wait_for(run_task, timeout=1.0)

    assert result is ConnectorState.STOPPED
    assert factory.cancel_seen.is_set()
    assert factory.cancel_cleanup_done.is_set()
    assert factory.close_calls == 0
    assert factory.handles == []
    assert records == []
    assert ConnectorState.STOPPING in runtime.state_history


@pytest.mark.asyncio
async def test_connect_completion_and_stop_race_closes_created_handle():
    factory = FakeFactory(create_block=True)
    runtime, records, _events = _runtime([factory])
    run_task = asyncio.create_task(runtime.run())
    await asyncio.wait_for(factory.create_started.wait(), timeout=0.5)

    runtime.request_stop()
    factory.create_release.set()
    result = await asyncio.wait_for(run_task, timeout=1.0)

    assert result is ConnectorState.STOPPED
    assert records == []
    assert runtime.state_history[-1] is ConnectorState.STOPPED
    if factory.handles:
        assert factory.handles[0].closed is True
        assert factory.close_calls == 1


@pytest.mark.asyncio
async def test_factory_cancel_cleanup_timeout_enters_failed():
    factory = FakeFactory(create_block=True, cleanup_timeout=True)
    runtime, records, _events = _runtime([factory])
    run_task = asyncio.create_task(runtime.run())
    await asyncio.wait_for(factory.create_started.wait(), timeout=0.5)

    runtime.request_stop()
    result = await asyncio.wait_for(run_task, timeout=1.0)
    assert result is ConnectorState.FAILED
    assert factory.cancel_seen.is_set()
    assert factory.close_calls == 0
    assert records == []


@pytest.mark.asyncio
async def test_running_faults_latch_first_code_and_old_generation_is_ignored(
    caplog,
):
    caplog.set_level(
        "INFO",
        logger="backend.channels.connector",
    )
    factories = [FakeFactory(create_block=True), FakeFactory(create_block=True)]
    runtime, records, events = _runtime(factories)
    run_task = asyncio.create_task(runtime.run())
    factories[0].create_release.set()
    await asyncio.wait_for(events[1].wait(), timeout=0.5)
    first_runner = records[0][3]
    await asyncio.wait_for(first_runner.started.wait(), timeout=0.5)

    runtime.request_reset(1, "disconnected")
    runtime.request_reset(1, "heartbeat_timeout")
    await asyncio.wait_for(factories[0].close_started.wait(), timeout=0.5)

    factories[1].create_release.set()
    await asyncio.wait_for(events[2].wait(), timeout=0.5)
    second_runner = records[1][3]
    await asyncio.wait_for(second_runner.started.wait(), timeout=0.5)
    assert runtime.state is ConnectorState.RUNNING
    assert runtime.generation == 2
    assert runtime.reset_faults == ((1, "disconnected"),)

    runtime.request_reset(1, "sdk_error")
    await asyncio.sleep(0)
    assert runtime.state is ConnectorState.RUNNING
    assert runtime.reset_faults == ((1, "disconnected"),)

    runtime.request_stop()
    assert await asyncio.wait_for(run_task, timeout=1.0) is ConnectorState.STOPPED
    assert "connector_fault" in caplog.text
    assert "code=disconnected" in caplog.text
    assert "code=heartbeat_timeout" not in caplog.text
    assert "connector_reconnect_scheduled" in caplog.text


@pytest.mark.asyncio
async def test_stop_wins_when_reset_requested_concurrently():
    factory = FakeFactory()
    runtime, records, events = _runtime([factory])
    run_task = asyncio.create_task(runtime.run())
    await asyncio.wait_for(events[1].wait(), timeout=0.5)
    runner = records[0][3]
    await asyncio.wait_for(runner.started.wait(), timeout=0.5)

    runtime.request_reset(1, "disconnected")
    runtime.request_stop()
    result = await asyncio.wait_for(run_task, timeout=1.0)

    assert result is ConnectorState.STOPPED
    assert ConnectorState.RESET_REQUIRED not in runtime.state_history
    assert runtime.reset_faults == ()


@pytest.mark.asyncio
async def test_reset_waits_old_client_close_before_creating_next_factory():
    first_factory = FakeFactory(close_block=True)
    second_factory = FakeFactory(create_block=True)
    runtime, records, events = _runtime([first_factory, second_factory])
    run_task = asyncio.create_task(runtime.run())
    await asyncio.wait_for(events[1].wait(), timeout=0.5)
    first_runner = records[0][3]
    await asyncio.wait_for(first_runner.started.wait(), timeout=0.5)
    first_handle = first_factory.handles[0]

    runtime.request_reset(1, "connection_lost")
    await asyncio.wait_for(first_factory.close_started.wait(), timeout=0.5)
    assert runtime.state is ConnectorState.RESET_REQUIRED
    assert first_handle.closed is False
    assert events[2].is_set() is False

    first_factory.close_release.set()
    await asyncio.wait_for(second_factory.create_started.wait(), timeout=0.5)
    assert runtime.generation == 2
    assert first_handle.closed is True
    assert len(records) == 1

    second_factory.create_release.set()
    await asyncio.wait_for(events[2].wait(), timeout=0.5)
    await asyncio.wait_for(records[1][3].started.wait(), timeout=0.5)
    runtime.request_stop()
    assert await asyncio.wait_for(run_task, timeout=1.0) is ConnectorState.STOPPED


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "close_error",
    [
        WeComClientSetupError("client_cleanup_timeout", retryable=False),
        RuntimeError("ordinary close failure"),
    ],
)
async def test_client_close_failure_or_cleanup_timeout_fails_without_rebuild(
    close_error,
):
    first_factory = FakeFactory(close_error=close_error)
    second_factory = FakeFactory()
    runtime, records, events = _runtime([first_factory, second_factory])
    run_task = asyncio.create_task(runtime.run())
    await asyncio.wait_for(events[1].wait(), timeout=0.5)
    runner = records[0][3]
    await asyncio.wait_for(runner.started.wait(), timeout=0.5)

    runtime.request_reset(1, "connection_failed")
    result = await asyncio.wait_for(run_task, timeout=1.0)
    assert result is ConnectorState.FAILED
    assert runtime.state is ConnectorState.FAILED
    assert second_factory.create_calls == 0
    assert len(records) == 1
    assert runtime.generation == 1


@pytest.mark.asyncio
async def test_terminal_runtime_cannot_restart():
    factory = FakeFactory()
    runtime, records, events = _runtime([factory])
    run_task = asyncio.create_task(runtime.run())
    await asyncio.wait_for(events[1].wait(), timeout=0.5)
    await asyncio.wait_for(records[0][3].started.wait(), timeout=0.5)
    runtime.request_stop()
    assert await asyncio.wait_for(run_task, timeout=1.0) is ConnectorState.STOPPED

    with pytest.raises(RuntimeError, match="only run once"):
        await runtime.run()
    assert factory.create_calls == 1


@pytest.mark.asyncio
async def test_runner_exception_is_observed_and_cleans_generation():
    error = RuntimeError("runner failed unexpectedly")
    factory = FakeFactory()
    runtime, records, events = _runtime(
        [factory],
        runner_configs=[{"run_error": error}],
    )

    with pytest.raises(RuntimeError, match="runner failed unexpectedly"):
        await asyncio.wait_for(runtime.run(), timeout=1.0)
    assert runtime.state is ConnectorState.FAILED
    assert records[0][3].stop_calls == 1
    assert factory.handles[0].closed is True
    assert factory.close_calls == 1


@pytest.mark.asyncio
async def test_factory_unexpected_exception_is_observed():
    error = RuntimeError("factory exploded")
    factory = FakeFactory(create_error=error)
    runtime, records, _events = _runtime([factory])

    with pytest.raises(RuntimeError, match="factory exploded"):
        await asyncio.wait_for(runtime.run(), timeout=1.0)
    assert runtime.state is ConnectorState.FAILED
    assert records == []


@pytest.mark.asyncio
async def test_invalid_reset_fault_code_is_rejected():
    runtime, _records, _events = _runtime([FakeFactory()])
    with pytest.raises(ValueError, match="fault code"):
        runtime.request_reset(1, "raw SDK exception text")


@pytest.mark.asyncio
async def test_client_stays_open_until_outer_outbox_task_exits():
    factory = FakeFactory()
    runtime, records, events = _runtime(
        [factory],
        runner_configs=[{"run_after_stop_block": True}],
    )
    run_task = asyncio.create_task(runtime.run())
    await asyncio.wait_for(events[1].wait(), timeout=0.5)
    runner = records[0][3]
    await asyncio.wait_for(runner.started.wait(), timeout=0.5)

    runtime.request_stop()
    await asyncio.wait_for(runner.stop_entered.wait(), timeout=0.5)
    assert runner.request_stop_calls == 1
    assert runner.stop_calls == 1
    assert runtime.state is ConnectorState.STOPPING
    assert factory.close_calls == 0
    assert run_task.done() is False

    runner.run_release.set()
    assert await asyncio.wait_for(run_task, timeout=1.0) is ConnectorState.STOPPED
    assert factory.close_calls == 1
    assert factory.handles[0].closed is True


@pytest.mark.asyncio
async def test_outbox_shutdown_timeout_fails_without_closing_client_or_rebuild():
    first_factory = FakeFactory()
    second_factory = FakeFactory()
    runtime, records, events = _runtime(
        [first_factory, second_factory],
        runner_configs=[{"stop_block": True}],
        shutdown_timeout_seconds=0.05,
    )
    run_task = asyncio.create_task(runtime.run())
    await asyncio.wait_for(events[1].wait(), timeout=0.5)
    runner = records[0][3]
    await asyncio.wait_for(runner.started.wait(), timeout=0.5)

    runtime.request_stop()
    await asyncio.wait_for(runner.stop_entered.wait(), timeout=0.5)
    try:
        result = await asyncio.wait_for(run_task, timeout=1.0)
        assert result is ConnectorState.FAILED
        assert runtime.state is ConnectorState.FAILED
        generation = runtime._current_generation
        assert generation is not None
        assert generation.cleanup_failure_stage == "outbox_shutdown_timeout"
        assert runner.request_stop_calls == 1
        assert first_factory.close_calls == 0
        assert second_factory.create_calls == 0
    finally:
        runner.stop_release.set()


@pytest.mark.asyncio
async def test_cleanup_deadline_is_shared_with_client_close():
    factory = FakeFactory(close_block=True)
    runtime, records, events = _runtime(
        [factory],
        runner_configs=[{"stop_block": True}],
        shutdown_timeout_seconds=0.3,
    )
    run_task = asyncio.create_task(runtime.run())
    await asyncio.wait_for(events[1].wait(), timeout=0.5)
    runner = records[0][3]
    await asyncio.wait_for(runner.started.wait(), timeout=0.5)

    runtime.request_stop()
    await asyncio.wait_for(runner.stop_entered.wait(), timeout=0.5)
    started = asyncio.get_running_loop().time()
    generation = runtime._current_generation
    assert generation is not None
    deadline = generation.cleanup_deadline
    assert deadline is not None
    release_at = max(
        asyncio.get_running_loop().time(),
        deadline - 0.1,
    )
    await asyncio.sleep(max(0.0, release_at - asyncio.get_running_loop().time()))
    runner.stop_release.set()

    result = await asyncio.wait_for(run_task, timeout=1.0)
    elapsed = asyncio.get_running_loop().time() - started
    assert result is ConnectorState.FAILED
    assert runtime._current_generation is generation
    assert generation.cleanup_failure_stage == "client_close_timeout"
    assert elapsed < 0.4
    assert factory.close_calls == 1
    assert factory.handles[0].closed is False
    factory.close_release.set()
    await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_reset_waits_for_outbox_shutdown_before_creating_next_factory():
    first_factory = FakeFactory()
    second_factory = FakeFactory()
    runtime, records, events = _runtime(
        [first_factory, second_factory],
        runner_configs=[{"stop_block": True}],
    )
    run_task = asyncio.create_task(runtime.run())
    await asyncio.wait_for(events[1].wait(), timeout=0.5)
    runner = records[0][3]
    await asyncio.wait_for(runner.started.wait(), timeout=0.5)

    runtime.request_reset(1, "connection_lost")
    await asyncio.wait_for(runner.stop_entered.wait(), timeout=0.5)
    assert runtime.state is ConnectorState.RESET_REQUIRED
    assert runner.request_stop_calls == 1
    assert second_factory.create_calls == 0
    assert first_factory.close_calls == 0

    runner.stop_release.set()
    await asyncio.wait_for(events[2].wait(), timeout=1.0)
    assert first_factory.close_calls == 1
    assert second_factory.create_calls == 1
    runtime.request_stop()
    assert await asyncio.wait_for(run_task, timeout=1.0) is ConnectorState.STOPPED


@pytest.mark.asyncio
async def test_stop_wins_while_reset_outbox_shutdown_is_blocked():
    factory = FakeFactory()
    runtime, records, events = _runtime(
        [factory],
        runner_configs=[{"stop_block": True}],
    )
    run_task = asyncio.create_task(runtime.run())
    await asyncio.wait_for(events[1].wait(), timeout=0.5)
    runner = records[0][3]
    await asyncio.wait_for(runner.started.wait(), timeout=0.5)

    runtime.request_reset(1, "connection_lost")
    await asyncio.wait_for(runner.stop_entered.wait(), timeout=0.5)
    runtime.request_stop()
    runner.stop_release.set()

    assert await asyncio.wait_for(run_task, timeout=1.0) is ConnectorState.STOPPED
    assert runtime.state is ConnectorState.STOPPED
    assert runtime.generation is None
    assert factory.close_calls == 1


@pytest.mark.asyncio
async def test_cancelling_running_runtime_cleans_outbox_and_client():
    factory = FakeFactory()
    runtime, records, events = _runtime([factory])
    run_task = asyncio.create_task(runtime.run())
    await asyncio.wait_for(events[1].wait(), timeout=0.5)
    runner = records[0][3]
    await asyncio.wait_for(runner.started.wait(), timeout=0.5)

    run_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(run_task, timeout=1.0)

    assert runtime.state is ConnectorState.STOPPED
    assert runtime.generation is None
    assert runner.request_stop_calls == 1
    assert runner.stop_calls == 1
    assert runner.run_finished is True
    assert factory.close_calls == 1
    assert factory.handles[0].closed is True


@pytest.mark.asyncio
async def test_cancelling_connecting_runtime_cancels_and_collects_factory():
    factory = FakeFactory(create_block=True)
    runtime, records, _events = _runtime([factory])
    run_task = asyncio.create_task(runtime.run())
    await asyncio.wait_for(factory.create_started.wait(), timeout=0.5)
    assert runtime.state is ConnectorState.CONNECTING

    run_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(run_task, timeout=1.0)

    assert factory.cancel_seen.is_set()
    assert factory.cancel_cleanup_done.is_set()
    assert factory.handles == []
    assert records == []
    assert runtime.state is ConnectorState.STOPPED
    assert runtime.generation is None


@pytest.mark.asyncio
async def test_outbox_task_failure_during_reset_fails_without_next_generation():
    first_factory = FakeFactory()
    second_factory = FakeFactory()
    error = RuntimeError("outbox stopped with failure")
    runtime, records, events = _runtime(
        [first_factory, second_factory],
        runner_configs=[
            {
                "run_after_stop_block": True,
                "run_error_after_stop": error,
            }
        ],
    )
    run_task = asyncio.create_task(runtime.run())
    await asyncio.wait_for(events[1].wait(), timeout=0.5)
    runner = records[0][3]
    await asyncio.wait_for(runner.started.wait(), timeout=0.5)

    runtime.request_reset(1, "connection_lost")
    await asyncio.wait_for(runner.stop_entered.wait(), timeout=0.5)
    runner.run_release.set()
    result = await asyncio.wait_for(run_task, timeout=1.0)

    assert result is ConnectorState.FAILED
    assert runtime.state is ConnectorState.FAILED
    generation = runtime._current_generation
    assert generation is not None
    assert generation.outbox_error is error
    assert first_factory.close_calls == 1
    assert first_factory.handles[0].closed is True
    assert second_factory.create_calls == 0


@pytest.mark.asyncio
async def test_cancelling_runtime_during_reset_drain_finishes_cleanup():
    first_factory = FakeFactory()
    second_factory = FakeFactory()
    runtime, records, events = _runtime(
        [first_factory, second_factory],
        runner_configs=[{"stop_block": True}],
    )
    run_task = asyncio.create_task(runtime.run())
    await asyncio.wait_for(events[1].wait(), timeout=0.5)
    runner = records[0][3]
    await asyncio.wait_for(runner.started.wait(), timeout=0.5)

    runtime.request_reset(1, "connection_lost")
    await asyncio.wait_for(runner.stop_entered.wait(), timeout=0.5)
    run_task.cancel()
    await asyncio.sleep(0)
    runner.stop_release.set()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(run_task, timeout=1.0)

    assert runtime.state is ConnectorState.STOPPED
    assert runtime.generation is None
    assert first_factory.close_calls == 1
    assert first_factory.handles[0].closed is True
    assert second_factory.create_calls == 0
