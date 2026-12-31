from __future__ import annotations

import asyncio
from datetime import UTC, datetime
import json
import os
import threading
import time
from uuid import uuid4

import pytest

import backend.channels.connector_control as connector_control_module
from backend.channels.connector_control import (
    ConnectorControlClient,
    ConnectorControlRejected,
    ConnectorControlServer,
    ConnectorControlState,
    ConnectorControlUnavailable,
    ConnectorExpectedIdentity,
    ConnectorFailureCode,
    ConnectorMessageType,
    ConnectorProtocolCode,
    ConnectorReportedState,
    NamedPipeControlTransport,
)
from backend.channels.connector_worker import (
    ConnectorWorker,
    ConnectorWorkerConfig,
    ConnectorWorkerExitCode,
)
from backend.channels.connector import ConnectorState
from backend.process.ipc import NamedPipeRequestError


def _identity(*, process_id: int = 4100):
    return ConnectorExpectedIdentity(
        connector_id=uuid4(),
        worker_generation=uuid4(),
        process_id=process_id,
        process_started_at=datetime(2026, 12, 21, 12, 0, tzinfo=UTC),
    )


def _message(
    expected,
    message_type,
    payload=None,
    *,
    connector_id=None,
    generation=None,
    process_id=None,
    started_at=None,
):
    return {
        "connector_id": str(connector_id or expected.connector_id),
        "worker_generation": str(generation or expected.worker_generation),
        "process_id": (
            expected.process_id if process_id is None else process_id
        ),
        "process_started_at": (
            expected.process_started_at.isoformat()
            if started_at is None
            else started_at
        ),
        "message_type": (
            message_type.value
            if isinstance(message_type, ConnectorMessageType)
            else message_type
        ),
        "payload": {} if payload is None else payload,
    }


class InMemoryTransport:
    def __init__(self, state, *, client_pid):
        self.state = state
        self.client_pid = client_pid
        self.entered = threading.Event()
        self.requests = []

    def request(self, message):
        self.requests.append(json.loads(json.dumps(message)))
        self.entered.set()
        return self.state.handle_message(message, self.client_pid)


class _FinalEntryGate:
    def __init__(self, condition, report_thread_id):
        self._condition = condition
        self._report_thread_id = report_thread_id
        self.report_entered = threading.Event()
        self.release = threading.Event()

    def __enter__(self):
        if threading.get_ident() == self._report_thread_id:
            self.report_entered.set()
            if not self.release.wait(timeout=2.0):
                raise TimeoutError("report was not released")
        return self._condition.__enter__()

    def __exit__(self, exc_type, exc, traceback):
        return self._condition.__exit__(exc_type, exc, traceback)

    def wait(self, timeout=None):
        return self._condition.wait(timeout)

    def notify_all(self):
        return self._condition.notify_all()


class _CountingCondition:
    def __init__(self, condition, waiter_count):
        self._condition = condition
        self._waiter_count = waiter_count
        self._lock = threading.Lock()
        self._entered = 0
        self.all_entered = threading.Event()

    def __enter__(self):
        return self._condition.__enter__()

    def __exit__(self, exc_type, exc, traceback):
        return self._condition.__exit__(exc_type, exc, traceback)

    def wait(self, timeout=None):
        with self._lock:
            self._entered += 1
            if self._entered >= self._waiter_count:
                self.all_entered.set()
        return self._condition.wait(timeout)

    def notify_all(self):
        return self._condition.notify_all()


def _state(expected):
    return ConnectorControlState(
        expected,
        identity_matcher=lambda pid, started: (
            pid == expected.process_id
            and started == expected.process_started_at
        ),
    )


def _client(expected, state):
    transport = InMemoryTransport(
        state,
        client_pid=expected.process_id,
    )
    return (
        ConnectorControlClient(
            "unused",
            expected,
            transport=transport,
        ),
        transport,
    )


def test_registration_binds_generation_pid_and_process_start_time():
    expected = _identity()
    state = _state(expected)
    client, transport = _client(expected, state)

    client.register()
    client.register()

    assert state.registered is True
    assert state.snapshot() == {
        "registered": True,
        "reported_state": None,
        "failure_code": None,
        "stop_requested": False,
    }
    assert len(transport.requests) == 2
    assert all(
        set(message)
        == {
            "connector_id",
            "worker_generation",
            "process_id",
            "process_started_at",
            "message_type",
            "payload",
        }
        for message in transport.requests
    )


def test_wrong_connector_generation_and_identity_are_rejected():
    expected = _identity()
    state = _state(expected)

    wrong_connector = state.handle_message(
        _message(
            expected,
            ConnectorMessageType.REGISTER,
            connector_id=uuid4(),
        ),
        expected.process_id,
    )
    wrong_generation = state.handle_message(
        _message(
            expected,
            ConnectorMessageType.REGISTER,
            generation=uuid4(),
        ),
        expected.process_id,
    )
    wrong_payload_pid = state.handle_message(
        _message(
            expected,
            ConnectorMessageType.REGISTER,
            process_id=expected.process_id + 1,
        ),
        expected.process_id,
    )
    wrong_pipe_pid = state.handle_message(
        _message(expected, ConnectorMessageType.REGISTER),
        expected.process_id + 1,
    )
    wrong_started_at = state.handle_message(
        _message(
            expected,
            ConnectorMessageType.REGISTER,
            started_at="2026-12-21T12:00:01+00:00",
        ),
        expected.process_id,
    )

    assert wrong_connector["code"] == "invalid_connector"
    assert wrong_generation["code"] == "stale_generation"
    assert wrong_payload_pid["code"] == "invalid_identity"
    assert wrong_pipe_pid["code"] == "invalid_identity"
    assert wrong_started_at["code"] == "invalid_identity"
    assert state.registered is False

    rejecting_state = ConnectorControlState(
        expected,
        identity_matcher=lambda _pid, _started: False,
    )
    rejected = rejecting_state.handle_message(
        _message(expected, ConnectorMessageType.REGISTER),
        expected.process_id,
    )
    assert rejected["code"] == "invalid_identity"


def test_old_generation_cannot_report_state_or_wait_for_stop():
    expected = _identity()
    state = _state(expected)
    client, _transport = _client(expected, state)
    client.register()
    client.report_state(ConnectorReportedState.RUNNING.value)

    old_generation = uuid4()
    rejected_state = state.handle_message(
        _message(
            expected,
            ConnectorMessageType.REPORT_STATE,
            {"state": "STOPPED"},
            generation=old_generation,
        ),
        expected.process_id,
    )
    rejected_wait = state.handle_message(
        _message(
            expected,
            ConnectorMessageType.WAIT_FOR_STOP,
            {"timeout_seconds": 0.1},
            generation=old_generation,
        ),
        expected.process_id,
    )

    assert rejected_state["code"] == "stale_generation"
    assert rejected_wait["code"] == "stale_generation"
    assert state.reported_state == "RUNNING"


def test_stop_event_wakes_registered_long_poll():
    expected = _identity()
    state = _state(expected)
    client, transport = _client(expected, state)
    client.register()
    transport.entered.clear()
    result = []

    waiter = threading.Thread(
        target=lambda: result.append(
            client.wait_for_stop(timeout=5.0)
        )
    )
    waiter.start()
    assert transport.entered.wait(timeout=1.0)
    assert waiter.is_alive()

    state.request_stop()
    waiter.join(timeout=1.0)

    assert waiter.is_alive() is False
    assert result == ["stop"]
    assert state.stop_requested is True


def test_protocol_is_strict_and_never_echoes_untrusted_values():
    expected = _identity()
    state = _state(expected)
    client, transport = _client(expected, state)
    client.register()
    marker = "SENSITIVE_SECRET_VALUE"

    extra_envelope = _message(expected, ConnectorMessageType.REGISTER)
    extra_envelope["secret"] = marker
    envelope_result = state.handle_message(
        extra_envelope,
        expected.process_id,
    )
    payload_result = state.handle_message(
        _message(
            expected,
            ConnectorMessageType.REPORT_STATE,
            {"state": "RUNNING", "secret": marker},
        ),
        expected.process_id,
    )
    invalid_error = state.handle_message(
        _message(
            expected,
            ConnectorMessageType.REPORT_FAILURE,
            {"error_code": marker},
        ),
        expected.process_id,
    )
    invalid_message = state.handle_message(
        _message(expected, marker),
        expected.process_id,
    )

    serialized = json.dumps(
        [envelope_result, payload_result, invalid_error, invalid_message]
    )
    assert envelope_result["code"] == "invalid_request"
    assert payload_result["code"] == "invalid_request"
    assert invalid_error["code"] == "invalid_error_code"
    assert invalid_message["code"] == "invalid_message_type"
    assert marker not in serialized
    assert state.reported_state is None
    assert marker not in json.dumps(transport.requests)


def test_unregistered_and_internal_failures_use_fixed_codes():
    expected = _identity()
    state = _state(expected)
    not_registered = state.handle_message(
        _message(
            expected,
            ConnectorMessageType.REPORT_STATE,
            {"state": "RUNNING"},
        ),
        expected.process_id,
    )
    assert not_registered["code"] == "not_registered"

    def fail_identity(_pid, _started):
        raise RuntimeError("raw-secret-detail")

    failing = ConnectorControlState(
        expected,
        identity_matcher=fail_identity,
    )
    result = failing.handle_message(
        _message(expected, ConnectorMessageType.REGISTER),
        expected.process_id,
    )
    assert result == {
        "ok": False,
        "code": ConnectorProtocolCode.INVALID_IDENTITY.value,
        "result": None,
    }


def test_each_server_owns_a_separate_pipe_and_closed_wait_is_unavailable():
    class FakePipe:
        def __init__(self, name):
            self.name = name
            self.ready = threading.Event()
            self._stop = threading.Event()
            self.stopped = False

        def serve_forever(self, _handler):
            self.ready.set()
            self._stop.wait(timeout=2.0)

        def stop(self):
            self.stopped = True
            self._stop.set()

    pipes = []

    def factory(name):
        pipe = FakePipe(name)
        pipes.append(pipe)
        return pipe

    first = ConnectorControlServer(
        "connector-pipe-one",
        _identity(),
        identity_matcher=lambda _pid, _started: True,
        pipe_factory=factory,
    )
    second = ConnectorControlServer(
        "connector-pipe-two",
        _identity(),
        identity_matcher=lambda _pid, _started: True,
        pipe_factory=factory,
    )
    first.start()
    second.start()
    assert first.wait_ready(1.0)
    assert second.wait_ready(1.0)
    assert [pipe.name for pipe in pipes] == [
        "connector-pipe-one",
        "connector-pipe-two",
    ]

    registered = first.state.handle_message(
        _message(
            first.state.expected,
            ConnectorMessageType.REGISTER,
        ),
        first.state.expected.process_id,
    )
    assert registered["ok"] is True
    first.close()
    closed_wait = first.state.handle_message(
        _message(
            first.state.expected,
            ConnectorMessageType.WAIT_FOR_STOP,
            {"timeout_seconds": 0.1},
        ),
        first.state.expected.process_id,
    )
    assert closed_wait["code"] == "ipc_unavailable"
    second.close()
    assert all(pipe.stopped for pipe in pipes)


def test_control_close_timeout_retains_references_and_retry_confirms():
    class HungPipe:
        def __init__(self, _name):
            self.ready = threading.Event()
            self.release = threading.Event()
            self.stop_calls = 0

        def serve_forever(self, _handler):
            self.ready.set()
            self.release.wait(timeout=2.0)

        def stop(self):
            self.stop_calls += 1

    pipe = HungPipe("hung")
    created = []

    def factory(name):
        created.append(name)
        return pipe

    server = ConnectorControlServer(
        "hung-control-pipe",
        _identity(),
        identity_matcher=lambda _pid, _started: True,
        pipe_factory=factory,
    )
    server.start()
    assert server.wait_ready(timeout=1.0)
    assert created == ["hung-control-pipe"]
    original_thread = server._thread
    started = time.monotonic()

    assert server.close(timeout_seconds=0.02) is False
    elapsed = time.monotonic() - started

    assert elapsed >= 0.015
    assert server._thread is original_thread
    assert original_thread.is_alive() is True
    assert pipe.stop_calls == 1
    with pytest.raises(RuntimeError, match="connector_control_server_closed"):
        server.start()
    assert created == ["hung-control-pipe"]

    pipe.release.set()
    original_thread.join(timeout=1.0)
    assert server.close(timeout_seconds=0.5) is True
    assert server.close(timeout_seconds=0.5) is True
    assert pipe.stop_calls == 2
    with pytest.raises(RuntimeError, match="connector_control_server_closed"):
        server.start()
    assert created == ["hung-control-pipe"]


def test_control_cannot_start_after_close_before_start():
    created = []
    server = ConnectorControlServer.pending(
        "closed-before-start",
        uuid4(),
        uuid4(),
        pipe_factory=lambda name: created.append(name),
    )
    assert server.close(timeout_seconds=0.1) is True
    assert server.close(timeout_seconds=0.1) is True

    with pytest.raises(RuntimeError, match="connector_control_server_closed"):
        server.start()
    assert created == []
    assert server._thread is None
    assert server._pipe is None


def test_control_start_close_concurrent_start_wins_is_linearized():
    pipe_created = threading.Event()
    allow_pipe = threading.Event()
    close_entered = threading.Event()
    created = []

    class FakePipe:
        def __init__(self, _name):
            self.ready = threading.Event()
            self.release = threading.Event()

        def serve_forever(self, _handler):
            self.ready.set()
            self.release.wait(timeout=2.0)

        def stop(self):
            self.release.set()

    def factory(name):
        pipe = FakePipe(name)
        created.append(name)
        pipe_created.set()
        assert allow_pipe.wait(timeout=2.0)
        return pipe

    server = ConnectorControlServer.pending(
        "concurrent-start-close",
        uuid4(),
        uuid4(),
        pipe_factory=factory,
    )
    start_errors = []
    close_result = []

    def start():
        try:
            server.start()
        except BaseException as error:
            start_errors.append(error)

    start_thread = threading.Thread(target=start)
    start_thread.start()
    assert pipe_created.wait(timeout=2.0)

    def close():
        close_entered.set()
        close_result.append(server.close(timeout_seconds=1.0))

    close_thread = threading.Thread(
        target=close,
    )
    close_thread.start()
    assert close_entered.wait(timeout=2.0)
    allow_pipe.set()
    start_thread.join(timeout=2.0)
    close_thread.join(timeout=2.0)

    assert start_errors == []
    assert close_result == [True]
    assert server._thread is not None
    assert server._thread.is_alive() is False
    assert created == ["concurrent-start-close"]
    with pytest.raises(RuntimeError, match="connector_control_server_closed"):
        server.start()
    assert created == ["concurrent-start-close"]


@pytest.mark.parametrize(
    ("failure_stage", "message"),
    [
        ("init", "thread init failed"),
        ("start", "thread start failed"),
    ],
)
def test_control_start_failure_retains_pipe_until_close_confirms(
    monkeypatch,
    failure_stage,
    message,
):
    class StartFailureThread:
        def __init__(self, **_kwargs):
            if failure_stage == "init":
                raise RuntimeError(message)

        def start(self):
            raise RuntimeError(message)

    class UnconfirmedPipe:
        def __init__(self, _name):
            self.ready = threading.Event()
            self.stop_calls = 0
            self.stop_and_join_calls = []

        def serve_forever(self, _handler):
            self.ready.set()

        def stop(self):
            self.stop_calls += 1

        def stop_and_join(self, *, timeout_seconds, listener_thread=None):
            self.stop_and_join_calls.append(
                (timeout_seconds, listener_thread)
            )
            return len(self.stop_and_join_calls) >= 2

    pipe = UnconfirmedPipe("unconfirmed")
    created = []
    server = ConnectorControlServer.pending(
        "start-failure-retains-pipe",
        uuid4(),
        uuid4(),
        pipe_factory=lambda name: created.append(name) or pipe,
    )
    monkeypatch.setattr(threading, "Thread", StartFailureThread)
    with pytest.raises(RuntimeError, match=message):
        server.start()

    assert created == ["start-failure-retains-pipe"]
    assert server._pipe is pipe
    assert server._thread is None
    assert pipe.stop_calls == 1
    assert pipe.stop_and_join_calls == []

    assert server.close(timeout_seconds=0.1) is False
    assert server._pipe is pipe
    assert len(pipe.stop_and_join_calls) == 1
    assert server.close(timeout_seconds=0.1) is True
    assert server.close(timeout_seconds=0.1) is True
    assert len(pipe.stop_and_join_calls) == 2
    with pytest.raises(RuntimeError, match="connector_control_server_closed"):
        server.start()
    assert created == ["start-failure-retains-pipe"]


def test_control_close_wins_while_state_close_is_blocked():
    entered = threading.Event()
    release = threading.Event()
    created = []
    server = ConnectorControlServer.pending(
        "close-wins",
        uuid4(),
        uuid4(),
        pipe_factory=lambda name: created.append(name),
    )
    original_close = server.state.close

    def blocking_close():
        entered.set()
        assert release.wait(timeout=2.0)
        return original_close()

    server.state.close = blocking_close
    close_result = []
    close_thread = threading.Thread(
        target=lambda: close_result.append(
            server.close(timeout_seconds=1.0)
        )
    )
    close_thread.start()
    assert entered.wait(timeout=2.0)

    with pytest.raises(RuntimeError, match="connector_control_server_closed"):
        server.start()
    release.set()
    close_thread.join(timeout=2.0)

    assert close_result == [True]
    assert created == []
    assert server._thread is None
    with pytest.raises(RuntimeError, match="connector_control_server_closed"):
        server.start()
    assert created == []


@pytest.mark.parametrize(
    "failure_code",
    [
        ConnectorFailureCode.CREDENTIAL_UNAVAILABLE,
        ConnectorFailureCode.WORKER_INSTANCE_CONFLICT,
        ConnectorFailureCode.WORKER_LEASE_ACQUISITION_FAILED,
        ConnectorFailureCode.WORKER_LEASE_RELEASE_FAILED,
    ],
)
def test_failure_codes_are_a_fixed_whitelist(failure_code):
    expected = _identity()
    state = _state(expected)
    client, _transport = _client(expected, state)
    client.register()

    client.report_failure(failure_code.value)
    assert state.failure_code == failure_code.value
    assert state.reported_state == "FAILED"


def _pending_state(expected, *, timeout=5.0, matcher=None):
    if matcher is None:
        matcher = lambda pid, started: (
            pid == expected.process_id
            and started == expected.process_started_at
        )
    return ConnectorControlState.pending(
        expected.connector_id,
        expected.worker_generation,
        registration_timeout_seconds=timeout,
        identity_matcher=matcher,
    )


def _wait_for_registration_waiter(state, timeout=1.0, count=1):
    revision = state.revision
    deadline = time.monotonic() + timeout
    while state.registration_waiters < count:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise AssertionError("register did not enter the pending gate")
        new_revision, _snapshot = state.wait_for_change(
            revision,
            timeout=remaining,
        )
        if new_revision == revision:
            raise AssertionError("register waiter notification was lost")
        revision = new_revision


def test_pending_server_starts_before_identity_is_bound():
    class FakePipe:
        def __init__(self, name):
            self.name = name
            self.ready = threading.Event()
            self._stop = threading.Event()
            self.stopped = False

        def serve_forever(self, _handler):
            self.ready.set()
            self._stop.wait(timeout=2.0)

        def stop(self):
            self.stopped = True
            self._stop.set()

    expected = _identity()
    pipes = []

    def factory(name):
        pipe = FakePipe(name)
        pipes.append(pipe)
        return pipe

    server = ConnectorControlServer.pending(
        "connector-pending-pipe",
        expected.connector_id,
        expected.worker_generation,
        registration_timeout_seconds=5.0,
        identity_matcher=lambda _pid, _started: True,
        pipe_factory=factory,
    )
    assert server.state.expected is None
    assert server.state.identity_bound is False
    assert server.state.registered is False
    server.start()
    assert server.wait_ready(timeout=1.0)
    assert pipes[0].name == "connector-pending-pipe"

    server.bind_identity(expected)
    assert server.state.expected == expected
    assert server.state.identity_bound is True
    server.close()
    assert pipes[0].stopped is True


def test_register_blocks_until_bind_then_succeeds_without_early_registration():
    expected = _identity()
    state = _pending_state(expected)
    revision = state.revision
    results = []

    waiter = threading.Thread(
        target=lambda: results.append(
            state.handle_message(
                _message(expected, ConnectorMessageType.REGISTER),
                expected.process_id,
            )
        )
    )
    waiter.start()
    _, _snapshot = state.wait_for_change(revision, timeout=1.0)
    assert state.registration_waiters == 1
    assert state.registered is False
    assert state.expected is None
    assert waiter.is_alive()

    state.bind_identity(expected)
    waiter.join(timeout=1.0)

    assert waiter.is_alive() is False
    assert results == [
        {
            "ok": True,
            "code": ConnectorProtocolCode.OK.value,
            "result": {},
        }
    ]
    assert state.registered is True
    assert state.registration_waiters == 0
    assert state.expected == expected


def test_multiple_pending_register_waiters_are_all_released_by_bind():
    expected = _identity()
    state = _pending_state(expected)
    results = []
    lock = threading.Lock()

    def register():
        result = state.handle_message(
            _message(expected, ConnectorMessageType.REGISTER),
            expected.process_id,
        )
        with lock:
            results.append(result)

    threads = [threading.Thread(target=register) for _ in range(2)]
    for thread in threads:
        thread.start()
    _wait_for_registration_waiter(state, count=2)
    assert state.registered is False

    state.bind_identity(expected)
    for thread in threads:
        thread.join(timeout=1.0)

    assert all(not thread.is_alive() for thread in threads)
    assert len(results) == 2
    assert all(result["ok"] is True for result in results)
    assert state.registered is True
    assert state.registration_waiters == 0


@pytest.mark.asyncio
async def test_connector_worker_does_not_build_runtime_before_bind():
    expected = _identity()
    state = _pending_state(expected)
    transport = InMemoryTransport(state, client_pid=expected.process_id)
    control = ConnectorControlClient(
        "ignored",
        expected,
        transport=transport,
    )
    runtime_created = threading.Event()

    class ImmediateRuntime:
        state = ConnectorState.STARTING

        def request_stop(self):
            return None

        async def run(self):
            self.state = ConnectorState.STOPPED
            return ConnectorState.STOPPED

    def runtime_factory():
        runtime_created.set()
        return ImmediateRuntime()

    worker = ConnectorWorker(
        ConnectorWorkerConfig(
            connector_id=expected.connector_id,
            worker_generation=expected.worker_generation,
            control_pipe_name="connector-worker-pending",
        ),
        runtime_factory=runtime_factory,
        control=control,
        process_id=expected.process_id,
        process_started_at=expected.process_started_at,
        status_interval=0.005,
        control_wait_timeout=0.02,
    )
    run_task = asyncio.create_task(worker.run())
    try:
        await asyncio.to_thread(
            _wait_for_registration_waiter,
            state,
        )
        assert runtime_created.is_set() is False

        state.bind_identity(expected)
        code = await asyncio.wait_for(run_task, timeout=1.0)
    finally:
        if not run_task.done():
            run_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await run_task

    assert code is ConnectorWorkerExitCode.STOPPED
    assert runtime_created.is_set() is True
    assert state.registered is True
    assert state.registration_waiters == 0


def test_pending_state_rejects_wrong_connector_and_generation_immediately():
    expected = _identity()
    state = _pending_state(expected)
    revision = state.revision

    wrong_connector = state.handle_message(
        _message(
            expected,
            ConnectorMessageType.REGISTER,
            connector_id=uuid4(),
        ),
        expected.process_id,
    )
    wrong_generation = state.handle_message(
        _message(
            expected,
            ConnectorMessageType.REGISTER,
            generation=uuid4(),
        ),
        expected.process_id,
    )

    assert wrong_connector["code"] == "invalid_connector"
    assert wrong_generation["code"] == "stale_generation"
    assert state.revision == revision
    assert state.registration_waiters == 0
    assert state.registered is False


@pytest.mark.parametrize(
    "case",
    ["payload_pid", "pipe_pid", "started_at", "os_identity"],
)
def test_bound_pending_gate_rejects_invalid_pid_and_process_start(case):
    expected = _identity()
    matcher = (
        (lambda _pid, _started: False)
        if case == "os_identity"
        else None
    )
    state = _pending_state(expected, matcher=matcher)
    state.bind_identity(expected)

    message = _message(expected, ConnectorMessageType.REGISTER)
    client_pid = expected.process_id
    if case == "payload_pid":
        message["process_id"] = expected.process_id + 1
    elif case == "pipe_pid":
        client_pid = expected.process_id + 1
    elif case == "started_at":
        message["process_started_at"] = "2026-12-21T12:00:01+00:00"

    result = state.handle_message(message, client_pid)

    assert result["code"] == "invalid_identity"
    assert state.registered is False
    assert state.registration_waiters == 0


def test_pending_registration_timeout_uses_fixed_error():
    expected = _identity()
    state = _pending_state(expected, timeout=0.02)
    result = []

    worker = threading.Thread(
        target=lambda: result.append(
            state.handle_message(
                _message(expected, ConnectorMessageType.REGISTER),
                expected.process_id,
            )
        )
    )
    worker.start()
    worker.join(timeout=1.0)

    assert worker.is_alive() is False
    assert result[0]["code"] == "registration_timeout"
    assert result[0]["result"] is None
    assert state.registered is False
    assert state.registration_waiters == 0


def test_close_wakes_pending_registration_with_ipc_unavailable():
    expected = _identity()
    state = _pending_state(expected)
    result = []
    worker = threading.Thread(
        target=lambda: result.append(
            state.handle_message(
                _message(expected, ConnectorMessageType.REGISTER),
                expected.process_id,
            )
        )
    )
    worker.start()
    _wait_for_registration_waiter(state)

    state.close()
    worker.join(timeout=1.0)

    assert worker.is_alive() is False
    assert result[0]["code"] == "ipc_unavailable"
    assert state.registered is False
    assert state.registration_waiters == 0


def test_bind_and_close_race_never_leaves_a_partial_identity():
    for _index in range(32):
        expected = _identity()
        state = _pending_state(expected)
        barrier = threading.Barrier(2)
        bind_outcome = []

        def bind():
            barrier.wait(timeout=2.0)
            try:
                state.bind_identity(expected)
                bind_outcome.append("bound")
            except ConnectorControlRejected as error:
                bind_outcome.append(error.code)

        def close():
            barrier.wait(timeout=2.0)
            state.close()

        bind_thread = threading.Thread(target=bind)
        close_thread = threading.Thread(target=close)
        bind_thread.start()
        close_thread.start()
        bind_thread.join(timeout=1.0)
        close_thread.join(timeout=1.0)

        assert state.closed is True
        assert bind_thread.is_alive() is False
        assert close_thread.is_alive() is False
        if bind_outcome == ["bound"]:
            assert state.identity_bound is True
            assert state.expected == expected
        else:
            assert bind_outcome == ["ipc_unavailable"]
            assert state.identity_bound is False
            assert state.expected is None


def test_duplicate_and_mismatched_bind_are_rejected_atomically():
    expected = _identity()
    state = _pending_state(expected)
    state.bind_identity(expected)

    with pytest.raises(ConnectorControlRejected) as error:
        state.bind_identity(expected)
    assert error.value.code == "identity_already_bound"
    assert state.expected == expected
    assert state.identity_bound is True

    wrong_connector = _identity()
    wrong_connector = ConnectorExpectedIdentity(
        connector_id=wrong_connector.connector_id,
        worker_generation=expected.worker_generation,
        process_id=expected.process_id,
        process_started_at=expected.process_started_at,
    )
    fresh = _pending_state(expected)
    with pytest.raises(ConnectorControlRejected) as connector_error:
        fresh.bind_identity(wrong_connector)
    assert connector_error.value.code == "invalid_connector"
    assert fresh.identity_bound is False
    assert fresh.expected is None

    wrong_generation = ConnectorExpectedIdentity(
        connector_id=expected.connector_id,
        worker_generation=uuid4(),
        process_id=expected.process_id,
        process_started_at=expected.process_started_at,
    )
    with pytest.raises(ConnectorControlRejected) as generation_error:
        fresh.bind_identity(wrong_generation)
    assert generation_error.value.code == "stale_generation"
    assert fresh.identity_bound is False

    closed = _pending_state(expected)
    closed.close()
    with pytest.raises(ConnectorControlRejected) as closed_error:
        closed.bind_identity(expected)
    assert closed_error.value.code == "ipc_unavailable"
    assert closed.identity_bound is False


def _observe_change(state, action):
    revision = state.revision
    entered = threading.Event()
    observed = []

    def waiter():
        entered.set()
        observed.append(
            state.wait_for_change(revision, timeout=1.0)
        )

    thread = threading.Thread(target=waiter)
    thread.start()
    assert entered.wait(timeout=1.0)
    action()
    thread.join(timeout=1.0)
    assert thread.is_alive() is False
    new_revision, snapshot = observed[0]
    assert new_revision > revision
    return snapshot


def test_revisions_notify_register_state_failure_stop_and_close():
    expected = _identity()
    state = _state(expected)

    _observe_change(
        state,
        lambda: state.handle_message(
            _message(expected, ConnectorMessageType.REGISTER),
            expected.process_id,
        ),
    )
    snapshot = _observe_change(
        state,
        lambda: state.handle_message(
            _message(
                expected,
                ConnectorMessageType.REPORT_STATE,
                {"state": "RUNNING"},
            ),
            expected.process_id,
        ),
    )
    assert snapshot["reported_state"] == "RUNNING"
    snapshot = _observe_change(
        state,
        lambda: state.handle_message(
            _message(
                expected,
                ConnectorMessageType.REPORT_FAILURE,
                {"error_code": "runtime_failed"},
            ),
            expected.process_id,
        ),
    )
    assert snapshot["failure_code"] == "runtime_failed"
    snapshot = _observe_change(state, state.request_stop)
    assert snapshot["stop_requested"] is True
    _observe_change(state, state.close)


def test_multiple_change_waiters_do_not_lose_notification():
    expected = _identity()
    state = _state(expected)
    state.handle_message(
        _message(expected, ConnectorMessageType.REGISTER),
        expected.process_id,
    )
    real_condition = state._condition
    counting = _CountingCondition(real_condition, waiter_count=2)
    state._condition = counting
    revision = state.revision
    results = []

    def waiter():
        results.append(
            state.wait_for_change(revision, timeout=1.0)
        )

    first = threading.Thread(target=waiter)
    second = threading.Thread(target=waiter)
    first.start()
    second.start()
    try:
        assert counting.all_entered.wait(timeout=1.0)
        state.handle_message(
            _message(
                expected,
                ConnectorMessageType.REPORT_STATE,
                {"state": "RUNNING"},
            ),
            expected.process_id,
        )
        first.join(timeout=1.0)
        second.join(timeout=1.0)
    finally:
        state._condition = real_condition
        if first.is_alive():
            first.join(timeout=1.0)
        if second.is_alive():
            second.join(timeout=1.0)

    assert len(results) == 2
    assert all(item[0] > revision for item in results)
    assert first.is_alive() is False
    assert second.is_alive() is False


def test_wait_for_change_timeout_returns_original_revision():
    expected = _identity()
    state = _state(expected)
    revision = state.revision

    returned_revision, snapshot = state.wait_for_change(
        revision,
        timeout=0.01,
    )

    assert returned_revision == revision
    assert snapshot == state.snapshot()


def _run_report_after_close_race(state, expected, message):
    real_condition = state._condition
    report_thread_id = {}
    ready = threading.Event()
    start = threading.Event()
    outcome = []
    errors = []

    def report():
        report_thread_id["value"] = threading.get_ident()
        ready.set()
        if not start.wait(timeout=2.0):
            errors.append(AssertionError("report did not start"))
            return
        try:
            outcome.append(
                state.handle_message(message, expected.process_id)
            )
        except BaseException as error:
            errors.append(error)

    thread = threading.Thread(target=report)
    thread.start()
    assert ready.wait(timeout=1.0)
    gate = _FinalEntryGate(
        real_condition,
        report_thread_id["value"],
    )
    state._condition = gate
    try:
        start.set()
        assert gate.report_entered.wait(timeout=1.0)
        state.close()
        revision_after_close = state.revision
        gate.release.set()
        thread.join(timeout=1.0)
    finally:
        gate.release.set()
        state._condition = real_condition
        if thread.is_alive():
            thread.join(timeout=1.0)

    assert thread.is_alive() is False
    assert errors == []
    assert len(outcome) == 1
    return outcome[0], revision_after_close


def test_report_state_cannot_mutate_after_close():
    expected = _identity()
    state = _state(expected)
    state.handle_message(
        _message(expected, ConnectorMessageType.REGISTER),
        expected.process_id,
    )
    state.handle_message(
        _message(
            expected,
            ConnectorMessageType.REPORT_STATE,
            {"state": "INITIALIZING"},
        ),
        expected.process_id,
    )
    initial_revision = state.revision

    result, revision_after_close = _run_report_after_close_race(
        state,
        expected,
        _message(
            expected,
            ConnectorMessageType.REPORT_STATE,
            {"state": "RUNNING"},
        ),
    )

    assert result["code"] == "ipc_unavailable"
    assert state.closed is True
    assert state.reported_state == "INITIALIZING"
    assert state.failure_code is None
    assert revision_after_close == state.revision
    assert state.revision == initial_revision + 1


def test_report_failure_cannot_mutate_after_close():
    expected = _identity()
    state = _state(expected)
    state.handle_message(
        _message(expected, ConnectorMessageType.REGISTER),
        expected.process_id,
    )
    state.handle_message(
        _message(
            expected,
            ConnectorMessageType.REPORT_FAILURE,
            {"error_code": "connection_failed"},
        ),
        expected.process_id,
    )

    result, revision_after_close = _run_report_after_close_race(
        state,
        expected,
        _message(
            expected,
            ConnectorMessageType.REPORT_FAILURE,
            {"error_code": "runtime_failed"},
        ),
    )

    assert result["code"] == "ipc_unavailable"
    assert state.closed is True
    assert state.failure_code == "connection_failed"
    assert state.reported_state == "FAILED"
    assert revision_after_close == state.revision


def test_transport_applies_bounded_timeouts_per_message(monkeypatch):
    calls = []

    def fake_named_pipe_request(
        _pipe_name,
        message,
        *,
        connect_retries,
        connect_backoff,
        timeout_seconds,
    ):
        calls.append((message["message_type"], timeout_seconds))
        return {"ok": True, "result": {}}

    monkeypatch.setattr(
        connector_control_module,
        "named_pipe_request",
        fake_named_pipe_request,
    )
    transport = NamedPipeControlTransport(
        "bounded-control-pipe",
        request_timeout_seconds=0.5,
        registration_request_timeout_seconds=3.0,
        wait_timeout_grace_seconds=0.25,
    )

    for message_type, payload in (
        ("register", {}),
        ("report_state", {"state": "RUNNING"}),
        ("wait_for_stop", {"timeout_seconds": 0.75}),
        ("report_failure", {"error_code": "ipc_unavailable"}),
    ):
        transport.request(
            {
                "message_type": message_type,
                "payload": payload,
            }
        )

    assert calls == [
        ("register", 3.0),
        ("report_state", 0.5),
        ("wait_for_stop", 1.0),
        ("report_failure", 0.5),
    ]


def test_transport_preserves_safe_error_classification(monkeypatch):
    def fail_named_pipe_request(*_args, **_kwargs):
        raise NamedPipeRequestError(
            "sensitive raw detail",
            code="connect_unavailable",
            winerror=231,
        )

    monkeypatch.setattr(
        connector_control_module,
        "named_pipe_request",
        fail_named_pipe_request,
    )
    transport = NamedPipeControlTransport("unused-pipe")

    with pytest.raises(ConnectorControlUnavailable) as captured:
        transport.request(
            {
                "message_type": "report_state",
                "payload": {"state": "CONNECTING"},
            }
        )

    assert captured.value.transport_code == "connect_unavailable"
    assert captured.value.winerror == 231
    assert "sensitive raw detail" not in str(captured.value)


def test_real_control_pipe_report_state_and_wait_for_stop_concurrently():
    expected = ConnectorExpectedIdentity(
        connector_id=uuid4(),
        worker_generation=uuid4(),
        process_id=os.getpid(),
        process_started_at=datetime.now(UTC),
    )
    pipe_name = f"RemoteAgent.Test.ControlConcurrent.{uuid4().hex}"
    server = ConnectorControlServer(
        pipe_name,
        expected,
        identity_matcher=lambda _pid, _started: True,
    )
    server.start()
    assert server.wait_ready(timeout=2.0)
    client = ConnectorControlClient(
        pipe_name,
        expected,
        connect_retries=3,
        connect_backoff=0.005,
        request_timeout_seconds=2.0,
        registration_request_timeout_seconds=2.0,
        wait_timeout_grace_seconds=0.5,
    )
    try:
        client.register()
        for index in range(12):
            reported_state = (
                "CONNECTING"
                if index % 2 == 0
                else "INITIALIZING"
            )
            barrier = threading.Barrier(2)
            errors = []
            commands = []

            def report_state():
                barrier.wait(timeout=2.0)
                try:
                    client.report_state(reported_state)
                except BaseException as error:
                    errors.append(error)

            def wait_for_stop():
                barrier.wait(timeout=2.0)
                try:
                    commands.append(
                        client.wait_for_stop(timeout=0.05)
                    )
                except BaseException as error:
                    errors.append(error)

            report_thread = threading.Thread(
                target=report_state,
                daemon=True,
            )
            wait_thread = threading.Thread(
                target=wait_for_stop,
                daemon=True,
            )
            report_thread.start()
            wait_thread.start()
            report_thread.join(timeout=3.0)
            wait_thread.join(timeout=3.0)

            assert report_thread.is_alive() is False
            assert wait_thread.is_alive() is False
            assert errors == []
            assert commands == ["none"]
            assert server.state.reported_state == reported_state
    finally:
        assert server.close(timeout_seconds=3.0) is True
