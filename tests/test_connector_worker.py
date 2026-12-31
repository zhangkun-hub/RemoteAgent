from __future__ import annotations

import asyncio
from datetime import UTC, datetime
import json
import logging
import threading
import time
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from backend.channels.connector import ConnectorState
from backend.channels.connector_control import (
    ConnectorControlClient,
    ConnectorControlRejected,
    ConnectorControlState,
    ConnectorControlUnavailable,
    ConnectorExpectedIdentity,
    ConnectorFailureCode,
    ConnectorMessageType,
)
from backend.channels.connector_worker import (
    ConnectorControlFailure,
    ConnectorControlFailureKind,
    ConnectorWorker,
    ConnectorWorkerConfig,
    ConnectorWorkerExitCode,
    ConnectorWorkerFailure,
    _runtime_failure_code,
    build_connector_runtime,
)
from backend.channels.deepseek_task_intent import DeepSeekTaskIntentInterpreter
from backend.channels.inbound_staging import InboundStagingQueue
from backend.channels.main import (
    build_argument_parser,
    parse_worker_config,
)
from backend.channels.connector import GenerationCallbacks
from backend.channels.outbox_runner import OutboxRunner
from backend.channels.safe_logger import SafeSdkLogger
from backend.channels.transport import SendReceipt
from backend.channels.wecom_client import (
    WeComClientHandle,
    WeComClientSetupError,
)
from backend.security.channel_credentials import get_channel_secret_target
from backend.security.credential_store import CredentialNotFoundError
from backend.settings import Settings
from backend.storage.models import Base, ChannelConnector
from backend.process.windows_mutex import (
    LeaseErrorCode,
    WindowsNamedLeaseError,
)


@pytest.fixture(autouse=True)
def _enable_connector_worker_logger(monkeypatch):
    logger = logging.getLogger("backend.channels.connector_worker")
    monkeypatch.setattr(logger, "disabled", False)
    monkeypatch.setattr(logger, "propagate", True)


class RecordingTransport:
    def __init__(self, state, *, client_pid):
        self.state = state
        self.client_pid = client_pid
        self.messages = []
        self._condition = threading.Condition()

    def request(self, message):
        snapshot = json.loads(json.dumps(message))
        response = self.state.handle_message(message, self.client_pid)
        with self._condition:
            self.messages.append(snapshot)
            self._condition.notify_all()
        return response

    def wait_until(self, predicate, timeout=1.0):
        with self._condition:
            self._condition.wait_for(
                lambda: predicate(self.messages, self.state),
                timeout=timeout,
            )


class DisconnectingTransport(RecordingTransport):
    def __init__(self, state, *, client_pid):
        super().__init__(state, client_pid=client_pid)
        self.disconnected = threading.Event()

    def request(self, message):
        if message.get("message_type") == ConnectorMessageType.WAIT_FOR_STOP.value:
            self.disconnected.set()
            raise ConnectorControlUnavailable("pipe closed")
        return super().request(message)


class FailureInjectingTransport(RecordingTransport):
    def __init__(self, state, *, client_pid, failures=None, gates=None):
        super().__init__(state, client_pid=client_pid)
        self.failures = dict(failures or {})
        self.gates = dict(gates or {})

    def request(self, message):
        message_type = message.get("message_type", "")
        key = message_type
        if message_type == ConnectorMessageType.REPORT_STATE.value:
            key = f"{message_type}:{message.get('payload', {}).get('state')}"
        gate = self.gates.get(key)
        if gate is not None:
            assert gate.wait(timeout=5.0)
        error = self.failures.get(key)
        if error is not None:
            raise error
        return super().request(message)


class ControlLoopAbort(BaseException):
    pass


class AbortingControlTransport(RecordingTransport):
    def request(self, message):
        if message.get("message_type") == ConnectorMessageType.WAIT_FOR_STOP.value:
            raise ControlLoopAbort()
        return super().request(message)


class FakeRuntime:
    def __init__(
        self,
        *,
        allow_running=None,
        cleanup_release=None,
        immediate_failure=None,
        failure_code=None,
        run_error=None,
    ):
        self.state = ConnectorState.STARTING
        self.allow_running = allow_running
        self.cleanup_release = cleanup_release
        self.immediate_failure = immediate_failure
        self.failure_code = failure_code
        self.run_error = run_error
        self.stop_calls = 0
        self._stop = asyncio.Event()
        self.running = asyncio.Event()
        self.cleanup_entered = asyncio.Event()

    def request_stop(self):
        self.stop_calls += 1
        self._stop.set()

    async def run(self):
        self.state = ConnectorState.INITIALIZING
        if self.immediate_failure is not None:
            self.failure_code = self.immediate_failure
            self.state = ConnectorState.FAILED
            return ConnectorState.FAILED
        if self.allow_running is not None:
            await self.allow_running.wait()
        self.state = ConnectorState.RUNNING
        self.running.set()
        await self._stop.wait()
        self.state = ConnectorState.STOPPING
        self.cleanup_entered.set()
        if self.cleanup_release is not None:
            await self.cleanup_release.wait()
        if self.run_error is not None:
            raise self.run_error
        if self.failure_code is not None:
            self.state = ConnectorState.FAILED
            return ConnectorState.FAILED
        self.state = ConnectorState.STOPPED
        return ConnectorState.STOPPED


class FakeLease:
    def __init__(
        self,
        connector_id,
        generation,
        *,
        close_results=None,
    ):
        self.connector_id = connector_id
        self.generation = generation
        self.close_results = list(close_results or [True])
        self.close_calls = 0

    def close_checked(self):
        self.close_calls += 1
        result = self.close_results.pop(0)
        if isinstance(result, BaseException):
            raise result
        return result


def _worker_harness(
    runtime,
    *,
    transport_type=RecordingTransport,
    transport_kwargs=None,
    worker_lease_factory=None,
    runtime_factory=None,
    worker_kwargs=None,
):
    connector_id = uuid4()
    generation = uuid4()
    process_id = 4242
    started_at = datetime(2026, 12, 21, 12, 0, tzinfo=UTC)
    expected = ConnectorExpectedIdentity(
        connector_id=connector_id,
        worker_generation=generation,
        process_id=process_id,
        process_started_at=started_at,
    )
    control_state = ConnectorControlState(
        expected,
        identity_matcher=lambda pid, started: (
            pid == process_id and started == started_at
        ),
    )
    transport = transport_type(
        control_state,
        client_pid=process_id,
        **(transport_kwargs or {}),
    )
    control = ConnectorControlClient(
        "ignored-by-fake-transport",
        expected,
        transport=transport,
    )
    lease = FakeLease(connector_id, generation)
    if worker_lease_factory is None:
        worker_lease_factory = lambda _cid, _generation: lease
    worker = ConnectorWorker(
        ConnectorWorkerConfig(
            connector_id=connector_id,
            worker_generation=generation,
            control_pipe_name="connector-worker-test",
        ),
        runtime_factory=(
            runtime_factory
            if runtime_factory is not None
            else lambda: runtime
        ),
        control=control,
        worker_lease_factory=worker_lease_factory,
        process_id=process_id,
        process_started_at=started_at,
        status_interval=0.005,
        control_wait_timeout=0.02,
        **(worker_kwargs or {}),
    )
    worker.test_lease = lease
    return worker, control_state, transport, runtime


def _delay_captured_control_return(
    worker,
    *,
    operation,
    captured,
    release,
    connector_state=None,
    captured_results=None,
    returned=None,
):
    capture = worker._capture_control_call

    def delayed(registration, action):
        result = capture(registration, action)
        operation_name = registration.operation
        state = registration.connector_state
        if (
            operation_name == operation
            and (
                connector_state is None
                or state == connector_state
            )
        ):
            if captured_results is not None:
                captured_results.append(result)
            captured.set()
            if not release.wait(timeout=5.0):
                raise RuntimeError("test delayed control return timed out")
        if returned is not None and operation_name == operation:
            returned.set()
        return result

    worker._capture_control_call = delayed


def _observe_control_failure_commits(worker, events):
    consider = worker._consider_control_failure

    def observed(failure):
        consider(failure)
        event = events.get(failure.operation)
        if event is not None:
            event.set()

    worker._consider_control_failure = observed


async def _wait_thread_event(event):
    assert await asyncio.to_thread(event.wait, 5.0)


def _wait_for_next_monotonic_tick(previous_ns):
    while time.monotonic_ns() <= previous_ns:
        pass


@pytest.mark.asyncio
async def test_worker_reports_running_only_after_runtime_and_drains_stop(
    caplog,
):
    caplog.set_level(
        logging.INFO,
        logger="backend.channels.connector_worker",
    )
    allow_running = asyncio.Event()
    cleanup_release = asyncio.Event()
    runtime = FakeRuntime(
        allow_running=allow_running,
        cleanup_release=cleanup_release,
    )
    worker, control_state, transport, runtime = _worker_harness(runtime)
    run_task = asyncio.create_task(worker.run())
    try:
        await asyncio.to_thread(
            transport.wait_until,
            lambda _messages, state: (
                state.registered and state.reported_state is not None
            ),
        )
        reported_before_running = [
            message["payload"]["state"]
            for message in transport.messages
            if message["message_type"] == "report_state"
        ]
        assert "RUNNING" not in reported_before_running

        allow_running.set()
        await asyncio.to_thread(
            transport.wait_until,
            lambda _messages, state: state.reported_state == "RUNNING",
        )

        control_state.request_stop()
        await asyncio.wait_for(runtime.cleanup_entered.wait(), timeout=1.0)
        assert run_task.done() is False
        assert runtime.stop_calls == 1
        assert worker.test_lease.close_calls == 0

        cleanup_release.set()
        code = await asyncio.wait_for(run_task, timeout=1.0)
    finally:
        allow_running.set()
        cleanup_release.set()
        if not run_task.done():
            run_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await run_task

    assert code is ConnectorWorkerExitCode.STOPPED
    assert worker.test_lease.close_calls == 1
    assert control_state.reported_state == "STOPPED"
    assert control_state.failure_code is None
    assert [
        message["payload"]["state"]
        for message in transport.messages
        if message["message_type"] == "report_state"
    ][-2:] == ["STOPPING", "STOPPED"]
    for event_name in (
        "connector_worker_started",
        "connector_worker_initialized",
        "connector_worker_runtime_initialized",
        "connector_worker_stopped",
    ):
        assert event_name in caplog.text
    assert f"connector_id={worker.config.connector_id}" in caplog.text
    assert f"worker_generation={worker.config.worker_generation}" in caplog.text
    assert "pid=4242" in caplog.text


@pytest.mark.asyncio
async def test_worker_exits_before_runtime_when_registration_is_rejected(
    caplog,
):
    caplog.set_level(
        logging.INFO,
        logger="backend.channels.connector_worker",
    )
    connector_id = uuid4()
    expected_generation = uuid4()
    worker_generation = uuid4()
    process_id = 4242
    started_at = datetime(2026, 12, 21, 12, 0, tzinfo=UTC)
    expected = ConnectorExpectedIdentity(
        connector_id=connector_id,
        worker_generation=expected_generation,
        process_id=process_id,
        process_started_at=started_at,
    )
    control_state = ConnectorControlState(
        expected,
        identity_matcher=lambda _pid, _started: True,
    )
    transport = RecordingTransport(control_state, client_pid=process_id)
    stale_client_identity = ConnectorExpectedIdentity(
        connector_id=connector_id,
        worker_generation=worker_generation,
        process_id=process_id,
        process_started_at=started_at,
    )
    control = ConnectorControlClient(
        "ignored",
        stale_client_identity,
        transport=transport,
    )
    runtime_built = []
    lease_acquired = []
    worker = ConnectorWorker(
        ConnectorWorkerConfig(
            connector_id=connector_id,
            worker_generation=worker_generation,
            control_pipe_name="connector-worker-test",
        ),
        runtime_factory=lambda: runtime_built.append(True),
        control=control,
        worker_lease_factory=lambda cid, generation: (
            lease_acquired.append((cid, generation))
        ),
        process_id=process_id,
        process_started_at=started_at,
    )

    code = await worker.run()

    assert code is ConnectorWorkerExitCode.REGISTRATION_REJECTED
    assert control_state.registered is False
    assert runtime_built == []
    assert lease_acquired == []
    assert worker.first_control_failure is not None
    assert worker.first_control_failure.operation == "register"
    assert worker.first_control_failure.kind.value == "rejected"
    assert worker.first_control_failure.protocol_code == "stale_generation"
    assert worker.first_control_failure.phase == "registering"
    assert (
        "operation=register error_kind=rejected "
        "protocol_code=stale_generation phase=registering "
        "connector_state=none"
    ) in caplog.text


@pytest.mark.asyncio
async def test_registration_unavailable_is_classified_without_raw_text(
    caplog,
):
    caplog.set_level(
        logging.WARNING,
        logger="backend.channels.connector_worker",
    )
    runtime_built = []
    worker, _control_state, _transport, _runtime = _worker_harness(
        FakeRuntime(),
        transport_type=FailureInjectingTransport,
        transport_kwargs={
            "failures": {
                "register": ConnectorControlUnavailable(
                    "SENSITIVE_REGISTER_SECRET"
                ),
            },
        },
        runtime_factory=lambda: runtime_built.append(True),
    )

    code = await asyncio.wait_for(worker.run(), timeout=1.0)

    assert code is ConnectorWorkerExitCode.IPC_UNAVAILABLE
    assert runtime_built == []
    assert worker.first_control_failure is not None
    assert worker.first_control_failure.operation == "register"
    assert worker.first_control_failure.kind.value == "unavailable"
    assert worker.first_control_failure.phase == "registering"
    assert (
        "operation=register error_kind=unavailable protocol_code=none "
        "phase=registering connector_state=none"
    ) in caplog.text
    assert "exit_code=22" in caplog.text
    assert "SENSITIVE_REGISTER_SECRET" not in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("failure_code", "exit_code"),
    [
        (
            ConnectorFailureCode.CREDENTIAL_UNAVAILABLE,
            ConnectorWorkerExitCode.RUNTIME_FAILED,
        ),
        (
            ConnectorFailureCode.SDK_UNAVAILABLE,
            ConnectorWorkerExitCode.RUNTIME_FAILED,
        ),
        (
            ConnectorFailureCode.CLEANUP_TIMEOUT,
            ConnectorWorkerExitCode.CLEANUP_FAILED,
        ),
    ],
)
async def test_runtime_failures_report_fixed_codes_and_nonzero_exit(
    failure_code,
    exit_code,
    caplog,
):
    caplog.set_level(
        logging.INFO,
        logger="backend.channels.connector_worker",
    )
    runtime = FakeRuntime(immediate_failure=failure_code)
    worker, control_state, _transport, runtime = _worker_harness(runtime)

    code = await asyncio.wait_for(worker.run(), timeout=1.0)

    assert code is exit_code
    assert worker.test_lease.close_calls == 1
    assert control_state.failure_code == failure_code.value
    assert control_state.reported_state == "FAILED"
    assert "connector_worker_runtime_failed" in caplog.text
    assert f"code={failure_code.value}" in caplog.text
    assert "connector_worker_failure_report_completed" in caplog.text
    assert "failure_report_succeeded=true" in caplog.text
    assert f"exit_code={int(exit_code)}" in caplog.text
    assert "pid=4242" in caplog.text


@pytest.mark.asyncio
async def test_ipc_disconnect_stops_runtime_and_returns_controlled_failure(
    caplog,
):
    caplog.set_level(
        logging.WARNING,
        logger="backend.channels.connector_worker",
    )
    allow_running = asyncio.Event()
    allow_running.set()
    runtime = FakeRuntime(allow_running=allow_running)
    worker, control_state, transport, runtime = _worker_harness(
        runtime,
        transport_type=DisconnectingTransport,
    )

    code = await asyncio.wait_for(worker.run(), timeout=1.0)

    assert transport.disconnected.is_set()
    assert runtime.stop_calls >= 1
    assert code is ConnectorWorkerExitCode.IPC_UNAVAILABLE
    assert worker.test_lease.close_calls == 1
    assert control_state.failure_code == "ipc_unavailable"
    assert worker.first_control_failure is not None
    assert worker.first_control_failure.operation == "wait_for_stop"
    assert worker.first_control_failure.kind.value == "unavailable"
    assert "operation=wait_for_stop error_kind=unavailable" in caplog.text
    assert "failure_report_succeeded=true" in caplog.text
    assert "exit_code=22" in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("error", "expected_kind", "expected_code"),
    [
        (
            ConnectorControlUnavailable(
                "SENSITIVE_CONTROL_SECRET unavailable detail"
            ),
            "unavailable",
            "none",
        ),
        (
            ConnectorControlRejected("stale_generation"),
            "rejected",
            "stale_generation",
        ),
        (
            RuntimeError("SENSITIVE_CONTROL_SECRET unexpected detail"),
            "unexpected",
            "none",
        ),
    ],
)
async def test_report_state_ipc_failures_are_classified_without_raw_text(
    error,
    expected_kind,
    expected_code,
    caplog,
):
    caplog.set_level(
        logging.WARNING,
        logger="backend.channels.connector_worker",
    )
    allow_running = asyncio.Event()
    allow_running.set()
    runtime = FakeRuntime(allow_running=allow_running)
    worker, control_state, transport, _runtime = _worker_harness(
        runtime,
        transport_type=FailureInjectingTransport,
        transport_kwargs={
            "failures": {"report_state:RUNNING": error},
        },
    )

    code = await asyncio.wait_for(worker.run(), timeout=1.0)

    assert code is ConnectorWorkerExitCode.IPC_UNAVAILABLE
    assert worker.first_control_failure is not None
    assert worker.first_control_failure.operation == "report_state"
    assert worker.first_control_failure.kind.value == expected_kind
    assert worker.first_control_failure.protocol_code == (
        None if expected_code == "none" else expected_code
    )
    assert worker.first_control_failure.phase == "runtime"
    assert worker.first_control_failure.connector_state == "RUNNING"
    assert control_state.failure_code == "ipc_unavailable"
    assert (
        "operation=report_state "
        f"error_kind={expected_kind} protocol_code={expected_code} "
        "phase=runtime connector_state=RUNNING"
    ) in caplog.text
    assert (
        f"ipc_error_kind={expected_kind} "
        f"ipc_protocol_code={expected_code} ipc_operation=report_state"
    ) in caplog.text
    assert "ipc_occurred_at_ns=" in caplog.text
    assert "failure_report_succeeded=true" in caplog.text
    assert "exit_code=22" in caplog.text
    assert "SENSITIVE_CONTROL_SECRET" not in caplog.text
    assert "SENSITIVE_CONTROL_SECRET" not in json.dumps(
        transport.messages
    )


@pytest.mark.asyncio
async def test_report_state_unavailable_logs_safe_transport_classification(
    caplog,
):
    caplog.set_level(
        logging.WARNING,
        logger="backend.channels.connector_worker",
    )
    allow_running = asyncio.Event()
    allow_running.set()
    runtime = FakeRuntime(allow_running=allow_running)
    worker, _control_state, transport, _runtime = _worker_harness(
        runtime,
        transport_type=FailureInjectingTransport,
        transport_kwargs={
            "failures": {
                "report_state:RUNNING": ConnectorControlUnavailable(
                    "SENSITIVE_TRANSPORT_DETAIL",
                    transport_code="connect_unavailable",
                    winerror=231,
                ),
            },
        },
    )

    code = await asyncio.wait_for(worker.run(), timeout=1.0)

    assert code is ConnectorWorkerExitCode.IPC_UNAVAILABLE
    assert worker.first_control_failure is not None
    assert worker.first_control_failure.transport_code == (
        "connect_unavailable"
    )
    assert worker.first_control_failure.winerror == 231
    assert (
        "ipc_transport_code=connect_unavailable ipc_winerror=231"
        in caplog.text
    )
    assert "SENSITIVE_TRANSPORT_DETAIL" not in caplog.text
    assert "SENSITIVE_TRANSPORT_DETAIL" not in json.dumps(
        transport.messages
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("error", "expected_kind", "expected_code"),
    [
        (
            ConnectorControlUnavailable(
                "SENSITIVE_CONTROL_SECRET unavailable detail"
            ),
            "unavailable",
            "none",
        ),
        (
            ConnectorControlRejected("invalid_identity"),
            "rejected",
            "invalid_identity",
        ),
        (
            RuntimeError("SENSITIVE_CONTROL_SECRET unexpected detail"),
            "unexpected",
            "none",
        ),
    ],
)
async def test_wait_for_stop_ipc_failures_are_classified_without_raw_text(
    error,
    expected_kind,
    expected_code,
    caplog,
):
    caplog.set_level(
        logging.WARNING,
        logger="backend.channels.connector_worker",
    )
    allow_running = asyncio.Event()
    allow_running.set()
    runtime = FakeRuntime(allow_running=allow_running)
    worker, control_state, _transport, _runtime = _worker_harness(
        runtime,
        transport_type=FailureInjectingTransport,
        transport_kwargs={
            "failures": {"wait_for_stop": error},
        },
    )

    code = await asyncio.wait_for(worker.run(), timeout=1.0)

    assert code is ConnectorWorkerExitCode.IPC_UNAVAILABLE
    assert worker.first_control_failure is not None
    assert worker.first_control_failure.operation == "wait_for_stop"
    assert worker.first_control_failure.kind.value == expected_kind
    assert worker.first_control_failure.protocol_code == (
        None if expected_code == "none" else expected_code
    )
    assert worker.first_control_failure.phase == "runtime"
    assert control_state.failure_code == "ipc_unavailable"
    assert (
        "operation=wait_for_stop "
        f"error_kind={expected_kind} protocol_code={expected_code}"
    ) in caplog.text
    assert (
        f"ipc_error_kind={expected_kind} "
        f"ipc_protocol_code={expected_code} ipc_operation=wait_for_stop"
    ) in caplog.text
    assert "ipc_occurred_at_ns=" in caplog.text
    assert "failure_report_succeeded=true" in caplog.text
    assert "exit_code=22" in caplog.text
    assert "SENSITIVE_CONTROL_SECRET" not in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("report_error", "expected_kind", "expected_code"),
    [
        (
            ConnectorControlUnavailable(
                "SENSITIVE_REPORT_SECRET unavailable detail"
            ),
            "unavailable",
            "none",
        ),
        (
            ConnectorControlRejected("internal_error"),
            "rejected",
            "internal_error",
        ),
        (
            RuntimeError("SENSITIVE_REPORT_SECRET unexpected detail"),
            "unexpected",
            "none",
        ),
    ],
)
async def test_report_failure_failure_is_logged_without_replacing_first_cause(
    report_error,
    expected_kind,
    expected_code,
    caplog,
):
    caplog.set_level(
        logging.WARNING,
        logger="backend.channels.connector_worker",
    )
    allow_running = asyncio.Event()
    allow_running.set()
    runtime = FakeRuntime(allow_running=allow_running)
    worker, control_state, _transport, _runtime = _worker_harness(
        runtime,
        transport_type=FailureInjectingTransport,
        transport_kwargs={
            "failures": {
                "report_state:RUNNING": ConnectorControlUnavailable(
                    "initial control failure"
                ),
                "report_failure": report_error,
            },
        },
    )

    code = await asyncio.wait_for(worker.run(), timeout=1.0)

    assert code is ConnectorWorkerExitCode.IPC_UNAVAILABLE
    assert worker.first_control_failure is not None
    assert worker.first_control_failure.operation == "report_state"
    assert worker.first_control_failure.kind.value == "unavailable"
    assert control_state.failure_code is None
    assert (
        "operation=report_failure "
        f"error_kind={expected_kind} protocol_code={expected_code}"
    ) in caplog.text
    assert (
        "ipc_error_kind=unavailable ipc_protocol_code=none "
        "ipc_operation=report_state"
    ) in caplog.text
    assert "ipc_occurred_at_ns=" in caplog.text
    assert "failure_report_succeeded=false" in caplog.text
    assert "exit_code=22" in caplog.text
    assert "SENSITIVE_REPORT_SECRET" not in caplog.text


@pytest.mark.asyncio
async def test_normal_stop_is_not_classified_as_ipc_failure(caplog):
    caplog.set_level(
        logging.INFO,
        logger="backend.channels.connector_worker",
    )
    allow_running = asyncio.Event()
    allow_running.set()
    runtime = FakeRuntime(allow_running=allow_running)
    worker, control_state, _transport, _runtime = _worker_harness(runtime)

    run_task = asyncio.create_task(worker.run())
    await asyncio.wait_for(runtime.running.wait(), timeout=1.0)
    worker.request_stop()
    code = await asyncio.wait_for(run_task, timeout=1.0)

    assert code is ConnectorWorkerExitCode.STOPPED
    assert worker.first_control_failure is None
    assert control_state.failure_code is None
    assert "connector_worker_control_ipc_failed" not in caplog.text
    assert "connector_worker_runtime_failed" not in caplog.text
    assert "connector_worker_stopped" in caplog.text
    assert "exit_code=0" in caplog.text
    assert "control_threads_pending=0" in caplog.text
    assert "control_thread_drain=complete" in caplog.text
    assert worker._inflight_control_calls == {}
    assert worker._pending_control_failures == {}


@pytest.mark.asyncio
async def test_report_state_fault_precedes_later_wait_fault_despite_delayed_return(
    caplog,
):
    caplog.set_level(
        logging.WARNING,
        logger="backend.channels.connector_worker",
    )
    for _ in range(10):
        caplog.clear()
        allow_running = asyncio.Event()
        allow_running.set()
        cleanup_release = asyncio.Event()
        runtime = FakeRuntime(
            allow_running=allow_running,
            cleanup_release=cleanup_release,
        )
        report_captured = threading.Event()
        release_report_return = threading.Event()
        captured_reports = []
        allow_wait_failure = threading.Event()
        report_committed = threading.Event()
        wait_committed = threading.Event()
        worker, control_state, _transport, _runtime = _worker_harness(
            runtime,
            transport_type=FailureInjectingTransport,
            transport_kwargs={
                "failures": {
                    "report_state:RUNNING": ConnectorControlUnavailable(
                        "SENSITIVE_RACE_SECRET state failure"
                    ),
                    "wait_for_stop": ConnectorControlRejected(
                        "invalid_identity"
                    ),
                },
                "gates": {
                    "wait_for_stop": allow_wait_failure,
                },
            },
        )
        _delay_captured_control_return(
            worker,
            operation="report_state",
            connector_state="RUNNING",
            captured=report_captured,
            release=release_report_return,
            captured_results=captured_reports,
        )
        _observe_control_failure_commits(
            worker,
            {
                "report_state": report_committed,
                "wait_for_stop": wait_committed,
            },
        )

        run_task = asyncio.create_task(worker.run())
        await _wait_thread_event(report_captured)
        report_timestamp = captured_reports[0].failure.occurred_at_ns
        _wait_for_next_monotonic_tick(report_timestamp)
        allow_wait_failure.set()
        await _wait_thread_event(wait_committed)

        assert worker.first_control_failure is not None
        assert worker.first_control_failure.operation == "wait_for_stop"
        wait_timestamp = worker.first_control_failure.occurred_at_ns
        assert report_timestamp < wait_timestamp

        release_report_return.set()
        await _wait_thread_event(report_committed)

        first = worker.first_control_failure
        assert first is not None
        assert first.operation == "report_state"
        assert first.occurred_at_ns == report_timestamp

        cleanup_release.set()
        code = await asyncio.wait_for(run_task, timeout=2.0)

        assert code is ConnectorWorkerExitCode.IPC_UNAVAILABLE
        assert worker.test_lease.close_calls == 1
        assert control_state.failure_code == "ipc_unavailable"
        assert f"ipc_operation=report_state" in caplog.text
        assert f"ipc_occurred_at_ns={first.occurred_at_ns}" in caplog.text
        assert "failure_report_succeeded=true" in caplog.text
        assert "exit_code=22" in caplog.text
        assert "control_threads_pending=0" in caplog.text
        assert "control_thread_drain=complete" in caplog.text
        assert "SENSITIVE_RACE_SECRET" not in caplog.text
        assert worker._inflight_control_calls == {}
        assert worker._pending_control_failures == {}
        assert not [
            task
            for task in asyncio.all_tasks()
            if task is not asyncio.current_task()
            and not task.done()
            and "_control_loop" in task.get_coro().__qualname__
        ]


@pytest.mark.asyncio
async def test_wait_for_stop_fault_precedes_later_report_fault_despite_delayed_return(
    caplog,
):
    caplog.set_level(
        logging.WARNING,
        logger="backend.channels.connector_worker",
    )
    for _ in range(10):
        caplog.clear()
        allow_running = asyncio.Event()
        allow_running.set()
        cleanup_release = asyncio.Event()
        runtime = FakeRuntime(
            allow_running=allow_running,
            cleanup_release=cleanup_release,
        )
        wait_captured = threading.Event()
        release_wait_return = threading.Event()
        captured_waits = []
        allow_report_failure = threading.Event()
        wait_committed = threading.Event()
        report_committed = threading.Event()
        worker, control_state, _transport, _runtime = _worker_harness(
            runtime,
            transport_type=FailureInjectingTransport,
            transport_kwargs={
                "failures": {
                    "wait_for_stop": ConnectorControlUnavailable(
                        "SENSITIVE_RACE_SECRET wait failure"
                    ),
                    "report_state:RUNNING": ConnectorControlRejected(
                        "stale_generation"
                    ),
                },
                "gates": {
                    "report_state:RUNNING": allow_report_failure,
                },
            },
        )
        _delay_captured_control_return(
            worker,
            operation="wait_for_stop",
            captured=wait_captured,
            release=release_wait_return,
            captured_results=captured_waits,
        )
        _observe_control_failure_commits(
            worker,
            {
                "wait_for_stop": wait_committed,
                "report_state": report_committed,
            },
        )

        run_task = asyncio.create_task(worker.run())
        await _wait_thread_event(wait_captured)
        wait_timestamp = captured_waits[0].failure.occurred_at_ns
        _wait_for_next_monotonic_tick(wait_timestamp)
        allow_report_failure.set()
        await _wait_thread_event(report_committed)

        assert worker.first_control_failure is not None
        assert worker.first_control_failure.operation == "report_state"
        later_timestamp = worker.first_control_failure.occurred_at_ns
        assert wait_timestamp < later_timestamp

        release_wait_return.set()
        await _wait_thread_event(wait_committed)

        first = worker.first_control_failure
        assert first is not None
        assert first.operation == "wait_for_stop"
        assert first.occurred_at_ns == wait_timestamp

        cleanup_release.set()
        code = await asyncio.wait_for(run_task, timeout=2.0)

        assert code is ConnectorWorkerExitCode.IPC_UNAVAILABLE
        assert worker.test_lease.close_calls == 1
        assert control_state.failure_code == "ipc_unavailable"
        assert "ipc_operation=wait_for_stop" in caplog.text
        assert f"ipc_occurred_at_ns={first.occurred_at_ns}" in caplog.text
        assert "failure_report_succeeded=true" in caplog.text
        assert "exit_code=22" in caplog.text
        assert "control_threads_pending=0" in caplog.text
        assert "control_thread_drain=complete" in caplog.text
        assert "SENSITIVE_RACE_SECRET" not in caplog.text
        assert worker._inflight_control_calls == {}
        assert worker._pending_control_failures == {}
        assert not [
            task
            for task in asyncio.all_tasks()
            if task is not asyncio.current_task()
            and not task.done()
            and "_control_loop" in task.get_coro().__qualname__
        ]


@pytest.mark.asyncio
async def test_cancelled_wait_fault_is_included_in_final_failure_log(caplog):
    caplog.set_level(
        logging.WARNING,
        logger="backend.channels.connector_worker",
    )
    allow_running = asyncio.Event()
    allow_running.set()
    runtime = FakeRuntime(allow_running=allow_running)
    wait_captured = threading.Event()
    release_wait_return = threading.Event()
    captured_waits = []
    wait_returned = threading.Event()
    allow_report_failure = threading.Event()
    wait_committed = threading.Event()
    report_committed = threading.Event()
    worker, control_state, _transport, _runtime = _worker_harness(
        runtime,
        transport_type=FailureInjectingTransport,
        transport_kwargs={
            "failures": {
                "wait_for_stop": ConnectorControlUnavailable(
                    "SENSITIVE_CANCELLED_WAIT"
                ),
                "report_state:RUNNING": ConnectorControlRejected(
                    "stale_generation"
                ),
            },
            "gates": {
                "report_state:RUNNING": allow_report_failure,
            },
        },
    )
    _delay_captured_control_return(
        worker,
        operation="wait_for_stop",
        captured=wait_captured,
        release=release_wait_return,
        captured_results=captured_waits,
        returned=wait_returned,
    )
    _observe_control_failure_commits(
        worker,
        {
            "wait_for_stop": wait_committed,
            "report_state": report_committed,
        },
    )

    run_task = asyncio.create_task(worker.run())
    await _wait_thread_event(wait_captured)
    _wait_for_next_monotonic_tick(
        captured_waits[0].failure.occurred_at_ns
    )
    allow_report_failure.set()
    await _wait_thread_event(report_committed)

    code = await asyncio.wait_for(run_task, timeout=2.0)

    assert code is ConnectorWorkerExitCode.IPC_UNAVAILABLE
    assert worker.first_control_failure is not None
    assert worker.first_control_failure.operation == "wait_for_stop"
    assert worker.test_lease.close_calls == 1
    assert control_state.failure_code == "ipc_unavailable"
    assert "ipc_operation=wait_for_stop" in caplog.text
    assert "failure_report_succeeded=true" in caplog.text
    assert "exit_code=22" in caplog.text
    assert "SENSITIVE_CANCELLED_WAIT" not in caplog.text
    assert "control_threads_pending=0" in caplog.text
    assert "control_thread_drain=complete" in caplog.text
    assert worker._inflight_control_calls == {}
    assert worker._pending_control_failures == {}

    release_wait_return.set()
    await _wait_thread_event(wait_returned)
    assert not [
        task
        for task in asyncio.all_tasks()
        if task is not asyncio.current_task()
        and not task.done()
        and "_control_loop" in task.get_coro().__qualname__
    ]


@pytest.mark.asyncio
async def test_control_thread_publishing_after_cancel_is_waited_before_final_log(
    caplog,
):
    caplog.set_level(
        logging.WARNING,
        logger="backend.channels.connector_worker",
    )
    allow_running = asyncio.Event()
    allow_running.set()
    runtime = FakeRuntime(allow_running=allow_running)
    allow_wait_failure = threading.Event()
    cleanup_waiting = threading.Event()
    report_committed = threading.Event()
    worker, control_state, _transport, _runtime = _worker_harness(
        runtime,
        transport_type=FailureInjectingTransport,
        transport_kwargs={
            "failures": {
                "wait_for_stop": ConnectorControlUnavailable(
                    "SENSITIVE_POST_CANCEL_WAIT"
                ),
                "report_state:RUNNING": ConnectorControlRejected(
                    "stale_generation"
                ),
            },
            "gates": {
                "wait_for_stop": allow_wait_failure,
            },
        },
        worker_kwargs={
            "control_thread_shutdown_timeout": 1.0,
        },
    )
    _observe_control_failure_commits(
        worker,
        {"report_state": report_committed},
    )
    wait_for_threads = worker._wait_for_inflight_control_calls

    async def observe_cleanup_wait():
        cleanup_waiting.set()
        return await wait_for_threads()

    worker._wait_for_inflight_control_calls = observe_cleanup_wait

    run_task = asyncio.create_task(worker.run())
    await _wait_thread_event(report_committed)
    await _wait_thread_event(cleanup_waiting)

    assert worker.first_control_failure is not None
    assert worker.first_control_failure.operation == "report_state"
    assert worker._pending_control_failures == {}

    allow_wait_failure.set()
    code = await asyncio.wait_for(run_task, timeout=2.0)

    assert code is ConnectorWorkerExitCode.IPC_UNAVAILABLE
    assert worker.first_control_failure.operation == "report_state"
    assert control_state.failure_code == "ipc_unavailable"
    assert "operation=wait_for_stop error_kind=unavailable" in caplog.text
    assert "control_threads_pending=0" in caplog.text
    assert "control_thread_drain=complete" in caplog.text
    assert "SENSITIVE_POST_CANCEL_WAIT" not in caplog.text
    assert worker._inflight_control_calls == {}
    assert worker._pending_control_failures == {}


@pytest.mark.asyncio
async def test_timed_out_control_thread_logs_late_failure_and_cleans_token(
    caplog,
):
    caplog.set_level(
        logging.WARNING,
        logger="backend.channels.connector_worker",
    )
    allow_running = asyncio.Event()
    allow_running.set()
    runtime = FakeRuntime(allow_running=allow_running)
    allow_wait_failure = threading.Event()
    report_committed = threading.Event()
    late_failure_logged = threading.Event()
    worker, control_state, _transport, _runtime = _worker_harness(
        runtime,
        transport_type=FailureInjectingTransport,
        transport_kwargs={
            "failures": {
                "wait_for_stop": ConnectorControlUnavailable(
                    "SENSITIVE_LATE_WAIT"
                ),
                "report_state:RUNNING": ConnectorControlRejected(
                    "stale_generation"
                ),
            },
            "gates": {
                "wait_for_stop": allow_wait_failure,
            },
        },
        worker_kwargs={
            "control_thread_shutdown_timeout": 0.05,
        },
    )
    _observe_control_failure_commits(
        worker,
        {"report_state": report_committed},
    )

    class LateFailureHandler(logging.Handler):
        def emit(self, record):
            if "connector_worker_late_control_ipc_failed" in record.getMessage():
                late_failure_logged.set()

    handler = LateFailureHandler()
    logger = logging.getLogger("backend.channels.connector_worker")
    logger.addHandler(handler)
    try:
        run_task = asyncio.create_task(worker.run())
        await _wait_thread_event(report_committed)
        code = await asyncio.wait_for(run_task, timeout=2.0)

        assert code is ConnectorWorkerExitCode.IPC_UNAVAILABLE
        assert "control_threads_pending=1" in caplog.text
        assert "control_thread_drain=timeout_unconfirmed" in caplog.text
        assert worker._pending_control_failures == {}
        assert len(worker._inflight_control_calls) == 1
        pending = next(iter(worker._inflight_control_calls.values()))
        assert pending.timeout_unconfirmed is True

        allow_wait_failure.set()
        await _wait_thread_event(late_failure_logged)

        assert "connector_worker_late_control_ipc_failed" in caplog.text
        assert "operation=wait_for_stop error_kind=unavailable" in caplog.text
        assert "SENSITIVE_LATE_WAIT" not in caplog.text
        assert worker._inflight_control_calls == {}
        assert worker._pending_control_failures == {}
        assert worker.first_control_failure is not None
        assert worker.first_control_failure.operation == "report_state"
        assert control_state.failure_code == "ipc_unavailable"
    finally:
        allow_wait_failure.set()
        logger.removeHandler(handler)


@pytest.mark.asyncio
async def test_control_thread_submit_failure_is_unexpected_and_cleans_registration(
    caplog,
):
    caplog.set_level(
        logging.WARNING,
        logger="backend.channels.connector_worker",
    )
    allow_running = asyncio.Event()
    allow_running.set()
    runtime = FakeRuntime(allow_running=allow_running)
    worker, control_state, _transport, _runtime = _worker_harness(runtime)
    submit = worker._submit_control_call

    def failing_submit(loop, registration, action):
        if (
            registration.operation == "report_state"
            and registration.connector_state == "RUNNING"
        ):
            raise RuntimeError("SENSITIVE_SUBMIT_FAILURE")
        return submit(loop, registration, action)

    worker._submit_control_call = failing_submit

    code = await asyncio.wait_for(worker.run(), timeout=1.0)

    assert code is ConnectorWorkerExitCode.IPC_UNAVAILABLE
    assert worker.first_control_failure is not None
    assert worker.first_control_failure.operation == "report_state"
    assert worker.first_control_failure.kind.value == "unexpected"
    assert worker._inflight_control_calls == {}
    assert worker._pending_control_failures == {}
    assert "control_thread_drain=complete" in caplog.text
    assert "SENSITIVE_SUBMIT_FAILURE" not in caplog.text
    assert control_state.failure_code == "ipc_unavailable"


def test_control_failure_timestamp_tie_uses_fixed_operation_order():
    def failure(operation, timestamp):
        return ConnectorControlFailure(
            operation=operation,
            kind=ConnectorControlFailureKind.UNAVAILABLE,
            protocol_code=None,
            phase="runtime",
            connector_state="RUNNING",
            occurred_at_ns=timestamp,
        )

    report_failure = failure("report_state", 100)
    wait_failure = failure("wait_for_stop", 100)
    worker, _control_state, _transport, _runtime = _worker_harness(
        FakeRuntime()
    )
    worker._consider_control_failure(wait_failure)
    worker._consider_control_failure(report_failure)
    assert worker.first_control_failure == report_failure

    reverse_worker, _control_state, _transport, _runtime = _worker_harness(
        FakeRuntime()
    )
    reverse_worker._consider_control_failure(report_failure)
    reverse_worker._consider_control_failure(wait_failure)
    assert reverse_worker.first_control_failure == report_failure


def test_later_control_failure_cannot_replace_earlier_timestamp():
    def failure(operation, timestamp):
        return ConnectorControlFailure(
            operation=operation,
            kind=ConnectorControlFailureKind.UNAVAILABLE,
            protocol_code=None,
            phase="runtime",
            connector_state="RUNNING",
            occurred_at_ns=timestamp,
        )

    worker, _control_state, _transport, _runtime = _worker_harness(
        FakeRuntime()
    )
    first = failure("wait_for_stop", 200)
    later = failure("report_state", 300)
    earlier_late_return = failure("report_state", 100)

    worker._consider_control_failure(first)
    worker._consider_control_failure(later)
    assert worker.first_control_failure == first

    worker._consider_control_failure(earlier_late_return)
    assert worker.first_control_failure == earlier_late_return


@pytest.mark.asyncio
async def test_unknown_rejected_protocol_code_is_sanitized(caplog):
    caplog.set_level(
        logging.WARNING,
        logger="backend.channels.connector_worker",
    )
    error = ConnectorControlRejected("internal_error")
    error.code = "SENSITIVE_UNKNOWN_PROTOCOL_CODE"
    allow_running = asyncio.Event()
    allow_running.set()
    runtime = FakeRuntime(allow_running=allow_running)
    worker, _control_state, _transport, _runtime = _worker_harness(
        runtime,
        transport_type=FailureInjectingTransport,
        transport_kwargs={
            "failures": {"report_state:RUNNING": error},
        },
    )

    code = await asyncio.wait_for(worker.run(), timeout=1.0)

    assert code is ConnectorWorkerExitCode.IPC_UNAVAILABLE
    assert worker.first_control_failure is not None
    assert worker.first_control_failure.kind.value == "rejected"
    assert worker.first_control_failure.protocol_code == "internal_error"
    assert "protocol_code=internal_error" in caplog.text
    assert "SENSITIVE_UNKNOWN_PROTOCOL_CODE" not in caplog.text


@pytest.mark.asyncio
async def test_runtime_exception_is_reported_without_raw_text_or_secret(
    capsys,
):
    marker = "SENSITIVE_SECRET_AND_RAW_EXCEPTION"
    allow_running = asyncio.Event()
    allow_running.set()
    runtime = FakeRuntime(
        allow_running=allow_running,
        run_error=RuntimeError(marker),
    )
    worker, control_state, transport, _runtime = _worker_harness(runtime)

    run_task = asyncio.create_task(worker.run())
    await asyncio.wait_for(runtime.running.wait(), timeout=1.0)
    worker.request_stop()
    code = await asyncio.wait_for(run_task, timeout=1.0)

    captured = capsys.readouterr()
    assert code is ConnectorWorkerExitCode.RUNTIME_FAILED
    assert worker.test_lease.close_calls == 1
    assert control_state.failure_code == "runtime_failed"
    assert marker not in json.dumps(transport.messages)
    assert marker not in captured.out
    assert marker not in captured.err


@pytest.mark.asyncio
async def test_signal_stop_is_shared_with_active_runtime():
    allow_running = asyncio.Event()
    allow_running.set()
    cleanup_release = asyncio.Event()
    runtime = FakeRuntime(
        allow_running=allow_running,
        cleanup_release=cleanup_release,
    )
    worker, _control_state, _transport, _runtime = _worker_harness(runtime)
    run_task = asyncio.create_task(worker.run())
    await asyncio.wait_for(runtime.running.wait(), timeout=1.0)

    worker.request_stop()
    await asyncio.wait_for(runtime.cleanup_entered.wait(), timeout=1.0)
    cleanup_release.set()

    assert await asyncio.wait_for(run_task, timeout=1.0) is ConnectorWorkerExitCode.STOPPED
    assert worker.test_lease.close_calls == 1


@pytest.mark.asyncio
async def test_worker_acquires_lease_after_register_and_before_runtime():
    events = []
    holder = {}
    runtime = FakeRuntime(
        immediate_failure=ConnectorFailureCode.RUNTIME_FAILED
    )
    created_leases = []

    def lease_factory(cid, worker_generation):
        events.append(
            ("lease", cid, worker_generation, holder["state"].registered)
        )
        lease = FakeLease(cid, worker_generation)
        created_leases.append(lease)
        return lease

    def runtime_factory():
        events.append(("runtime", holder["state"].registered))
        return runtime

    worker, control_state, _transport, _runtime = _worker_harness(
        runtime,
        worker_lease_factory=lease_factory,
        runtime_factory=runtime_factory,
    )
    holder["state"] = control_state

    code = await worker.run()
    worker.test_lease = created_leases[0]

    assert code is ConnectorWorkerExitCode.RUNTIME_FAILED
    assert events == [
        (
            "lease",
            worker.config.connector_id,
            worker.config.worker_generation,
            True,
        ),
        ("runtime", True),
    ]
    assert created_leases[0].connector_id == worker.config.connector_id
    assert created_leases[0].generation == worker.config.worker_generation
    assert created_leases[0].close_calls == 1


@pytest.mark.asyncio
async def test_worker_lease_conflict_stops_before_runtime_factory():
    connector_id = uuid4()
    generation = uuid4()
    runtime_calls = []

    def conflict_factory(_connector_id, _generation):
        raise WindowsNamedLeaseError(
            LeaseErrorCode.LEASE_ALREADY_EXISTS,
            cleanup_confirmed=True,
        )

    worker, control_state, _transport, _runtime = _worker_harness(
        FakeRuntime(),
        worker_lease_factory=conflict_factory,
        runtime_factory=lambda: runtime_calls.append(True),
    )

    code = await worker.run()

    assert code is ConnectorWorkerExitCode.WORKER_INSTANCE_CONFLICT
    assert runtime_calls == []
    assert control_state.reported_state == "FAILED"
    assert control_state.failure_code == "worker_instance_conflict"
    assert worker._uncertain_worker_lease is None


@pytest.mark.asyncio
async def test_worker_other_lease_acquisition_failure_is_not_conflict():
    runtime_calls = []

    def failed_factory(_connector_id, _generation):
        raise WindowsNamedLeaseError(
            LeaseErrorCode.LEASE_OBJECT_TYPE_CONFLICT,
            cleanup_confirmed=True,
        )

    worker, control_state, _transport, _runtime = _worker_harness(
        FakeRuntime(),
        worker_lease_factory=failed_factory,
        runtime_factory=lambda: runtime_calls.append(True),
    )

    code = await worker.run()

    assert code is ConnectorWorkerExitCode.LEASE_ACQUISITION_FAILED
    assert runtime_calls == []
    assert control_state.failure_code == (
        "worker_lease_acquisition_failed"
    )


@pytest.mark.asyncio
async def test_worker_runtime_factory_failure_still_closes_lease(caplog):
    caplog.set_level(
        logging.WARNING,
        logger="backend.channels.connector_worker",
    )
    lease = FakeLease(uuid4(), uuid4())

    def runtime_factory():
        raise ConnectorWorkerFailure(
            ConnectorFailureCode.SDK_UNAVAILABLE
        )

    worker, control_state, _transport, _runtime = _worker_harness(
        FakeRuntime(),
        worker_lease_factory=lambda _cid, _generation: lease,
        runtime_factory=runtime_factory,
    )
    worker.test_lease = lease

    code = await worker.run()

    assert code is ConnectorWorkerExitCode.STARTUP_FAILED
    assert lease.close_calls == 1
    assert control_state.failure_code == "sdk_unavailable"
    assert "connector_worker_initialization_failed" in caplog.text
    assert "code=sdk_unavailable" in caplog.text


@pytest.mark.asyncio
async def test_worker_lease_release_failure_never_reports_stopped():
    lease = FakeLease(
        uuid4(),
        uuid4(),
        close_results=[False],
    )
    allow_running = asyncio.Event()
    allow_running.set()
    runtime = FakeRuntime(allow_running=allow_running)
    worker, control_state, transport, _runtime = _worker_harness(
        runtime,
        worker_lease_factory=lambda _cid, _generation: lease,
    )
    worker.test_lease = lease

    run_task = asyncio.create_task(worker.run())
    await asyncio.wait_for(runtime.running.wait(), timeout=1.0)
    worker.request_stop()
    code = await asyncio.wait_for(run_task, timeout=1.0)

    assert code is ConnectorWorkerExitCode.LEASE_RELEASE_FAILED
    assert lease.close_calls == 1
    assert control_state.failure_code == "worker_lease_release_failed"
    assert worker._uncertain_worker_lease is lease
    reported_states = [
        message["payload"]["state"]
        for message in transport.messages
        if message["message_type"] == "report_state"
    ]
    assert "STOPPED" not in reported_states


@pytest.mark.asyncio
async def test_worker_cancellation_finishes_runtime_before_lease_release():
    lease = FakeLease(uuid4(), uuid4())
    allow_running = asyncio.Event()
    allow_running.set()
    cleanup_release = asyncio.Event()
    runtime = FakeRuntime(
        allow_running=allow_running,
        cleanup_release=cleanup_release,
    )
    worker, _control_state, _transport, _runtime = _worker_harness(
        runtime,
        worker_lease_factory=lambda _cid, _generation: lease,
    )
    worker.test_lease = lease
    run_task = asyncio.create_task(worker.run())
    await asyncio.wait_for(runtime.running.wait(), timeout=1.0)

    run_task.cancel()
    await asyncio.wait_for(runtime.cleanup_entered.wait(), timeout=1.0)
    assert run_task.done() is False
    assert lease.close_calls == 0
    cleanup_release.set()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(run_task, timeout=1.0)

    assert lease.close_calls == 1


@pytest.mark.asyncio
async def test_repeated_cancellation_cannot_release_lease_early():
    lease = FakeLease(uuid4(), uuid4())
    allow_running = asyncio.Event()
    allow_running.set()
    cleanup_release = asyncio.Event()
    runtime = FakeRuntime(
        allow_running=allow_running,
        cleanup_release=cleanup_release,
    )
    worker, _control_state, _transport, _runtime = _worker_harness(
        runtime,
        worker_lease_factory=lambda _cid, _generation: lease,
    )
    worker.test_lease = lease
    run_task = asyncio.create_task(worker.run())
    await asyncio.wait_for(runtime.running.wait(), timeout=1.0)

    run_task.cancel()
    await asyncio.wait_for(runtime.cleanup_entered.wait(), timeout=1.0)
    for _ in range(3):
        assert run_task.cancel() is True
        await asyncio.sleep(0)
        assert run_task.done() is False
        assert lease.close_calls == 0
        assert runtime.state is ConnectorState.STOPPING

    cleanup_release.set()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(run_task, timeout=1.0)

    assert runtime.state is ConnectorState.STOPPED
    assert lease.close_calls == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "stop_error",
    [
        RuntimeError("stop failed"),
        SystemExit("stop failed"),
    ],
)
async def test_runtime_stop_signal_failure_during_cleanup_holds_lease(
    stop_error,
):
    lease = FakeLease(uuid4(), uuid4())
    allow_running = asyncio.Event()
    allow_running.set()
    cleanup_release = asyncio.Event()
    runtime = FakeRuntime(
        allow_running=allow_running,
        cleanup_release=cleanup_release,
    )
    original_request_stop = runtime.request_stop

    def request_stop_then_fail():
        original_request_stop()
        raise stop_error

    runtime.request_stop = request_stop_then_fail
    worker, _control_state, _transport, _runtime = _worker_harness(
        runtime,
        worker_lease_factory=lambda _cid, _generation: lease,
    )
    worker.test_lease = lease
    run_task = asyncio.create_task(worker.run())
    await asyncio.wait_for(runtime.running.wait(), timeout=1.0)

    run_task.cancel()
    await asyncio.wait_for(runtime.cleanup_entered.wait(), timeout=1.0)
    for _ in range(2):
        run_task.cancel()
        await asyncio.sleep(0)
        assert run_task.done() is False
        assert lease.close_calls == 0
        assert runtime.state is ConnectorState.STOPPING

    cleanup_release.set()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(run_task, timeout=1.0)

    assert runtime.state is ConnectorState.STOPPED
    assert lease.close_calls == 1


@pytest.mark.asyncio
async def test_control_task_abort_stops_runtime_before_lease_release():
    lease = FakeLease(uuid4(), uuid4())
    allow_running = asyncio.Event()
    allow_running.set()
    cleanup_release = asyncio.Event()
    runtime = FakeRuntime(
        allow_running=allow_running,
        cleanup_release=cleanup_release,
    )
    worker, _control_state, _transport, _runtime = _worker_harness(
        runtime,
        transport_type=AbortingControlTransport,
        worker_lease_factory=lambda _cid, _generation: lease,
    )
    worker.test_lease = lease
    run_task = asyncio.create_task(worker.run())
    await asyncio.wait_for(runtime.running.wait(), timeout=1.0)
    await asyncio.wait_for(runtime.cleanup_entered.wait(), timeout=1.0)

    assert run_task.done() is False
    assert runtime.state is ConnectorState.STOPPING
    assert lease.close_calls == 0
    cleanup_release.set()
    with pytest.raises(ControlLoopAbort):
        await asyncio.wait_for(run_task, timeout=1.0)

    assert runtime.state is ConnectorState.STOPPED
    assert lease.close_calls == 1


@pytest.mark.asyncio
async def test_worker_lease_close_base_exception_propagates_once():
    class LeaseCloseAbort(BaseException):
        pass

    lease = FakeLease(
        uuid4(),
        uuid4(),
        close_results=[LeaseCloseAbort()],
    )
    runtime = FakeRuntime(
        immediate_failure=ConnectorFailureCode.RUNTIME_FAILED
    )
    worker, _control_state, _transport, _runtime = _worker_harness(
        runtime,
        worker_lease_factory=lambda _cid, _generation: lease,
    )
    worker.test_lease = lease

    with pytest.raises(LeaseCloseAbort):
        await worker.run()

    assert lease.close_calls == 1
    assert worker._uncertain_worker_lease is lease


def test_cli_parser_accepts_only_connector_generation_and_pipe():
    connector_id = uuid4()
    generation = uuid4()
    parser = build_argument_parser()
    option_strings = {
        option
        for action in parser._actions
        for option in action.option_strings
    }
    assert option_strings == {
        "-h",
        "--help",
        "--connector-id",
        "--worker-generation",
        "--control-pipe",
    }

    config = parse_worker_config(
        [
            "--connector-id",
            str(connector_id),
            "--worker-generation",
            str(generation),
            "--control-pipe",
            "RemoteAgent.Connector.worker-1",
        ]
    )
    assert config == ConnectorWorkerConfig(
        connector_id=connector_id,
        worker_generation=generation,
        control_pipe_name="RemoteAgent.Connector.worker-1",
    )
    assert "secret" not in repr(config).lower()

    with pytest.raises(SystemExit) as error:
        parse_worker_config(
            [
                "--connector-id",
                str(connector_id),
                "--worker-generation",
                str(generation),
                "--control-pipe",
                "bad/pipe",
            ]
        )
    assert error.value.code == 2


class TrackingCredentialStore:
    def __init__(self):
        self.get_calls = 0

    def get(self, _target):
        self.get_calls += 1
        raise CredentialNotFoundError("unused")

    def set(self, _target, _secret):
        raise AssertionError("must not write credentials")

    def delete(self, _target):
        raise AssertionError("must not delete credentials")

    def exists(self, _target):
        return False


def test_runtime_builder_injects_fake_sdk_and_credentials_without_reading_secret(
    caplog,
):
    engine = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    connector_id = uuid4()
    with factory() as db:
        connector = ChannelConnector(
            id=connector_id,
            channel_type="wecom",
            enabled=True,
            bot_id="connector-worker-bot",
            secret_target=get_channel_secret_target(connector_id),
        )
        db.add(connector)
        db.commit()

    store = TrackingCredentialStore()

    def sdk_loader():
        return (object, object)

    runtime = build_connector_runtime(
        connector_id,
        worker_generation=uuid4(),
        session_factory=factory,
        settings=Settings(),
        credential_store=store,
        sdk_loader=sdk_loader,
    )
    assert store.get_calls == 0
    assert runtime._inbox_runner._task_intent_interpreter is None

    callbacks = GenerationCallbacks(
        generation=1,
        staging=InboundStagingQueue(),
        _request_reset=lambda _code: None,
    )
    client_factory = runtime._factory_builder(callbacks)
    assert client_factory._credential_store is store
    assert client_factory._sdk_loader is sdk_loader
    assert store.get_calls == 0
    assert callable(client_factory._logger_sink)
    caplog.set_level(
        logging.INFO,
        logger="backend.channels.connector_worker",
    )
    safe_logger = SafeSdkLogger(client_factory._logger_sink)
    safe_logger.warn(
        "Authentication failed "
        "secret=synthetic-wecom-secret raw-frame=do-not-log"
    )
    safe_logger.info("arbitrary SDK message token=synthetic-token")
    client_factory._logger_sink(
        "raw-frame secret=synthetic-direct-secret"
    )
    assert "connector_wecom_sdk_event" in caplog.text
    assert "event=authentication_failure" in caplog.text
    assert "synthetic-wecom-secret" not in caplog.text
    assert "raw-frame=do-not-log" not in caplog.text
    assert "synthetic-token" not in caplog.text
    assert "synthetic-direct-secret" not in caplog.text

    class Sender:
        is_connected = True
        requires_reset = False

        async def send_markdown(self, _userid, _safe_text):
            return SendReceipt(success=True)

    handle = WeComClientHandle(
        connector_id=connector_id,
        client=type("Client", (), {"is_connected": True})(),
    )
    runner = runtime._outbox_runner_builder(1, handle, Sender())
    assert isinstance(runner, OutboxRunner)
    engine.dispose()


def test_runtime_builder_injects_deepseek_interpreter_without_reading_secret():
    engine = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    connector_id = uuid4()
    with factory() as db:
        db.add(
            ChannelConnector(
                id=connector_id,
                channel_type="wecom",
                enabled=True,
                bot_id="connector-worker-bot",
                secret_target=get_channel_secret_target(connector_id),
            )
        )
        db.commit()

    store = TrackingCredentialStore()
    runtime = build_connector_runtime(
        connector_id,
        worker_generation=uuid4(),
        session_factory=factory,
        settings=Settings(
            deepseek_task_intent_enabled=True,
            deepseek_task_intent_timeout_seconds=12.5,
            deepseek_task_intent_max_output_tokens=768,
            codex_deepseek_model="deepseek-flash",
            codex_proxy_url="http://127.0.0.1:7897",
            codex_no_proxy="localhost,api.deepseek.com",
        ),
        credential_store=store,
        sdk_loader=lambda: (object, object),
    )

    interpreter = runtime._inbox_runner._task_intent_interpreter
    assert isinstance(interpreter, DeepSeekTaskIntentInterpreter)
    assert store.get_calls == 0
    engine.dispose()


def test_runtime_builder_logs_fixed_inbound_events_without_message_content(
    caplog,
    monkeypatch,
):
    engine = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    connector_id = uuid4()
    worker_generation = uuid4()
    connector_bot_id = "connector-worker-bot"
    with factory() as db:
        db.add(
            ChannelConnector(
                id=connector_id,
                channel_type="wecom",
                enabled=True,
                bot_id=connector_bot_id,
                secret_target=get_channel_secret_target(connector_id),
            )
        )
        db.commit()

    runtime = build_connector_runtime(
        connector_id,
        worker_generation=worker_generation,
        session_factory=factory,
        settings=Settings(),
        credential_store=TrackingCredentialStore(),
        sdk_loader=lambda: (object, object),
    )
    callbacks = GenerationCallbacks(
        generation=1,
        staging=InboundStagingQueue(),
        _request_reset=lambda _code: None,
    )
    client_factory = runtime._factory_builder(callbacks)

    class Client:
        is_connected = True

        def __init__(self):
            self.handlers = {}

        def on(self, event_name, callback):
            self.handlers.setdefault(event_name, []).append(callback)

        def emit(self, event_name, *args):
            for callback in self.handlers.get(event_name, []):
                callback(*args)

    def frame(message_id: str, content: str):
        return {
            "cmd": "aibot_msg_callback",
            "headers": {"req_id": f"req-{message_id}"},
            "body": {
                "msgid": message_id,
                "aibotid": connector_bot_id,
                "chattype": "single",
                "from": {"userid": "ZhangKun"},
                "msgtype": "text",
                "text": {"content": content},
            },
        }

    client = Client()
    client_factory._client_configure(client)
    assert len(client.handlers["message.text"]) == 2
    message_marker = "SYNTHETIC_PRIVATE_MESSAGE_BODY"
    inbox = runtime._inbox_runner
    assert inbox._task_intent_interpreter is None
    token = inbox.activate_connection(
        WeComClientHandle(connector_id=connector_id, client=client)
    )

    caplog.set_level(
        logging.INFO,
        logger="backend.channels.connector_worker",
    )
    client.emit(
        "message.text",
        frame("platform-message-1", message_marker),
    )
    rejected = inbox.submit_frame(
        token,
        frame("platform-message-2", f"/unknown {message_marker}"),
    )
    assert rejected.accepted is False
    assert rejected.code == "invalid_command"

    accepted = inbox.submit_frame(
        token,
        frame("platform-message-3", f"/status {uuid4()}"),
    )
    assert accepted.accepted is True

    event_sink = inbox._event_sink
    assert callable(event_sink)
    for code in (
        "inbound_unauthorized",
        "database_busy",
        "internal_error",
        "unsupported_chat_type",
    ):
        event_sink(code)
    event_sink("synthetic_unknown_event_marker")

    for event_name in (
        "inbound_text_frame_received",
        "invalid_command",
        "inbound_command_accepted",
        "inbound_unauthorized",
        "database_busy",
        "internal_error",
        "unsupported_chat_type",
    ):
        assert f"event={event_name}" in caplog.text
    assert caplog.text.count("event=inbound_text_frame_received") == 1
    assert caplog.text.count("event=invalid_command") == 1
    assert caplog.text.count("event=inbound_command_accepted") == 1
    assert f"connector_id={connector_id}" in caplog.text
    assert f"worker_generation={worker_generation}" in caplog.text
    assert "pid=" in caplog.text
    assert message_marker not in caplog.text
    assert "synthetic_unknown_event_marker" not in caplog.text

    import backend.channels.connector_worker as worker_module

    def fail_log(*_args, **_kwargs):
        raise OSError("synthetic-log-failure")

    monkeypatch.setattr(worker_module.logger, "info", fail_log)
    assert inbox.submit_frame(
        token,
        frame("platform-message-4", f"/unknown {message_marker}"),
    ).code == "invalid_command"
    client.emit(
        "message.text",
        frame("platform-message-5", message_marker),
    )
    event_sink("database_busy")
    engine.dispose()


def test_runtime_builder_reports_disabled_connector_with_fixed_code():
    engine = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    connector_id = uuid4()
    with factory() as db:
        db.add(
            ChannelConnector(
                id=connector_id,
                channel_type="wecom",
                enabled=False,
                bot_id="disabled-connector-bot",
                secret_target=get_channel_secret_target(connector_id),
            )
        )
        db.commit()

    with pytest.raises(ConnectorWorkerFailure) as error:
        build_connector_runtime(
            connector_id,
            worker_generation=uuid4(),
            session_factory=factory,
            settings=Settings(),
        )
    assert error.value.error_code == "connector_disabled"
    engine.dispose()


@pytest.mark.parametrize(
    ("setup_code", "expected_code"),
    [
        ("credential_missing", "credential_unavailable"),
        ("credential_store_unavailable", "credential_unavailable"),
        ("sdk_unavailable", "sdk_unavailable"),
        ("authentication_failed", "authentication_failed"),
        ("client_cleanup_timeout", "client_cleanup_timeout"),
    ],
)
def test_runtime_setup_errors_map_to_fixed_failure_codes(
    setup_code,
    expected_code,
):
    runtime = SimpleNamespace(
        failure_code=None,
        _current_generation=SimpleNamespace(
            internal_error=WeComClientSetupError(
                setup_code,
                retryable=False,
            ),
            cleanup_failure_stage=None,
        ),
    )
    assert (
        _runtime_failure_code(runtime, ConnectorState.FAILED).value
        == expected_code
    )


@pytest.mark.asyncio
async def test_worker_does_not_connect_when_process_identity_is_unavailable(
    monkeypatch,
):
    import backend.channels.connector_worker as worker_module

    class UnusedControl:
        def register(self):
            raise AssertionError("must not register without process identity")

    monkeypatch.setattr(
        worker_module,
        "process_started_at",
        lambda _pid: None,
    )
    worker = ConnectorWorker(
        ConnectorWorkerConfig(
            connector_id=uuid4(),
            worker_generation=uuid4(),
            control_pipe_name="connector-worker-test",
        ),
        runtime_factory=lambda: FakeRuntime(),
        control=UnusedControl(),
        process_id=4242,
        process_started_at=None,
    )

    code = await worker.run()

    assert code is ConnectorWorkerExitCode.PROCESS_IDENTITY_UNAVAILABLE
