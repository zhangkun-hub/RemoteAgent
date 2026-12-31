"""Connector Worker skeleton with injectable runtime, control, and SDK."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from enum import IntEnum, StrEnum
import logging
import math
import os
import re
import threading
import time
from typing import Any, Protocol
from uuid import UUID

from backend.channels.connector import ConnectorRuntime, ConnectorState
from backend.channels.connector_control import (
    ConnectorControlClient,
    ConnectorControlRejected,
    ConnectorControlUnavailable,
    ConnectorExpectedIdentity,
    ConnectorFailureCode,
    ConnectorProtocolCode,
    ConnectorReportedState,
    FAILURE_CODES,
    PROTOCOL_CODES,
    REPORTED_STATES,
)
from backend.channels.deepseek_task_intent import DeepSeekTaskIntentInterpreter
from backend.channels.deepseek_chat import DeepSeekChatAdapter
from backend.channels.inbox_runner import InboxRunner
from backend.channels.outbox_consumer import ChannelOutboxConsumer
from backend.channels.outbox_runner import OutboxRunner
from backend.channels.safe_logger import SAFE_LOG_EVENTS
from backend.channels.task_event_scanner import ChannelTaskEventScanner
from backend.channels.task_intent import TaskSubmissionFailureCode
from backend.channels.wecom_client import (
    WeComClientFactory,
    WeComClientSetupError,
)
from backend.process.identity import process_started_at
from backend.process.windows_mutex import (
    LeaseErrorCode,
    WindowsNamedLeaseError,
    acquire_worker_lease,
)
from backend.security.credential_store import CredentialStore
from backend.settings import Settings
from backend.storage.models import ChannelConnector


logger = logging.getLogger(__name__)
_PIPE_NAME = re.compile(r"[A-Za-z0-9._-]{1,200}")
_INBOX_RESULT_EVENTS = {
    "accepted": "inbound_command_accepted",
    "invalid_command": "invalid_command",
    "inbound_unauthorized": "inbound_unauthorized",
    "database_busy": "database_busy",
    "internal_error": "internal_error",
    "worker_unavailable": "worker_unavailable",
    "message_identifier_conflict": "message_identifier_conflict",
    "inbound_conflict": "inbound_conflict",
    "connector_unavailable": "connector_unavailable",
    "invalid_frame": "invalid_frame",
    "unsupported_command": "unsupported_command",
    "unsupported_message_type": "unsupported_message_type",
    "unsupported_chat_type": "unsupported_chat_type",
    "bot_mismatch": "bot_mismatch",
    "invalid_message_id": "invalid_message_id",
    "invalid_sender": "invalid_sender",
    "invalid_text": "invalid_text",
    "queue_full": "queue_full",
    "stale_connection": "stale_connection",
    "connection_unavailable": "connection_unavailable",
    **{
        code.value: code.value
        for code in TaskSubmissionFailureCode
    },
}
_INBOX_EVENT_NAMES = frozenset(
    {
        "inbound_text_frame_received",
        *_INBOX_RESULT_EVENTS.values(),
    }
)


class ConnectorWorkerExitCode(IntEnum):
    STOPPED = 0
    INVALID_ARGUMENTS = 2
    REGISTRATION_REJECTED = 10
    STARTUP_FAILED = 20
    RUNTIME_FAILED = 21
    IPC_UNAVAILABLE = 22
    PROCESS_IDENTITY_UNAVAILABLE = 23
    CLEANUP_FAILED = 24
    INTERNAL_ERROR = 25
    WORKER_INSTANCE_CONFLICT = 26
    LEASE_ACQUISITION_FAILED = 27
    LEASE_RELEASE_FAILED = 28


class ConnectorWorkerFailure(Exception):
    """Fixed-code Worker failure without retaining the original exception."""

    def __init__(self, error_code: ConnectorFailureCode | str):
        code = (
            error_code.value
            if isinstance(error_code, ConnectorFailureCode)
            else str(error_code)
        )
        if code not in FAILURE_CODES:
            code = ConnectorFailureCode.RUNTIME_FAILED.value
        self.error_code = code
        super().__init__(code)


class ConnectorControlFailureKind(StrEnum):
    UNAVAILABLE = "unavailable"
    REJECTED = "rejected"
    UNEXPECTED = "unexpected"


@dataclass(frozen=True, slots=True)
class ConnectorControlFailure:
    operation: str
    kind: ConnectorControlFailureKind
    protocol_code: str | None
    phase: str
    connector_state: str | None
    occurred_at_ns: int
    transport_code: str | None = None
    winerror: int | None = None


@dataclass(frozen=True, slots=True, repr=False)
class _ControlCallResult:
    value: Any | None = None
    failure: ConnectorControlFailure | None = None
    # Retained only to re-raise an unexpected registration failure.
    propagate_error: Exception | None = None


@dataclass(slots=True)
class _InFlightControlCall:
    token: int
    operation: str
    phase: str
    connector_state: str | None
    done: threading.Event = field(default_factory=threading.Event)
    completed: bool = False
    timeout_unconfirmed: bool = False


@dataclass(frozen=True, slots=True)
class _ControlThreadDrainStatus:
    expected: int = 0
    completed: int = 0
    pending: int = 0
    state: str = "complete"


_DEFAULT_CONTROL_THREAD_SHUTDOWN_TIMEOUT_SECONDS = 3.0


_CONTROL_OPERATION_PRIORITY = {
    "register": 0,
    "report_state": 1,
    "wait_for_stop": 2,
    "report_failure": 3,
    "unknown": 99,
}
_CONTROL_KIND_PRIORITY = {
    ConnectorControlFailureKind.UNAVAILABLE: 0,
    ConnectorControlFailureKind.REJECTED: 1,
    ConnectorControlFailureKind.UNEXPECTED: 2,
}
_CONTROL_PHASES = frozenset(
    {
        "starting",
        "registering",
        "acquiring_lease",
        "runtime",
        "finalizing",
    }
)


def _control_failure_order_key(
    failure: ConnectorControlFailure,
) -> tuple[int, int, int, str, str, str]:
    return (
        failure.occurred_at_ns,
        _CONTROL_OPERATION_PRIORITY.get(failure.operation, 99),
        _CONTROL_KIND_PRIORITY.get(failure.kind, 99),
        failure.protocol_code or "",
        failure.phase,
        failure.connector_state or "",
    )


@dataclass(frozen=True, slots=True)
class ConnectorWorkerConfig:
    connector_id: UUID
    worker_generation: UUID
    control_pipe_name: str

    def __post_init__(self) -> None:
        if not isinstance(self.connector_id, UUID):
            raise ValueError("connector_id must be a UUID")
        if not isinstance(self.worker_generation, UUID):
            raise ValueError("worker_generation must be a UUID")
        if (
            not isinstance(self.control_pipe_name, str)
            or not _PIPE_NAME.fullmatch(self.control_pipe_name)
        ):
            raise ValueError("Invalid connector control pipe name")


class ConnectorRuntimeLike(Protocol):
    @property
    def state(self) -> Any: ...

    def request_stop(self) -> None: ...

    async def run(self) -> Any: ...


class ConnectorControlPort(Protocol):
    def register(self) -> None: ...

    def report_state(self, state: str) -> None: ...

    def report_failure(self, error_code: str) -> None: ...

    def wait_for_stop(self, *, timeout: float = 1.0) -> str: ...


class ConnectorWorkerLease(Protocol):
    def close_checked(self) -> bool: ...


def _default_worker_lease_factory(
    connector_id: UUID,
    worker_generation: UUID,
) -> ConnectorWorkerLease:
    return acquire_worker_lease(
        connector_id=connector_id,
        worker_generation=worker_generation,
    )


@dataclass(frozen=True, slots=True)
class _WorkerRuntimeOutcome:
    exit_code: ConnectorWorkerExitCode
    failure_code: ConnectorFailureCode | None = None
    report_stopped: bool = False
    connector_state: str | None = None


async def _wait_task_uninterruptibly(
    task: asyncio.Task[Any],
    *,
    on_cancel,
) -> BaseException | None:
    deferred_error: BaseException | None = None
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            if task.done():
                break
            try:
                on_cancel()
            except BaseException as error:
                if deferred_error is None:
                    deferred_error = error
            continue
        except BaseException as error:
            if task.done():
                break
            if deferred_error is None:
                deferred_error = error
            try:
                on_cancel()
            except BaseException as cancel_error:
                if deferred_error is None:
                    deferred_error = cancel_error
            continue
    if task.cancelled():
        try:
            task.result()
        except BaseException as error:
            return error
    try:
        task.result()
    except BaseException as error:
        return deferred_error or error
    return deferred_error


async def _wait_thread_event_uninterruptibly(
    event: threading.Event,
    timeout: float,
) -> bool:
    waiter = asyncio.create_task(asyncio.to_thread(event.wait, timeout))
    _ = await _wait_task_uninterruptibly(
        waiter,
        on_cancel=lambda: None,
    )
    if waiter.cancelled():
        return False
    try:
        return bool(waiter.result())
    except BaseException:
        return False


def _request_runtime_stop_safely(runtime: ConnectorRuntimeLike) -> None:
    try:
        runtime.request_stop()
    except BaseException:
        return


def _enum_value(value: object) -> str | None:
    raw = getattr(value, "value", value)
    return raw if isinstance(raw, str) else None


def _runtime_state(runtime: ConnectorRuntimeLike) -> str | None:
    value = _enum_value(getattr(runtime, "state", None))
    return value if value in REPORTED_STATES else None


def _setup_failure_code(error: WeComClientSetupError) -> ConnectorFailureCode:
    code = error.error_code
    if code == "connector_not_found":
        return ConnectorFailureCode.CONNECTOR_NOT_FOUND
    if code == "connector_disabled":
        return ConnectorFailureCode.CONNECTOR_DISABLED
    if code in {
        "connector_invalid",
        "unsupported_channel_type",
        "configuration_store_unavailable",
    }:
        return ConnectorFailureCode.CONNECTOR_UNAVAILABLE
    if code in {
        "credential_missing",
        "credential_invalid",
        "credential_store_unavailable",
        "credential_target_mismatch",
    }:
        return ConnectorFailureCode.CREDENTIAL_UNAVAILABLE
    if code == "sdk_unavailable":
        return ConnectorFailureCode.SDK_UNAVAILABLE
    if code == "authentication_failed":
        return ConnectorFailureCode.AUTHENTICATION_FAILED
    if code == "authentication_timeout":
        return ConnectorFailureCode.AUTHENTICATION_TIMEOUT
    if code == "connection_failed":
        return ConnectorFailureCode.CONNECTION_FAILED
    if code == "client_cleanup_timeout":
        return ConnectorFailureCode.CLIENT_CLEANUP_TIMEOUT
    return ConnectorFailureCode.RUNTIME_FAILED


def _failure_code_from_exception(
    error: BaseException,
    *,
    default: ConnectorFailureCode = ConnectorFailureCode.RUNTIME_FAILED,
) -> ConnectorFailureCode:
    if isinstance(error, ConnectorWorkerFailure):
        return ConnectorFailureCode(error.error_code)
    if isinstance(error, WeComClientSetupError):
        return _setup_failure_code(error)
    return default


def _runtime_failure_code(
    runtime: ConnectorRuntimeLike,
    result: object,
) -> ConnectorFailureCode:
    explicit = getattr(runtime, "failure_code", None)
    if isinstance(explicit, ConnectorFailureCode):
        return explicit
    if isinstance(explicit, str) and explicit in FAILURE_CODES:
        return ConnectorFailureCode(explicit)

    generation = getattr(runtime, "_current_generation", None)
    stage = getattr(generation, "cleanup_failure_stage", None)
    if isinstance(stage, str):
        if "client_close" in stage:
            return ConnectorFailureCode.CLIENT_CLOSE_TIMEOUT
        if "timeout" in stage or "not_drained" in stage:
            return ConnectorFailureCode.CLEANUP_TIMEOUT
    internal = getattr(generation, "internal_error", None)
    if isinstance(internal, BaseException):
        return _failure_code_from_exception(internal)
    if _enum_value(result) == ConnectorState.FAILED.value:
        return ConnectorFailureCode.RUNTIME_FAILED
    return ConnectorFailureCode.RUNTIME_FAILED


def _exit_code_for_failure(code: str) -> ConnectorWorkerExitCode:
    if code in {
        ConnectorFailureCode.CLEANUP_TIMEOUT.value,
        ConnectorFailureCode.CLIENT_CLEANUP_TIMEOUT.value,
        ConnectorFailureCode.CLIENT_CLOSE_TIMEOUT.value,
    }:
        return ConnectorWorkerExitCode.CLEANUP_FAILED
    return ConnectorWorkerExitCode.RUNTIME_FAILED


class ConnectorWorker:
    def __init__(
        self,
        config: ConnectorWorkerConfig,
        *,
        runtime_factory: Callable[[], ConnectorRuntimeLike],
        control: ConnectorControlPort | None = None,
        worker_lease_factory: Callable[
            [UUID, UUID],
            ConnectorWorkerLease,
        ] = _default_worker_lease_factory,
        process_id: int | None = None,
        process_started_at: datetime | None = None,
        status_interval: float = 0.05,
        control_wait_timeout: float = 0.25,
        control_thread_shutdown_timeout: float = (
            _DEFAULT_CONTROL_THREAD_SHUTDOWN_TIMEOUT_SECONDS
        ),
    ) -> None:
        if not isinstance(config, ConnectorWorkerConfig):
            raise TypeError("config must be ConnectorWorkerConfig")
        if not callable(runtime_factory):
            raise ValueError("runtime_factory must be callable")
        if not callable(worker_lease_factory):
            raise ValueError("worker_lease_factory must be callable")
        for name, value in (
            ("status_interval", status_interval),
            ("control_wait_timeout", control_wait_timeout),
            (
                "control_thread_shutdown_timeout",
                control_thread_shutdown_timeout,
            ),
        ):
            if (
                isinstance(value, bool)
                or not isinstance(value, (int, float))
                or not math.isfinite(float(value))
                or float(value) <= 0
            ):
                raise ValueError(f"{name} must be positive")
        self.config = config
        self._runtime_factory = runtime_factory
        self._control = control
        self._worker_lease_factory = worker_lease_factory
        self.process_id = os.getpid() if process_id is None else process_id
        if (
            isinstance(self.process_id, bool)
            or not isinstance(self.process_id, int)
            or self.process_id <= 0
        ):
            raise ValueError("process_id must be a positive integer")
        self.process_started_at = process_started_at
        self._status_interval = float(status_interval)
        self._control_wait_timeout = float(control_wait_timeout)
        self._control_thread_shutdown_timeout = float(
            control_thread_shutdown_timeout
        )
        self._runtime_lock = threading.Lock()
        self._runtime: ConnectorRuntimeLike | None = None
        self._stop_requested = threading.Event()
        self._started = False
        self._ipc_failure = False
        self._phase = "starting"
        self._control_call_sequence = 0
        self._control_failure_lock = threading.Lock()
        self._pending_control_failures: dict[
            int,
            ConnectorControlFailure,
        ] = {}
        self._inflight_control_calls: dict[
            int,
            _InFlightControlCall,
        ] = {}
        self._last_control_thread_drain = _ControlThreadDrainStatus()
        self._first_control_failure: ConnectorControlFailure | None = None
        self._uncertain_worker_lease: Any | None = None

    @property
    def first_control_failure(self) -> ConnectorControlFailure | None:
        return self._first_control_failure

    def request_stop(self) -> None:
        self._stop_requested.set()
        with self._runtime_lock:
            runtime = self._runtime
        if runtime is not None:
            runtime.request_stop()

    def _expected_identity(self) -> ConnectorExpectedIdentity | None:
        if self.process_started_at is None:
            self.process_started_at = process_started_at(self.process_id)
        if self.process_started_at is None:
            return None
        return ConnectorExpectedIdentity(
            connector_id=self.config.connector_id,
            worker_generation=self.config.worker_generation,
            process_id=self.process_id,
            process_started_at=self.process_started_at,
        )

    @staticmethod
    def _build_control_failure(
        operation: str,
        error: Exception,
        occurred_at_ns: int,
        phase: str,
        connector_state: str | None,
    ) -> ConnectorControlFailure:
        if operation not in _CONTROL_OPERATION_PRIORITY:
            operation = "unknown"
        if phase not in _CONTROL_PHASES:
            phase = "unknown"
        if connector_state not in REPORTED_STATES:
            connector_state = None
        protocol_code: str | None = None
        transport_code: str | None = None
        winerror: int | None = None
        if isinstance(error, ConnectorControlUnavailable):
            kind = ConnectorControlFailureKind.UNAVAILABLE
            transport_code = getattr(error, "transport_code", None)
            winerror = getattr(error, "winerror", None)
        elif isinstance(error, ConnectorControlRejected):
            kind = ConnectorControlFailureKind.REJECTED
            protocol_code = error.code
            if protocol_code not in PROTOCOL_CODES:
                protocol_code = ConnectorProtocolCode.INTERNAL_ERROR.value
        else:
            kind = ConnectorControlFailureKind.UNEXPECTED
        return ConnectorControlFailure(
            operation=operation,
            kind=kind,
            protocol_code=protocol_code,
            phase=phase,
            connector_state=connector_state,
            occurred_at_ns=occurred_at_ns,
            transport_code=transport_code,
            winerror=winerror,
        )

    def _capture_control_call(
        self,
        registration: _InFlightControlCall,
        action: Callable[[], Any],
    ) -> _ControlCallResult:
        token = registration.token
        result: _ControlCallResult | None = None
        try:
            try:
                result = _ControlCallResult(value=action())
            except ConnectorControlUnavailable as error:
                occurred_at_ns = time.monotonic_ns()
                result = self._publish_control_failure(
                    token,
                    self._build_control_failure(
                        registration.operation,
                        error,
                        occurred_at_ns,
                        registration.phase,
                        registration.connector_state,
                    ),
                )
            except ConnectorControlRejected as error:
                occurred_at_ns = time.monotonic_ns()
                result = self._publish_control_failure(
                    token,
                    self._build_control_failure(
                        registration.operation,
                        error,
                        occurred_at_ns,
                        registration.phase,
                        registration.connector_state,
                    ),
                )
            except Exception as error:
                occurred_at_ns = time.monotonic_ns()
                result = self._publish_control_failure(
                    token,
                    self._build_control_failure(
                        registration.operation,
                        error,
                        occurred_at_ns,
                        registration.phase,
                        registration.connector_state,
                    ),
                    propagate_error=error,
                )
            return result
        finally:
            late_completion = False
            late_failure: ConnectorControlFailure | None = None
            with self._control_failure_lock:
                registration.completed = True
                if registration.timeout_unconfirmed:
                    late_completion = True
                    self._inflight_control_calls.pop(token, None)
                    late_failure = self._pending_control_failures.pop(
                        token,
                        None,
                    )
            registration.done.set()
            if late_completion:
                if late_failure is not None:
                    logger.warning(
                        "connector_worker_late_control_ipc_failed "
                        "connector_id=%s worker_generation=%s pid=%s "
                        "operation=%s error_kind=%s protocol_code=%s "
                        "phase=%s connector_state=%s occurred_at_ns=%s "
                        "ipc_transport_code=%s ipc_winerror=%s",
                        self.config.connector_id,
                        self.config.worker_generation,
                        self.process_id,
                        late_failure.operation,
                        late_failure.kind.value,
                        late_failure.protocol_code or "none",
                        late_failure.phase,
                        late_failure.connector_state or "none",
                        late_failure.occurred_at_ns,
                        late_failure.transport_code or "none",
                        (
                            late_failure.winerror
                            if late_failure.winerror is not None
                            else "none"
                        ),
                    )
                logger.info(
                    "connector_worker_late_control_call_completed "
                    "connector_id=%s worker_generation=%s pid=%s token=%s "
                    "operation=%s had_failure=%s",
                    self.config.connector_id,
                    self.config.worker_generation,
                    self.process_id,
                    token,
                    registration.operation,
                    str(result is not None and result.failure is not None).lower(),
                )

    def _publish_control_failure(
        self,
        token: int,
        failure: ConnectorControlFailure,
        *,
        propagate_error: Exception | None = None,
    ) -> _ControlCallResult:
        with self._control_failure_lock:
            self._pending_control_failures[token] = failure
        return _ControlCallResult(
            failure=failure,
            propagate_error=propagate_error,
        )

    def _take_control_failure(
        self,
        token: int,
    ) -> ConnectorControlFailure | None:
        with self._control_failure_lock:
            return self._pending_control_failures.pop(token, None)

    def _drain_pending_control_failures(self) -> None:
        with self._control_failure_lock:
            pending = tuple(self._pending_control_failures.values())
            self._pending_control_failures.clear()
        for failure in pending:
            self._consider_control_failure(failure)

    async def _run_control_call(
        self,
        operation: str,
        action: Callable[[], Any],
        *,
        connector_state: str | None = None,
    ) -> _ControlCallResult:
        self._control_call_sequence += 1
        token = self._control_call_sequence
        phase = self._phase
        registration = _InFlightControlCall(
            token=token,
            operation=operation,
            phase=phase,
            connector_state=connector_state,
        )
        with self._control_failure_lock:
            self._inflight_control_calls[token] = registration
        loop = asyncio.get_running_loop()
        try:
            future = self._submit_control_call(loop, registration, action)
        except Exception as error:
            registration.completed = True
            registration.done.set()
            with self._control_failure_lock:
                self._inflight_control_calls.pop(token, None)
            failure = self._build_control_failure(
                operation,
                error,
                time.monotonic_ns(),
                phase,
                connector_state,
            )
            self._consider_control_failure(failure)
            return _ControlCallResult(
                failure=failure,
                propagate_error=error,
            )
        future.add_done_callback(self._consume_control_future_exception)
        try:
            result = await asyncio.shield(future)
        except asyncio.CancelledError:
            raise
        except BaseException:
            with self._control_failure_lock:
                self._inflight_control_calls.pop(token, None)
            raise
        with self._control_failure_lock:
            self._inflight_control_calls.pop(token, None)
        failure = self._take_control_failure(token)
        if failure is not None:
            self._consider_control_failure(failure)
        return result

    def _submit_control_call(
        self,
        loop: asyncio.AbstractEventLoop,
        registration: _InFlightControlCall,
        action: Callable[[], Any],
    ) -> asyncio.Future[_ControlCallResult]:
        return loop.run_in_executor(
            None,
            self._capture_control_call,
            registration,
            action,
        )

    @staticmethod
    def _consume_control_future_exception(
        future: asyncio.Future[_ControlCallResult],
    ) -> None:
        if future.cancelled():
            return
        try:
            future.exception()
        except BaseException:
            pass

    async def _wait_for_inflight_control_calls(
        self,
    ) -> _ControlThreadDrainStatus:
        with self._control_failure_lock:
            registrations = tuple(self._inflight_control_calls.values())
        expected = len(registrations)
        deadline = time.monotonic() + self._control_thread_shutdown_timeout
        for registration in registrations:
            if registration.done.is_set():
                continue
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            await _wait_thread_event_uninterruptibly(
                registration.done,
                remaining,
            )
        pending: list[_InFlightControlCall] = []
        with self._control_failure_lock:
            for registration in registrations:
                if registration.completed:
                    self._inflight_control_calls.pop(
                        registration.token,
                        None,
                    )
                else:
                    registration.timeout_unconfirmed = True
                    pending.append(registration)
        status = _ControlThreadDrainStatus(
            expected=expected,
            completed=expected - len(pending),
            pending=len(pending),
            state=(
                "complete"
                if not pending
                else "timeout_unconfirmed"
            ),
        )
        self._last_control_thread_drain = status
        self._drain_pending_control_failures()
        return status

    def _consider_control_failure(
        self,
        failure: ConnectorControlFailure,
    ) -> None:
        current = self._first_control_failure
        if (
            current is None
            or _control_failure_order_key(failure)
            < _control_failure_order_key(current)
        ):
            self._first_control_failure = failure
        logger.warning(
            "connector_worker_control_ipc_failed connector_id=%s "
            "worker_generation=%s pid=%s operation=%s error_kind=%s "
            "protocol_code=%s phase=%s connector_state=%s "
            "occurred_at_ns=%s ipc_transport_code=%s ipc_winerror=%s",
            self.config.connector_id,
            self.config.worker_generation,
            self.process_id,
            failure.operation,
            failure.kind.value,
            failure.protocol_code or "none",
            failure.phase,
            failure.connector_state or "none",
            failure.occurred_at_ns,
            failure.transport_code or "none",
            failure.winerror if failure.winerror is not None else "none",
        )

    async def _report_state_safely(
        self,
        control: ConnectorControlPort,
        state: str,
    ) -> bool:
        result = await self._run_control_call(
            "report_state",
            lambda: control.report_state(state),
            connector_state=state,
        )
        return result.failure is None

    async def _report_failure_safely(
        self,
        control: ConnectorControlPort,
        error_code: ConnectorFailureCode,
        *,
        connector_state: str | None = None,
    ) -> bool:
        result = await self._run_control_call(
            "report_failure",
            lambda: control.report_failure(error_code.value),
            connector_state=connector_state,
        )
        if result.failure is not None:
            return False
        logger.info(
            "connector_worker_failure_report_completed connector_id=%s "
            "worker_generation=%s pid=%s failure_code=%s reported=true "
            "phase=%s connector_state=%s",
            self.config.connector_id,
            self.config.worker_generation,
            self.process_id,
            error_code.value,
            self._phase,
            connector_state or "none",
        )
        return True

    async def _control_loop(
        self,
        runtime: ConnectorRuntimeLike,
        control: ConnectorControlPort,
    ) -> None:
        while not self._stop_requested.is_set():
            try:
                result = await self._run_control_call(
                    "wait_for_stop",
                    lambda: control.wait_for_stop(
                        timeout=self._control_wait_timeout,
                    ),
                    connector_state=_runtime_state(runtime),
                )
            except asyncio.CancelledError:
                raise
            if result.failure is not None:
                self._ipc_failure = True
                runtime.request_stop()
                return
            command = result.value
            if command == "stop":
                runtime.request_stop()
                return

    async def _run_runtime_outcome(
        self,
        control: ConnectorControlPort,
    ) -> _WorkerRuntimeOutcome:
        try:
            runtime = self._runtime_factory()
        except Exception as error:
            code = _failure_code_from_exception(
                error,
                default=ConnectorFailureCode.RUNTIME_FAILED,
            )
            logger.warning(
                "connector_worker_initialization_failed "
                "connector_id=%s worker_generation=%s pid=%s code=%s",
                self.config.connector_id,
                self.config.worker_generation,
                self.process_id,
                code.value,
            )
            return _WorkerRuntimeOutcome(
                exit_code=ConnectorWorkerExitCode.STARTUP_FAILED,
                failure_code=code,
            )

        logger.info(
            "connector_worker_runtime_initialized "
            "connector_id=%s worker_generation=%s pid=%s",
            self.config.connector_id,
            self.config.worker_generation,
            self.process_id,
        )
        with self._runtime_lock:
            self._runtime = runtime
        if self._stop_requested.is_set():
            _request_runtime_stop_safely(runtime)

        last_reported: str | None = None
        initial_state = _runtime_state(runtime)
        if initial_state is not None:
            if await self._report_state_safely(control, initial_state):
                last_reported = initial_state
            else:
                self._ipc_failure = True
                _request_runtime_stop_safely(runtime)

        run_task = asyncio.create_task(runtime.run())
        control_task = asyncio.create_task(
            self._control_loop(runtime, control)
        )
        try:
            while not run_task.done():
                if not self._ipc_failure:
                    current_state = _runtime_state(runtime)
                    if (
                        current_state is not None
                        and current_state != last_reported
                    ):
                        if await self._report_state_safely(
                            control,
                            current_state,
                        ):
                            last_reported = current_state
                        else:
                            self._ipc_failure = True
                            _request_runtime_stop_safely(runtime)
                if run_task.done():
                    break
                waiters = {run_task}
                if not control_task.done():
                    waiters.add(control_task)
                await asyncio.wait(
                    waiters,
                    timeout=self._status_interval,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if control_task.done():
                    try:
                        control_task.result()
                    except asyncio.CancelledError as error:
                        _request_runtime_stop_safely(runtime)
                        raise error
                    except Exception as error:
                        self._consider_control_failure(
                            self._build_control_failure(
                                "wait_for_stop",
                                error,
                                time.monotonic_ns(),
                                self._phase,
                                _runtime_state(runtime),
                            )
                        )
                        self._ipc_failure = True
                        _request_runtime_stop_safely(runtime)
                    except BaseException:
                        _request_runtime_stop_safely(runtime)
                        raise

            try:
                result = await run_task
            except asyncio.CancelledError:
                raise
            except Exception as error:
                code = _failure_code_from_exception(error)
                return _WorkerRuntimeOutcome(
                    exit_code=_exit_code_for_failure(code.value),
                    failure_code=code,
                    connector_state=_runtime_state(runtime),
                )

            if self._ipc_failure:
                return _WorkerRuntimeOutcome(
                    exit_code=ConnectorWorkerExitCode.IPC_UNAVAILABLE,
                    failure_code=ConnectorFailureCode.IPC_UNAVAILABLE,
                    connector_state=_runtime_state(runtime),
                )

            result_value = _enum_value(result)
            if result_value == ConnectorState.STOPPED.value:
                return _WorkerRuntimeOutcome(
                    exit_code=ConnectorWorkerExitCode.STOPPED,
                    report_stopped=True,
                    connector_state=ConnectorState.STOPPED.value,
                )

            code = _runtime_failure_code(runtime, result)
            return _WorkerRuntimeOutcome(
                exit_code=_exit_code_for_failure(code.value),
                failure_code=code,
                connector_state=_runtime_state(runtime),
            )
        except asyncio.CancelledError:
            _request_runtime_stop_safely(runtime)
            raise
        finally:
            with self._runtime_lock:
                self._runtime = None
            if not run_task.done():
                _request_runtime_stop_safely(runtime)
            _ = await _wait_task_uninterruptibly(
                run_task,
                on_cancel=lambda: _request_runtime_stop_safely(runtime),
            )
            if not control_task.done():
                control_task.cancel()
            _ = await _wait_task_uninterruptibly(
                control_task,
                on_cancel=control_task.cancel,
            )
            await self._wait_for_inflight_control_calls()

    async def _finish_runtime_outcome(
        self,
        control: ConnectorControlPort,
        outcome: _WorkerRuntimeOutcome,
    ) -> ConnectorWorkerExitCode:
        self._drain_pending_control_failures()
        if outcome.failure_code is not None:
            failure_report_succeeded = await self._report_failure_safely(
                control,
                outcome.failure_code,
                connector_state=outcome.connector_state,
            )
            control_failure = self._first_control_failure
            drain = self._last_control_thread_drain
            logger.warning(
                "connector_worker_runtime_failed connector_id=%s "
                "worker_generation=%s pid=%s code=%s "
                "ipc_error_kind=%s ipc_protocol_code=%s ipc_operation=%s "
                "ipc_occurred_at_ns=%s failure_report_succeeded=%s "
                "control_threads_expected=%s control_threads_completed=%s "
                "control_threads_pending=%s control_thread_drain=%s "
                "exit_code=%s ipc_transport_code=%s ipc_winerror=%s",
                self.config.connector_id,
                self.config.worker_generation,
                self.process_id,
                outcome.failure_code.value,
                (
                    control_failure.kind.value
                    if control_failure is not None
                    else "none"
                ),
                (
                    control_failure.protocol_code or "none"
                    if control_failure is not None
                    else "none"
                ),
                (
                    control_failure.operation
                    if control_failure is not None
                    else "none"
                ),
                (
                    control_failure.occurred_at_ns
                    if control_failure is not None
                    else "none"
                ),
                str(failure_report_succeeded).lower(),
                drain.expected,
                drain.completed,
                drain.pending,
                drain.state,
                int(outcome.exit_code),
                (
                    control_failure.transport_code or "none"
                    if control_failure is not None
                    else "none"
                ),
                (
                    control_failure.winerror
                    if control_failure is not None
                    and control_failure.winerror is not None
                    else "none"
                ),
            )
            return outcome.exit_code
        if outcome.report_stopped:
            reported = await self._report_state_safely(
                control,
                ConnectorReportedState.STOPPED.value,
            )
            if not reported:
                drain = self._last_control_thread_drain
                logger.warning(
                    "connector_worker_stop_report_failed connector_id=%s "
                    "worker_generation=%s pid=%s code=%s "
                    "ipc_error_kind=%s ipc_protocol_code=%s "
                    "ipc_operation=report_state occurred_at_ns=%s "
                    "control_threads_expected=%s "
                    "control_threads_completed=%s "
                    "control_threads_pending=%s control_thread_drain=%s "
                    "exit_code=%s",
                    self.config.connector_id,
                    self.config.worker_generation,
                    self.process_id,
                    ConnectorFailureCode.IPC_UNAVAILABLE.value,
                    (
                        self._first_control_failure.kind.value
                        if self._first_control_failure is not None
                        else "none"
                    ),
                    (
                        self._first_control_failure.protocol_code or "none"
                        if self._first_control_failure is not None
                        else "none"
                    ),
                    (
                        self._first_control_failure.occurred_at_ns
                        if self._first_control_failure is not None
                        else "none"
                    ),
                    drain.expected,
                    drain.completed,
                    drain.pending,
                    drain.state,
                    int(ConnectorWorkerExitCode.IPC_UNAVAILABLE),
                )
                return ConnectorWorkerExitCode.IPC_UNAVAILABLE
        drain = self._last_control_thread_drain
        logger.info(
            "connector_worker_stopped connector_id=%s "
            "worker_generation=%s pid=%s control_threads_expected=%s "
            "control_threads_completed=%s control_threads_pending=%s "
            "control_thread_drain=%s exit_code=%s",
            self.config.connector_id,
            self.config.worker_generation,
            self.process_id,
            drain.expected,
            drain.completed,
            drain.pending,
            drain.state,
            int(outcome.exit_code),
        )
        return outcome.exit_code

    async def run(self) -> ConnectorWorkerExitCode:
        try:
            return await self._run_once()
        finally:
            with self._control_failure_lock:
                has_confirmed_inflight = any(
                    not registration.timeout_unconfirmed
                    for registration in self._inflight_control_calls.values()
                )
            if has_confirmed_inflight:
                await self._wait_for_inflight_control_calls()

    async def _run_once(self) -> ConnectorWorkerExitCode:
        if self._started:
            raise RuntimeError("ConnectorWorker can only run once")
        self._started = True
        logger.info(
            "connector_worker_started connector_id=%s "
            "worker_generation=%s pid=%s",
            self.config.connector_id,
            self.config.worker_generation,
            self.process_id,
        )
        expected = self._expected_identity()
        if expected is None:
            logger.warning(
                "connector_worker_exit connector_id=%s "
                "worker_generation=%s pid=%s code=%s",
                self.config.connector_id,
                self.config.worker_generation,
                self.process_id,
                ConnectorWorkerExitCode.PROCESS_IDENTITY_UNAVAILABLE.value,
            )
            return ConnectorWorkerExitCode.PROCESS_IDENTITY_UNAVAILABLE
        control = self._control or ConnectorControlClient(
            self.config.control_pipe_name,
            expected,
        )
        self._control = control
        self._phase = "registering"

        registration = await self._run_control_call(
            "register",
            control.register,
        )
        registration_failure = registration.failure
        if registration_failure is not None:
            if (
                registration_failure.kind
                is ConnectorControlFailureKind.REJECTED
            ):
                protocol_code = (
                    registration_failure.protocol_code
                    or ConnectorProtocolCode.INTERNAL_ERROR.value
                )
                logger.warning(
                    "connector_worker_registration_rejected "
                    "connector_id=%s worker_generation=%s pid=%s code=%s "
                    "exit_code=%s",
                    self.config.connector_id,
                    self.config.worker_generation,
                    self.process_id,
                    protocol_code,
                    int(ConnectorWorkerExitCode.REGISTRATION_REJECTED),
                )
                return ConnectorWorkerExitCode.REGISTRATION_REJECTED
            if (
                registration_failure.kind
                is ConnectorControlFailureKind.UNAVAILABLE
            ):
                logger.warning(
                    "connector_worker_registration_failed "
                    "connector_id=%s worker_generation=%s pid=%s "
                    "code=%s exit_code=%s",
                    self.config.connector_id,
                    self.config.worker_generation,
                    self.process_id,
                    ConnectorFailureCode.IPC_UNAVAILABLE.value,
                    int(ConnectorWorkerExitCode.IPC_UNAVAILABLE),
                )
                return ConnectorWorkerExitCode.IPC_UNAVAILABLE
            if registration.propagate_error is not None:
                raise registration.propagate_error
            logger.warning(
                "connector_worker_registration_failed "
                "connector_id=%s worker_generation=%s pid=%s code=%s "
                "exit_code=%s",
                self.config.connector_id,
                self.config.worker_generation,
                self.process_id,
                ConnectorFailureCode.RUNTIME_FAILED.value,
                int(ConnectorWorkerExitCode.INTERNAL_ERROR),
            )
            return ConnectorWorkerExitCode.INTERNAL_ERROR
        logger.info(
            "connector_worker_registered connector_id=%s "
            "worker_generation=%s pid=%s",
            self.config.connector_id,
            self.config.worker_generation,
            self.process_id,
        )

        self._phase = "acquiring_lease"
        try:
            lease = await asyncio.to_thread(
                self._worker_lease_factory,
                self.config.connector_id,
                self.config.worker_generation,
            )
        except WindowsNamedLeaseError as error:
            self._uncertain_worker_lease = error.uncertain_lease
            conflict = (
                error.error_code is LeaseErrorCode.LEASE_ALREADY_EXISTS
            )
            code = (
                ConnectorFailureCode.WORKER_INSTANCE_CONFLICT
                if conflict
                else ConnectorFailureCode.WORKER_LEASE_ACQUISITION_FAILED
            )
            exit_code = (
                ConnectorWorkerExitCode.WORKER_INSTANCE_CONFLICT
                if conflict
                else ConnectorWorkerExitCode.LEASE_ACQUISITION_FAILED
            )
            await self._report_failure_safely(control, code)
            logger.warning(
                "connector_worker_lease_acquisition_failed "
                "connector_id=%s worker_generation=%s pid=%s code=%s",
                self.config.connector_id,
                self.config.worker_generation,
                self.process_id,
                code.value,
            )
            return exit_code
        except Exception:
            code = ConnectorFailureCode.WORKER_LEASE_ACQUISITION_FAILED
            await self._report_failure_safely(control, code)
            logger.warning(
                "connector_worker_lease_acquisition_failed "
                "connector_id=%s worker_generation=%s pid=%s code=%s",
                self.config.connector_id,
                self.config.worker_generation,
                self.process_id,
                code.value,
            )
            return ConnectorWorkerExitCode.LEASE_ACQUISITION_FAILED

        logger.info(
            "connector_worker_initialized connector_id=%s "
            "worker_generation=%s pid=%s",
            self.config.connector_id,
            self.config.worker_generation,
            self.process_id,
        )
        self._phase = "runtime"
        try:
            outcome = await self._run_runtime_outcome(control)
        except BaseException:
            self._phase = "finalizing"
            try:
                released = await asyncio.to_thread(lease.close_checked)
            except BaseException:
                released = False
            if not released:
                self._uncertain_worker_lease = lease
                try:
                    await self._report_failure_safely(
                        control,
                        ConnectorFailureCode.WORKER_LEASE_RELEASE_FAILED,
                    )
                except BaseException:
                    pass
            raise

        self._phase = "finalizing"
        try:
            released = bool(
                await asyncio.to_thread(lease.close_checked)
            )
        except Exception:
            released = False
        except BaseException:
            self._uncertain_worker_lease = lease
            raise
        if not released:
            self._uncertain_worker_lease = lease
            await self._report_failure_safely(
                control,
                ConnectorFailureCode.WORKER_LEASE_RELEASE_FAILED,
            )
            logger.warning(
                "connector_worker_lease_release_failed connector_id=%s "
                "worker_generation=%s pid=%s code=%s",
                self.config.connector_id,
                self.config.worker_generation,
                self.process_id,
                ConnectorFailureCode.WORKER_LEASE_RELEASE_FAILED.value,
            )
            return ConnectorWorkerExitCode.LEASE_RELEASE_FAILED
        return await self._finish_runtime_outcome(control, outcome)

    def run_sync(self) -> ConnectorWorkerExitCode:
        return asyncio.run(self.run())


def _load_connector_bot_id(
    connector_id: UUID,
    session_factory: Callable[[], Any],
) -> str:
    try:
        with session_factory() as db:
            connector = db.get(ChannelConnector, connector_id)
    except Exception:
        raise ConnectorWorkerFailure(
            ConnectorFailureCode.CONNECTOR_UNAVAILABLE
        ) from None
    if connector is None:
        raise ConnectorWorkerFailure(
            ConnectorFailureCode.CONNECTOR_NOT_FOUND
        )
    if connector.channel_type != "wecom":
        raise ConnectorWorkerFailure(
            ConnectorFailureCode.CONNECTOR_UNAVAILABLE
        )
    if not connector.enabled:
        raise ConnectorWorkerFailure(
            ConnectorFailureCode.CONNECTOR_DISABLED
        )
    bot_id = connector.bot_id
    if (
        not isinstance(bot_id, str)
        or not bot_id
        or len(bot_id) > 255
        or any(character.isspace() or ord(character) < 32 for character in bot_id)
    ):
        raise ConnectorWorkerFailure(
            ConnectorFailureCode.CONNECTOR_UNAVAILABLE
        )
    return bot_id


def build_connector_runtime(
    connector_id: UUID,
    *,
    worker_generation: UUID,
    session_factory: Callable[[], Any],
    settings: Settings,
    credential_store: CredentialStore | None = None,
    sdk_loader: Callable[[], tuple[type[Any], type[Any]]] | None = None,
) -> ConnectorRuntime:
    """Build the production runtime while keeping SDK and credentials injectable."""
    expected_bot_id = _load_connector_bot_id(connector_id, session_factory)

    def log_inbox_event(event_name: str) -> None:
        if event_name not in _INBOX_EVENT_NAMES:
            return
        try:
            logger.info(
                "connector_inbox_event connector_id=%s "
                "worker_generation=%s pid=%s event=%s",
                connector_id,
                worker_generation,
                os.getpid(),
                event_name,
            )
        except Exception:
            pass

    def inbox_event_sink(code: str) -> None:
        if not isinstance(code, str):
            return
        event_name = _INBOX_RESULT_EVENTS.get(code)
        if event_name is not None:
            log_inbox_event(event_name)

    def observe_text_frame(_frame: object) -> None:
        log_inbox_event("inbound_text_frame_received")

    task_intent_interpreter = (
        DeepSeekTaskIntentInterpreter(
            model=settings.codex_deepseek_model,
            credential_store=credential_store,
            timeout_seconds=settings.deepseek_task_intent_timeout_seconds,
            max_output_tokens=(
                settings.deepseek_task_intent_max_output_tokens
            ),
            proxy_url=settings.codex_proxy_url,
            no_proxy=settings.codex_no_proxy,
        )
        if settings.deepseek_task_intent_enabled
        else None
    )
    chat_adapter = (
        DeepSeekChatAdapter(
            model=settings.codex_deepseek_model,
            credential_store=credential_store,
            timeout_seconds=(
                settings.deepseek_chat_timeout_seconds
            ),
            max_output_tokens=(
                settings.deepseek_chat_max_output_tokens
            ),
            proxy_url=settings.codex_proxy_url,
            no_proxy=settings.codex_no_proxy,
        )
        if settings.deepseek_chat_enabled
        else None
    )
    inbox_runner = InboxRunner(
        session_factory,
        connector_id,
        expected_bot_id,
        settings=settings,
        event_sink=inbox_event_sink,
        task_intent_interpreter=task_intent_interpreter,
        chat_adapter=chat_adapter,
        natural_language_routing_enabled=True,
    )

    def log_sdk_event(event_code: str) -> None:
        if event_code not in SAFE_LOG_EVENTS:
            return
        logger.info(
            "connector_wecom_sdk_event connector_id=%s "
            "worker_generation=%s pid=%s event=%s",
            connector_id,
            worker_generation,
            os.getpid(),
            event_code,
        )

    def factory_builder(callbacks):
        def configure_client(client: Any) -> None:
            client.on("message.text", observe_text_frame)
            callbacks.configure_client(client)

        return WeComClientFactory(
            session_factory,
            credential_store=credential_store,
            sdk_loader=sdk_loader,
            logger_sink=log_sdk_event,
            client_configure=configure_client,
        )

    def outbox_runner_builder(generation, _handle, sender):
        consumer = ChannelOutboxConsumer(
            session_factory,
            sender,
            connector_id=connector_id,
            claim_owner=(
                f"connector-worker:{connector_id}:"
                f"{worker_generation}:{generation}"
            ),
        )
        scanner = ChannelTaskEventScanner(
            session_factory,
            connector_id,
        )
        return OutboxRunner(consumer, scanner)

    return ConnectorRuntime(
        connector_id,
        factory_builder=factory_builder,
        outbox_runner_builder=outbox_runner_builder,
        inbox_runner=inbox_runner,
    )


def create_connector_worker(
    config: ConnectorWorkerConfig,
    *,
    session_factory: Callable[[], Any],
    settings: Settings,
    credential_store: CredentialStore | None = None,
    sdk_loader: Callable[[], tuple[type[Any], type[Any]]] | None = None,
    control: ConnectorControlPort | None = None,
    process_id: int | None = None,
    process_started_at_override: datetime | None = None,
) -> ConnectorWorker:
    def runtime_factory() -> ConnectorRuntime:
        return build_connector_runtime(
            config.connector_id,
            worker_generation=config.worker_generation,
            session_factory=session_factory,
            settings=settings,
            credential_store=credential_store,
            sdk_loader=sdk_loader,
        )

    return ConnectorWorker(
        config,
        runtime_factory=runtime_factory,
        control=control,
        process_id=process_id,
        process_started_at=process_started_at_override,
    )

