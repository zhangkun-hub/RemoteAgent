"""Parent-side Connector Worker lifecycle state machine.

This module intentionally depends on an injected process controller. It does
not create Windows processes or Job Objects.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
import math
import logging
import threading
import time
from typing import Any, Protocol
from uuid import UUID, uuid4

from backend.channels.connector_control import (
    ConnectorControlServer,
    ConnectorControlState,
    ConnectorExpectedIdentity,
    ConnectorProtocolCode,
)

logger = logging.getLogger(__name__)


class ConnectorSupervisorState(StrEnum):
    STOPPED = "STOPPED"
    STARTING = "STARTING"
    INITIALIZING = "INITIALIZING"
    RUNNING = "RUNNING"
    STOPPING = "STOPPING"
    FAILED = "FAILED"
    TERMINATING = "TERMINATING"
    QUARANTINED = "QUARANTINED"


_ALLOWED_TRANSITIONS = {
    ConnectorSupervisorState.STOPPED: {
        ConnectorSupervisorState.STARTING,
    },
    ConnectorSupervisorState.STARTING: {
        ConnectorSupervisorState.INITIALIZING,
        ConnectorSupervisorState.STOPPING,
        ConnectorSupervisorState.FAILED,
    },
    ConnectorSupervisorState.INITIALIZING: {
        ConnectorSupervisorState.RUNNING,
        ConnectorSupervisorState.STOPPING,
        ConnectorSupervisorState.FAILED,
    },
    ConnectorSupervisorState.RUNNING: {
        ConnectorSupervisorState.STOPPING,
        ConnectorSupervisorState.FAILED,
    },
    ConnectorSupervisorState.STOPPING: {
        ConnectorSupervisorState.STOPPED,
        ConnectorSupervisorState.TERMINATING,
    },
    ConnectorSupervisorState.FAILED: {
        ConnectorSupervisorState.TERMINATING,
    },
    ConnectorSupervisorState.TERMINATING: {
        ConnectorSupervisorState.STOPPED,
        ConnectorSupervisorState.QUARANTINED,
    },
    ConnectorSupervisorState.QUARANTINED: set(),
}


class ConnectorSupervisorError(RuntimeError):
    pass


class InvalidSupervisorTransition(ConnectorSupervisorError):
    pass


class SupervisorOperationTimeout(ConnectorSupervisorError):
    pass


class WorkerProcessStartError(ConnectorSupervisorError):
    """Worker process creation failed.

    ``cleanup_confirmed`` means the controller can prove no worker process
    remains. Unconfirmed launch failures are quarantined.
    """

    def __init__(self, *, cleanup_confirmed: bool):
        self.cleanup_confirmed = bool(cleanup_confirmed)
        super().__init__("worker_process_start_failed")


@dataclass(frozen=True, slots=True)
class ManagedWorkerProcess:
    handle: Any
    process_id: int
    process_started_at: datetime

    def __post_init__(self) -> None:
        if (
            isinstance(self.process_id, bool)
            or not isinstance(self.process_id, int)
            or self.process_id <= 0
        ):
            raise ValueError("process_id must be a positive integer")
        if (
            not isinstance(self.process_started_at, datetime)
            or self.process_started_at.tzinfo is None
        ):
            raise ValueError("process_started_at must be timezone-aware")


@dataclass(frozen=True, slots=True)
class WorkerProcessStatus:
    root_exited: bool
    active_processes: int
    exit_code: int | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.root_exited, bool):
            raise ValueError("root_exited must be a bool")
        if (
            isinstance(self.active_processes, bool)
            or not isinstance(self.active_processes, int)
            or self.active_processes < 0
        ):
            raise ValueError(
                "active_processes must be a non-negative integer"
            )
        if self.exit_code is not None and (
            isinstance(self.exit_code, bool)
            or not isinstance(self.exit_code, int)
            or self.exit_code < 0
        ):
            raise ValueError("exit_code must be a non-negative integer or None")


class WorkerProcessController(Protocol):
    def create_worker(
        self,
        *,
        connector_id: UUID,
        worker_generation: UUID,
        control_pipe_name: str,
    ) -> ManagedWorkerProcess: ...

    def request_stop(self, process: ManagedWorkerProcess) -> None: ...

    def wait_for_exit(
        self,
        process: ManagedWorkerProcess,
        *,
        timeout_seconds: float,
    ) -> bool: ...

    def force_terminate(self, process: ManagedWorkerProcess) -> None: ...

    def inspect(
        self,
        process: ManagedWorkerProcess,
    ) -> WorkerProcessStatus: ...

    def release_worker(self, process: ManagedWorkerProcess) -> None: ...


class ConnectorControlLike(Protocol):
    @property
    def state(self) -> ConnectorControlState: ...

    def start(self) -> None: ...

    def wait_ready(self, timeout: float = 5.0) -> bool: ...

    def request_stop(self) -> None: ...

    def bind_identity(self, expected: ConnectorExpectedIdentity) -> None: ...

    def close(self, *, timeout_seconds: float) -> bool: ...


@dataclass(frozen=True, slots=True)
class ConnectorSupervisorSnapshot:
    connector_id: UUID
    generation: UUID | None
    state: ConnectorSupervisorState
    failure_code: str | None
    cleanup_confirmed: bool
    state_history: tuple[ConnectorSupervisorState, ...]


@dataclass
class _Generation:
    connector_id: UUID
    generation: UUID
    pipe_name: str
    state: ConnectorSupervisorState = ConnectorSupervisorState.STOPPED
    state_history: list[ConnectorSupervisorState] = field(
        default_factory=lambda: [ConnectorSupervisorState.STOPPED]
    )
    control: ConnectorControlLike | None = None
    process: ManagedWorkerProcess | None = None
    failure_code: str | None = None
    last_exit_code: int | None = None
    stop_requested: bool = False
    control_stop_signaled: bool = False
    controller_stop_signaled: bool = False
    cleanup_confirmed: bool = False
    startup_active: bool = False
    cleanup_active: bool = False
    cleanup_token: object | None = None
    process_released: bool = False
    launch_attempted: bool = False


def _default_pipe_name(connector_id: UUID, generation: UUID) -> str:
    return (
        f"RemoteAgent.Connector.{connector_id.hex}."
        f"{generation.hex}"
    )


class ConnectorSupervisorService:
    def __init__(
        self,
        controller: WorkerProcessController,
        *,
        control_factory: Callable[
            [str, UUID, UUID, float],
            ConnectorControlLike,
        ]
        | None = None,
        generation_factory: Callable[[], UUID] = uuid4,
        pipe_name_factory: Callable[[UUID, UUID], str] = _default_pipe_name,
        startup_timeout_seconds: float = 5.0,
        registration_timeout_seconds: float = 2.0,
        stop_timeout_seconds: float = 2.0,
        force_timeout_seconds: float = 1.0,
        control_close_timeout_seconds: float = 2.0,
        monitor_interval_seconds: float = 0.02,
    ) -> None:
        if controller is None:
            raise ValueError("controller is required")
        for name, value in (
            ("startup_timeout_seconds", startup_timeout_seconds),
            ("registration_timeout_seconds", registration_timeout_seconds),
            ("stop_timeout_seconds", stop_timeout_seconds),
            ("force_timeout_seconds", force_timeout_seconds),
            ("control_close_timeout_seconds", control_close_timeout_seconds),
            ("monitor_interval_seconds", monitor_interval_seconds),
        ):
            if (
                isinstance(value, bool)
                or not isinstance(value, (int, float))
                or not math.isfinite(float(value))
                or float(value) <= 0
            ):
                raise ValueError(f"{name} must be positive")
        if not callable(generation_factory):
            raise ValueError("generation_factory must be callable")
        if not callable(pipe_name_factory):
            raise ValueError("pipe_name_factory must be callable")
        self._controller = controller
        self._generation_factory = generation_factory
        self._pipe_name_factory = pipe_name_factory
        self._startup_timeout = float(startup_timeout_seconds)
        self._registration_timeout = float(registration_timeout_seconds)
        self._stop_timeout = float(stop_timeout_seconds)
        self._force_timeout = float(force_timeout_seconds)
        self._control_close_timeout = float(
            control_close_timeout_seconds
        )
        self._monitor_interval = float(monitor_interval_seconds)
        self._control_factory = control_factory or (
            lambda pipe_name, connector_id, generation, registration_timeout: (
                ConnectorControlServer.pending(
                    pipe_name,
                    connector_id,
                    generation,
                    registration_timeout_seconds=registration_timeout,
                )
            )
        )
        if not callable(self._control_factory):
            raise ValueError("control_factory must be callable")
        self._condition = threading.Condition(threading.RLock())
        self._records: dict[UUID, _Generation] = {}
        self._used_generations: set[UUID] = set()

    @staticmethod
    def _connector_uuid(connector_id: UUID) -> UUID:
        if not isinstance(connector_id, UUID):
            raise ValueError("connector_id must be a UUID")
        return connector_id

    def _transition_locked(
        self,
        record: _Generation,
        next_state: ConnectorSupervisorState,
    ) -> None:
        if next_state == record.state:
            return
        if next_state not in _ALLOWED_TRANSITIONS[record.state]:
            raise InvalidSupervisorTransition(
                f"{record.state.value} -> {next_state.value}"
            )
        record.state = next_state
        record.state_history.append(next_state)
        process_id = (
            record.process.process_id
            if record.process is not None
            else None
        )
        logger.info(
            "connector_supervisor_state "
            "connector_id=%s worker_generation=%s pid=%s state=%s "
            "failure_code=%s exit_code=%s cleanup_confirmed=%s",
            record.connector_id,
            record.generation,
            process_id,
            next_state.value,
            record.failure_code,
            record.last_exit_code,
            record.cleanup_confirmed,
        )
        self._condition.notify_all()

    def snapshot(self, connector_id: UUID) -> ConnectorSupervisorSnapshot:
        connector_id = self._connector_uuid(connector_id)
        with self._condition:
            record = self._records.get(connector_id)
            if record is None:
                return ConnectorSupervisorSnapshot(
                    connector_id=connector_id,
                    generation=None,
                    state=ConnectorSupervisorState.STOPPED,
                    failure_code=None,
                    cleanup_confirmed=True,
                    state_history=(ConnectorSupervisorState.STOPPED,),
                )
            return ConnectorSupervisorSnapshot(
                connector_id=connector_id,
                generation=record.generation,
                state=record.state,
                failure_code=record.failure_code,
                cleanup_confirmed=record.cleanup_confirmed,
                state_history=tuple(record.state_history),
            )

    def state(self, connector_id: UUID) -> ConnectorSupervisorState:
        return self.snapshot(connector_id).state

    def _signal_stop(self, record: _Generation) -> None:
        with self._condition:
            control = record.control
            process = record.process
            signal_control = (
                control is not None and not record.control_stop_signaled
            )
            if signal_control:
                record.control_stop_signaled = True
            signal_controller = (
                process is not None
                and not record.controller_stop_signaled
            )
            if signal_controller:
                record.controller_stop_signaled = True
        if signal_control and control is not None:
            try:
                control.request_stop()
            except Exception:
                pass
        if signal_controller and process is not None:
            try:
                self._controller.request_stop(process)
            except Exception:
                pass

    def _read_process_status(
        self,
        record: _Generation,
    ) -> tuple[bool, int] | None:
        process = record.process
        if process is None:
            return None
        try:
            status = self._controller.inspect(process)
        except Exception:
            return None
        if not isinstance(status, WorkerProcessStatus):
            return None
        if status.exit_code is not None:
            with self._condition:
                record.last_exit_code = status.exit_code
        return status.root_exited, status.active_processes

    def _confirmed_exit(self, record: _Generation) -> bool:
        status = self._read_process_status(record)
        return bool(
            status is not None
            and status[0] is True
            and status[1] == 0
        )

    def _force_and_confirm(
        self,
        record: _Generation,
        *,
        allow_absent: bool,
    ) -> bool:
        process = record.process
        if process is None:
            return allow_absent
        status = self._read_process_status(record)
        if status is not None and status[0] and status[1] == 0:
            return True
        try:
            self._controller.force_terminate(process)
        except Exception:
            return False
        try:
            exited = self._controller.wait_for_exit(
                process,
                timeout_seconds=self._force_timeout,
            )
            status = self._read_process_status(record)
        except Exception:
            return False
        return bool(
            exited
            and status is not None
            and status[0] is True
            and status[1] == 0
        )

    def _finish_cleanup_locked(
        self,
        record: _Generation,
        *,
        confirmed: bool,
    ) -> None:
        if confirmed:
            record.cleanup_confirmed = True
            self._transition_locked(
                record,
                ConnectorSupervisorState.STOPPED,
            )
        else:
            if record.state is ConnectorSupervisorState.STOPPING:
                self._transition_locked(
                    record,
                    ConnectorSupervisorState.TERMINATING,
                )
            self._transition_locked(
                record,
                ConnectorSupervisorState.QUARANTINED,
            )
        self._condition.notify_all()

    def _quarantine_after_unexpected_cleanup(
        self,
        record: _Generation,
    ) -> ConnectorSupervisorState:
        with self._condition:
            if record.state is ConnectorSupervisorState.STOPPED:
                return record.state
            if record.failure_code is None:
                record.failure_code = "cleanup_internal_error"
            record.cleanup_confirmed = False
            if record.state in {
                ConnectorSupervisorState.STARTING,
                ConnectorSupervisorState.INITIALIZING,
                ConnectorSupervisorState.RUNNING,
            }:
                self._transition_locked(
                    record,
                    ConnectorSupervisorState.FAILED,
                )
            if record.state in {
                ConnectorSupervisorState.STOPPING,
                ConnectorSupervisorState.FAILED,
            }:
                self._transition_locked(
                    record,
                    ConnectorSupervisorState.TERMINATING,
                )
            if record.state is ConnectorSupervisorState.TERMINATING:
                self._transition_locked(
                    record,
                    ConnectorSupervisorState.QUARANTINED,
                )
            return record.state

    def _run_cleanup_owner(
        self,
        record: _Generation,
        *,
        mode: str,
        block_if_startup: bool,
        required_state: ConnectorSupervisorState | None = None,
        failure_code: str | None = None,
        allow_absent: bool = False,
        signal_stop: bool = False,
    ) -> tuple[bool, ConnectorSupervisorState]:
        token = object()
        try:
            with self._condition:
                if record.cleanup_active:
                    return False, record.state
                if block_if_startup and record.startup_active:
                    return False, record.state
                if record.state in {
                    ConnectorSupervisorState.STOPPED,
                    ConnectorSupervisorState.QUARANTINED,
                }:
                    return False, record.state
                if (
                    required_state is not None
                    and record.state is not required_state
                ):
                    return False, record.state
                if mode == "stop":
                    if record.state is ConnectorSupervisorState.FAILED:
                        mode = "abnormal"
                        allow_absent = record.process is None
                        signal_stop = True
                    else:
                        mode = "graceful"
                record.cleanup_token = token
                record.cleanup_active = True
                if failure_code is not None:
                    record.failure_code = failure_code
            if mode == "graceful":
                result = self._execute_graceful_cleanup(record)
            elif mode == "abnormal":
                result = self._execute_abnormal_cleanup(
                    record,
                    allow_absent=allow_absent,
                    signal_stop=signal_stop,
                )
            elif mode == "before_launch":
                result = self._cleanup_before_launch(record)
            else:
                raise RuntimeError("unknown cleanup mode")
            return True, result
        except BaseException as error:
            with self._condition:
                owns_cleanup = record.cleanup_token is token
            if not owns_cleanup:
                raise
            final_state = self._quarantine_after_unexpected_cleanup(record)
            if isinstance(error, Exception):
                return True, final_state
            raise
        finally:
            with self._condition:
                if record.cleanup_token is token:
                    record.cleanup_token = None
                    record.cleanup_active = False
                    self._condition.notify_all()

    def _release_worker_process(self, record: _Generation) -> bool:
        process = record.process
        if process is None or record.process_released:
            return True
        try:
            self._controller.release_worker(process)
        except Exception:
            return False
        record.process_released = True
        return True

    def _execute_graceful_cleanup(
        self,
        record: _Generation,
    ) -> ConnectorSupervisorState:
        with self._condition:
            if record.state is not ConnectorSupervisorState.STOPPING:
                self._transition_locked(
                    record,
                    ConnectorSupervisorState.STOPPING,
                )
        self._signal_stop(record)
        confirmed = False
        process = record.process
        if process is None:
            confirmed = True
        else:
            try:
                self._controller.wait_for_exit(
                    process,
                    timeout_seconds=self._stop_timeout,
                )
            except Exception:
                pass
            if self._confirmed_exit(record):
                confirmed = True
            else:
                with self._condition:
                    self._transition_locked(
                        record,
                        ConnectorSupervisorState.TERMINATING,
                    )
                confirmed = self._force_and_confirm(
                    record,
                    allow_absent=False,
                )
        if confirmed:
            control = record.control
            if control is not None:
                try:
                    confirmed = (
                        control.close(
                            timeout_seconds=self._control_close_timeout
                        )
                        is True
                    )
                except Exception:
                    confirmed = False
        if confirmed and not self._release_worker_process(record):
            confirmed = False
        with self._condition:
            self._finish_cleanup_locked(
                record,
                confirmed=confirmed,
            )
            return record.state

    def _execute_abnormal_cleanup(
        self,
        record: _Generation,
        *,
        allow_absent: bool,
        signal_stop: bool = False,
    ) -> ConnectorSupervisorState:
        with self._condition:
            if record.state is not ConnectorSupervisorState.FAILED:
                self._transition_locked(
                    record,
                    ConnectorSupervisorState.FAILED,
                )
            self._transition_locked(
                record,
                ConnectorSupervisorState.TERMINATING,
            )
        if signal_stop:
            self._signal_stop(record)
        confirmed = self._force_and_confirm(
            record,
            allow_absent=allow_absent,
        )
        if confirmed:
            control = record.control
            if control is not None:
                try:
                    confirmed = (
                        control.close(
                            timeout_seconds=self._control_close_timeout
                        )
                        is True
                    )
                except Exception:
                    confirmed = False
        if confirmed and not self._release_worker_process(record):
            confirmed = False
        with self._condition:
            self._finish_cleanup_locked(
                record,
                confirmed=confirmed,
            )
            return record.state

    def _fail_startup(
        self,
        record: _Generation,
        failure_code: str,
        *,
        allow_absent: bool,
    ) -> ConnectorSupervisorState:
        _owned, result = self._run_cleanup_owner(
            record,
            mode="abnormal",
            block_if_startup=False,
            failure_code=failure_code,
            allow_absent=allow_absent,
        )
        return result

    def _finish_startup(
        self,
        record: _Generation,
        result: ConnectorSupervisorState,
    ) -> ConnectorSupervisorState:
        with self._condition:
            record.startup_active = False
            self._condition.notify_all()
        return result

    def start_worker(self, connector_id: UUID) -> ConnectorSupervisorState:
        connector_id = self._connector_uuid(connector_id)
        with self._condition:
            previous = self._records.get(connector_id)
            if previous is not None:
                if (
                    previous.startup_active
                    or previous.cleanup_active
                    or previous.state is not ConnectorSupervisorState.STOPPED
                ):
                    raise InvalidSupervisorTransition(
                        f"cannot start Connector in {previous.state.value}"
                    )
            generation = self._generation_factory()
            if not isinstance(generation, UUID):
                raise ValueError("generation_factory must return a UUID")
            if generation in self._used_generations:
                raise ValueError("worker generation must be unique")
            self._used_generations.add(generation)
            pipe_name = self._pipe_name_factory(connector_id, generation)
            control = self._control_factory(
                pipe_name,
                connector_id,
                generation,
                self._registration_timeout,
            )
            record = _Generation(
                connector_id=connector_id,
                generation=generation,
                pipe_name=pipe_name,
                control=control,
                startup_active=True,
            )
            self._records[connector_id] = record
            self._transition_locked(
                record,
                ConnectorSupervisorState.STARTING,
            )

        try:
            try:
                control.start()
                if not control.wait_ready(self._startup_timeout):
                    return self._finish_startup(
                        record,
                        self._fail_startup(
                            record,
                            "control_pipe_unavailable",
                            allow_absent=True,
                        ),
                    )
                with self._condition:
                    stop_before_launch = record.stop_requested
                if stop_before_launch:
                    _owned, result = self._run_cleanup_owner(
                        record,
                        mode="before_launch",
                        block_if_startup=False,
                    )
                    return self._finish_startup(
                        record,
                        result,
                    )
                with self._condition:
                    record.launch_attempted = True
                process = self._controller.create_worker(
                    connector_id=connector_id,
                    worker_generation=generation,
                    control_pipe_name=pipe_name,
                )
                if not isinstance(process, ManagedWorkerProcess):
                    raise TypeError(
                        "controller must return ManagedWorkerProcess"
                    )
                with self._condition:
                    record.process = process
                    stop_after_create = record.stop_requested
                if stop_after_create:
                    _owned, result = self._run_cleanup_owner(
                        record,
                        mode="graceful",
                        block_if_startup=False,
                    )
                    return self._finish_startup(
                        record,
                        result,
                    )
                expected = ConnectorExpectedIdentity(
                    connector_id=connector_id,
                    worker_generation=generation,
                    process_id=process.process_id,
                    process_started_at=process.process_started_at,
                )
                control.bind_identity(expected)
            except WorkerProcessStartError as error:
                confirmed = error.cleanup_confirmed
                return self._finish_startup(
                    record,
                    self._fail_startup(
                        record,
                        "worker_start_failed",
                        allow_absent=confirmed,
                    ),
                )
            except Exception:
                with self._condition:
                    allow_absent = (
                        not record.launch_attempted
                        and record.process is None
                    )
                return self._finish_startup(
                    record,
                    self._fail_startup(
                        record,
                        "startup_failed",
                        allow_absent=allow_absent,
                    ),
                )

            deadline = (
                time.monotonic()
                + self._startup_timeout
            )
            try:
                result = self._monitor_startup(
                    record,
                    control,
                    deadline,
                )
            except BaseException as error:
                _owned, final_state = self._run_cleanup_owner(
                    record,
                    mode="abnormal",
                    block_if_startup=False,
                    failure_code="startup_failed",
                    allow_absent=False,
                )
                if isinstance(error, Exception):
                    return self._finish_startup(record, final_state)
                raise
            return self._finish_startup(record, result)
        except BaseException as error:
            with self._condition:
                allow_absent = (
                    not record.launch_attempted
                    and record.process is None
                )
            _owned, final_state = self._run_cleanup_owner(
                record,
                mode="abnormal",
                block_if_startup=False,
                failure_code="startup_failed",
                allow_absent=allow_absent,
            )
            if isinstance(error, Exception):
                return self._finish_startup(record, final_state)
            raise
        finally:
            with self._condition:
                if record.startup_active:
                    record.startup_active = False
                    self._condition.notify_all()

    def _monitor_startup(
        self,
        record: _Generation,
        control: ConnectorControlLike,
        deadline: float,
    ) -> ConnectorSupervisorState:
        while True:
            with self._condition:
                stop_requested = record.stop_requested
            if stop_requested:
                _owned, result = self._run_cleanup_owner(
                    record,
                    mode="graceful",
                    block_if_startup=False,
                )
                return result

            control_state = control.state
            failure_code = control_state.failure_code
            registered = control_state.registered
            reported = control_state.reported_state
            startup_action = None
            startup_failure = None
            with self._condition:
                if record.stop_requested:
                    startup_action = "stop"
                elif control_state.closed:
                    startup_action = "failure"
                    startup_failure = "control_channel_lost"
                else:
                    if (
                        registered
                        and record.state
                        is ConnectorSupervisorState.STARTING
                    ):
                        self._transition_locked(
                            record,
                            ConnectorSupervisorState.INITIALIZING,
                        )
                    if failure_code is not None or reported in {
                        "FAILED",
                        "STOPPED",
                    }:
                        startup_action = "failure"
                        startup_failure = failure_code or (
                            "runtime_failed"
                            if reported == "FAILED"
                            else "worker_stopped_unexpectedly"
                        )
                    elif registered and reported == "RUNNING":
                        if (
                            record.state
                            is ConnectorSupervisorState.STARTING
                        ):
                            self._transition_locked(
                                record,
                                ConnectorSupervisorState.INITIALIZING,
                            )
                        self._transition_locked(
                            record,
                            ConnectorSupervisorState.RUNNING,
                        )
                        return ConnectorSupervisorState.RUNNING
            if startup_action == "stop":
                _owned, result = self._run_cleanup_owner(
                    record,
                    mode="graceful",
                    block_if_startup=False,
                )
                return result
            if startup_action == "failure":
                return self._fail_startup(
                    record,
                    startup_failure or "startup_failed",
                    allow_absent=False,
                )

            process_status = self._read_process_status(record)
            remaining = deadline - time.monotonic()
            startup_action = None
            startup_failure = None
            with self._condition:
                if record.stop_requested:
                    startup_action = "stop"
                elif process_status is None:
                    startup_action = "failure"
                    startup_failure = "process_status_unknown"
                elif process_status[0] or process_status[1] == 0:
                    startup_action = "failure"
                    startup_failure = "worker_exited_during_startup"
                elif remaining <= 0:
                    startup_action = "failure"
                    startup_failure = (
                        "registration_timeout"
                        if not registered
                        else "startup_timeout"
                    )
            if startup_action == "stop":
                _owned, result = self._run_cleanup_owner(
                    record,
                    mode="graceful",
                    block_if_startup=False,
                )
                return result
            if startup_action == "failure":
                return self._fail_startup(
                    record,
                    startup_failure or "startup_failed",
                    allow_absent=False,
                )

            wait_for = min(self._monitor_interval, remaining)
            try:
                control.state.wait_for_change(
                    control_state.revision,
                    timeout=wait_for,
                )
            except Exception:
                with self._condition:
                    stop_requested = record.stop_requested
                if stop_requested:
                    _owned, result = self._run_cleanup_owner(
                        record,
                        mode="graceful",
                        block_if_startup=False,
                    )
                    return result
                return self._fail_startup(
                    record,
                    "control_channel_lost",
                    allow_absent=False,
                )

    def _cleanup_before_launch(
        self,
        record: _Generation,
    ) -> ConnectorSupervisorState:
        with self._condition:
            if record.state is not ConnectorSupervisorState.STOPPING:
                self._transition_locked(
                    record,
                    ConnectorSupervisorState.STOPPING,
                )
        self._signal_stop(record)
        control = record.control
        confirmed = True
        if control is not None:
            try:
                confirmed = (
                    control.close(
                        timeout_seconds=self._control_close_timeout
                    )
                    is True
                )
            except Exception:
                confirmed = False
        with self._condition:
            self._finish_cleanup_locked(record, confirmed=confirmed)
            return record.state

    def _wait_for_cleanup(
        self,
        record: _Generation,
        timeout_seconds: float,
    ) -> ConnectorSupervisorState:
        deadline = time.monotonic() + timeout_seconds
        with self._condition:
            while record.startup_active or record.cleanup_active:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise SupervisorOperationTimeout(
                        "worker cleanup did not finish"
                    )
                self._condition.wait(remaining)
            return record.state

    def stop_worker(
        self,
        connector_id: UUID,
        *,
        timeout_seconds: float | None = None,
    ) -> ConnectorSupervisorState:
        connector_id = self._connector_uuid(connector_id)
        with self._condition:
            record = self._records.get(connector_id)
            if record is None:
                return ConnectorSupervisorState.STOPPED
            if record.state in {
                ConnectorSupervisorState.STOPPED,
                ConnectorSupervisorState.QUARANTINED,
            }:
                return record.state
            record.stop_requested = True
            self._condition.notify_all()

        owner, result = self._run_cleanup_owner(
            record,
            mode="stop",
            block_if_startup=True,
        )
        if owner:
            return result

        with self._condition:
            state = record.state
        if state in {
            ConnectorSupervisorState.STOPPED,
            ConnectorSupervisorState.QUARANTINED,
        }:
            return state
        self._signal_stop(record)
        if timeout_seconds is None:
            timeout_seconds = (
                self._startup_timeout
                + self._stop_timeout
                + self._force_timeout
                + 1.0
            )
        if (
            isinstance(timeout_seconds, bool)
            or not isinstance(timeout_seconds, (int, float))
            or not math.isfinite(float(timeout_seconds))
            or timeout_seconds <= 0
        ):
            raise ValueError("timeout_seconds must be positive")
        return self._wait_for_cleanup(record, float(timeout_seconds))

    def poll_worker(self, connector_id: UUID) -> ConnectorSupervisorState:
        connector_id = self._connector_uuid(connector_id)
        with self._condition:
            record = self._records.get(connector_id)
            if record is None:
                return ConnectorSupervisorState.STOPPED
            if (
                record.state is not ConnectorSupervisorState.RUNNING
                or record.cleanup_active
                or record.startup_active
            ):
                return record.state
            control = record.control
        if control is None:
            failure_code = "control_channel_lost"
        else:
            control_state = control.state
            if control_state.closed or not control_state.registered:
                failure_code = "control_channel_lost"
            elif control_state.failure_code is not None:
                failure_code = control_state.failure_code
            elif control_state.reported_state == "FAILED":
                failure_code = "runtime_failed"
            elif control_state.reported_state == "STOPPED":
                failure_code = "worker_stopped_unexpectedly"
            else:
                status = self._read_process_status(record)
                if status is None:
                    failure_code = "process_status_unknown"
                elif status[0]:
                    failure_code = "worker_exited"
                elif status[1] == 0:
                    failure_code = "process_status_unknown"
                else:
                    return ConnectorSupervisorState.RUNNING

        _owner, result = self._run_cleanup_owner(
            record,
            mode="abnormal",
            block_if_startup=True,
            required_state=ConnectorSupervisorState.RUNNING,
            failure_code=failure_code,
            allow_absent=False,
        )
        return result

    def close_all(self) -> None:
        for connector_id in list(self._records):
            self.stop_worker(connector_id)

