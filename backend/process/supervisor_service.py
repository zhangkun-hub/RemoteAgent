"""Independent local process Supervisor with fail-closed recovery semantics."""

from __future__ import annotations

import base64
import ctypes
import logging
import os
import stat
import threading
import time
from contextlib import nullcontext
from dataclasses import dataclass
from datetime import timedelta
from enum import StrEnum
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4
from ctypes import wintypes

from sqlalchemy import select, update
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import sessionmaker

from backend.adapters.codex_cli import (
    CONTROLLED_FILE_ENV_ORDER,
    CodexCliPaths,
    CodexCliError,
    ControlledExecutionContext,
    PinnedCodexConfig,
    parse_codex_exec_argv,
    pin_validated_codex_config,
    validate_codex_exec_env,
)
from backend.adapters.codex_provider import resolve_provider
from backend.process.identity import process_identity_matches
from backend.process.ipc import (
    ExecutionLost,
    NamedPipe,
    OutputOverflowError,
    StdinBackpressure,
    SupervisorNotReady,
    WriteGateClosed,
    current_user_sid,
)
from backend.process.supervisor import ManagedProcess, ProcessSupervisor
from backend.process.windows_job import ProcessTreeTerminationUnconfirmed
from backend.process.stdio import (
    ExecutionSpool,
    MemoryBudget,
    OutputOverflow,
    SpoolStore,
    StdinController,
    StdioEndpoint,
    StreamBuffer,
)
from backend.services.db import transaction
from backend.services.project_service import ProjectService
from backend.services.project_change_service import capture_project_snapshot
from backend.services.project_write_authorization import (
    validate_project_write_task,
)
from backend.services.workspace_directory_guard import (
    PinnedDirectory,
    pin_directory,
)
from backend.services.runtime_write_gate import (
    GATE_ID,
    read_runtime_write_gate,
)
from backend.services.task_state_machine import TaskStateMachine, append_event
from backend.security.redaction import redact_text, secret_values_from_env
from backend.security.policy_runtime import (
    PolicyExecutionError,
    parse_policy_decision,
    validate_registered_decision,
)
from backend.security.policy_engine import (
    GENERIC_CODEX_READ_ONLY_PROFILE,
    GENERIC_CODEX_WORKSPACE_WRITE_PROFILE,
    PROJECT_FILE_CREATE_PROFILE,
    PROJECT_FILE_CREATE_RULE,
)
from backend.settings import Settings
from backend.storage.models import (
    ProjectFileOperation,
    ProjectFileOperationSet,
    Project,
    RuntimeWriteGate,
    Task,
    TaskEvent,
    Worker,
)
from backend.storage.models.base import utc_now

logger = logging.getLogger(__name__)


class SupervisorState(StrEnum):
    STARTING = "STARTING"
    RECOVERING = "RECOVERING"
    READY = "READY"
    DEGRADED = "DEGRADED"


@dataclass
class ExecutionRuntime:
    task_id: UUID
    execution_id: UUID
    job_id: UUID
    worker_id: str
    worker_instance_id: UUID
    controller: ProcessSupervisor
    process: ManagedProcess | None = None
    stopped: bool = False
    exit_code: int | None = None
    stdio: StdioEndpoint | None = None
    spool_dir: Path | None = None
    spool_quota: ExecutionSpool | None = None
    sandbox_mode: str | None = None
    write_admitted: bool = False
    controlled_file_operations: bool = False
    gate_epoch: int | None = None
    directory_pin: PinnedDirectory | None = None
    config_pin: PinnedCodexConfig | None = None


@dataclass(frozen=True)
class FileOperationLease:
    lease_id: UUID
    execution_id: UUID
    job_id: UUID
    task_id: UUID
    operation_id: UUID
    process_id: int
    gate_epoch: int


@dataclass(frozen=True)
class ValidatedCodexStart:
    invocation: object
    root_identity: tuple[int, ...] | None = None
    config_path: Path | None = None
    config_sha256: str | None = None


class _ExecutionStopUnconfirmed(RuntimeError):
    """A known workspace-write Job did not confirm process-tree stop."""


class SupervisorService:
    """Owns all RemoteAgent Job handles and serves authenticated local requests."""

    def __init__(self, session_factory: sessionmaker, settings: Settings):
        self.session_factory = session_factory
        self.settings = settings
        self.pipe = NamedPipe(settings.supervisor_pipe_name)
        self._state = SupervisorState.STARTING
        self._state_lock = threading.RLock()
        self._runtime_lock = threading.RLock()
        self._write_admission_lock = threading.Lock()
        self._write_gate_state = "closed"
        self._write_gate_epoch: int | None = None
        self._write_gate_updated_by: str | None = None
        self._write_gate_updated_at = None
        self._runtimes: dict[UUID, ExecutionRuntime] = {}
        self._file_operation_leases: dict[UUID, FileOperationLease] = {}
        self._spool_store = SpoolStore(
            settings.supervisor_spool_dir,
            settings.supervisor_spool_global_limit,
        )
        self._spool_store.scan_existing()
        self._memory_budget = MemoryBudget(settings.supervisor_output_memory_global_limit)
        self._stop = threading.Event()
        self._pipe_thread: threading.Thread | None = None
        self._mutex = None

    @property
    def state(self) -> SupervisorState:
        with self._state_lock:
            return self._state

    def _set_state(self, state: SupervisorState) -> None:
        with self._state_lock:
            self._state = state
        logger.info("Process Supervisor state=%s", state.value)

    def run_forever(self) -> None:
        self._acquire_single_instance()
        self._initialize_write_gate_closed()
        self._set_state(SupervisorState.RECOVERING)
        self._pipe_thread = threading.Thread(target=self._pipe_loop, name="remote-agent-supervisor-pipe", daemon=True)
        self._pipe_thread.start()
        self._recover_all()
        while not self._stop.wait(self.settings.supervisor_recovery_interval):
            if self.state == SupervisorState.DEGRADED:
                self._recover_all()
            else:
                self._monitor_workers()
        self._graceful_stop()

    def _pipe_loop(self) -> None:
        while not self._stop.is_set():
            try:
                self.pipe.serve_forever(self._dispatch)
            except Exception:
                self.pipe.ready.clear()
                self._set_state(SupervisorState.DEGRADED)
                logger.exception("Supervisor Named Pipe listener failed")
                if self._stop.wait(self.settings.supervisor_recovery_interval):
                    return
                try:
                    self.pipe = NamedPipe(self.settings.supervisor_pipe_name)
                except Exception:
                    logger.exception("Could not recreate Supervisor Named Pipe")

    def request_stop(self) -> None:
        self._set_state(SupervisorState.DEGRADED)
        self._stop.set()
        self.pipe.stop()

    def _acquire_single_instance(self) -> None:
        if os.name != "nt":
            raise OSError("The Process Supervisor service is Windows-only")
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.CreateMutexW.argtypes = [ctypes.c_void_p, wintypes.BOOL, wintypes.LPCWSTR]
        kernel32.CreateMutexW.restype = ctypes.c_void_p
        name = "Global\\RemoteAgent.ProcessSupervisor.Singleton"
        ctypes.set_last_error(0)
        handle = kernel32.CreateMutexW(None, True, name)
        if not handle:
            raise ctypes.WinError(ctypes.get_last_error())
        if ctypes.get_last_error() == 183:
            kernel32.CloseHandle(handle)
            raise RuntimeError("Another Process Supervisor instance is already running")
        self._mutex = (kernel32, handle)

    def _initialize_write_gate_closed(self) -> None:
        """Persist a closed gate before the Supervisor accepts work."""
        try:
            with self.session_factory() as db:
                with transaction(db):
                    row = db.get(RuntimeWriteGate, GATE_ID)
                    if row is None:
                        raise RuntimeError(
                            "Runtime write gate row is missing"
                        )
                    row.state = "closed"
                    row.epoch = int(row.epoch) + 1
                    row.updated_at = utc_now()
                    row.updated_by = "supervisor_start"
                    db.flush()
                    self._write_gate_epoch = row.epoch
                    self._write_gate_updated_by = row.updated_by
                    self._write_gate_updated_at = row.updated_at
        except Exception:
            self._write_gate_epoch = None
            self._write_gate_updated_by = "startup_failed"
            self._write_gate_updated_at = None
            logger.exception(
                "Could not persist closed Runtime Write Gate; writes remain disabled"
            )
        self._write_gate_state = "closed"

    def _write_gate_status(self) -> dict[str, Any]:
        with self.session_factory() as db:
            snapshot = read_runtime_write_gate(db)
        return {
            "state": "open" if snapshot.is_open else "closed",
            "epoch": snapshot.epoch,
            "updated_at": (
                snapshot.updated_at.isoformat()
                if snapshot.updated_at is not None
                else None
            ),
            "updated_by": snapshot.updated_by,
            "available": snapshot.available,
        }

    @staticmethod
    def _gate_actor() -> str:
        try:
            return f"windows-session:{current_user_sid()}"
        except Exception:
            return "supervisor-control"

    def _persist_gate_state(self, state: str) -> tuple[int, Any, str]:
        if state not in {"open", "closed"}:
            raise ValueError("Invalid Runtime Write Gate state")
        actor = self._gate_actor()
        now = utc_now()
        with self.session_factory() as db:
            with transaction(db):
                row = db.get(RuntimeWriteGate, GATE_ID)
                if row is None:
                    raise RuntimeError(
                        "Runtime write gate row is missing"
                    )
                row.state = state
                row.epoch = int(row.epoch) + 1
                row.updated_at = now
                row.updated_by = actor
                db.flush()
                epoch = int(row.epoch)
        return epoch, now, actor

    def _task_is_project_write(self, task: Task) -> bool:
        try:
            decision = parse_policy_decision(
                task.policy_decision_json
            )
        except PolicyExecutionError:
            return False
        return (
            decision.execution_profile_id
            in {
                GENERIC_CODEX_WORKSPACE_WRITE_PROFILE,
                PROJECT_FILE_CREATE_PROFILE,
            }
            and task.project_id is not None
        )

    def _record_gate_closed_tasks(self, epoch: int) -> None:
        with self.session_factory() as db:
            with transaction(db):
                tasks = list(
                    db.scalars(
                        select(Task).where(
                            Task.status.in_({"queued", "running"}),
                            Task.project_id.is_not(None),
                        )
                    )
                )
                for task in tasks:
                    if not self._task_is_project_write(task):
                        continue
                    if task.status == "queued":
                        append_event(
                            db,
                            task,
                            "task.write_gate_closed",
                            "Project write cancelled because Runtime Write Gate closed",
                            {"gate_epoch": epoch},
                        )
                        TaskStateMachine(db).transition(
                            task.id,
                            "cancelled",
                            "task.cancelled",
                            content="Project write cancelled before process start",
                            metadata={
                                "reason_code": "project_write_gate_closed",
                                "gate_epoch": epoch,
                            },
                        )
                        continue
                    requested = db.scalar(
                        select(TaskEvent.id)
                        .where(
                            TaskEvent.task_id == task.id,
                            TaskEvent.event_type
                            == "task.cancel_requested",
                        )
                        .limit(1)
                    )
                    if requested is None:
                        append_event(
                            db,
                            task,
                            "task.cancel_requested",
                            "Project write cancellation requested because Runtime Write Gate closed",
                            {
                                "reason_code": "project_write_gate_closed",
                                "gate_epoch": epoch,
                            },
                        )

    def _write_gate_set(self, open_gate: bool) -> dict[str, Any]:
        state = "open" if open_gate else "closed"
        with self._write_admission_lock:
            if open_gate:
                epoch, now, actor = self._persist_gate_state(state)
                self._write_gate_state = state
                self._write_gate_epoch = epoch
                self._write_gate_updated_by = actor
                self._write_gate_updated_at = now
                return {
                    "state": state,
                    "epoch": epoch,
                    "updated_at": now.isoformat(),
                    "updated_by": actor,
                }

            # Closing blocks launches even if durable persistence fails.
            self._write_gate_state = "closed"
            try:
                epoch, now, actor = self._persist_gate_state(state)
            except Exception:
                self._write_gate_epoch = None
                raise
            self._write_gate_epoch = epoch
            self._write_gate_updated_by = actor
            self._write_gate_updated_at = now
            try:
                self._record_gate_closed_tasks(epoch)
            except Exception:
                logger.exception(
                    "Could not persist write-gate cancellation events; "
                    "new launches remain blocked"
                )
            with self._runtime_lock:
                runtimes = [
                    runtime
                    for runtime in self._runtimes.values()
                    if runtime.write_admitted
                    and not runtime.stopped
                ]

        # The launch gate is durable and closed before terminating jobs.
        for runtime in runtimes:
            try:
                self._terminate_execution(
                    runtime.execution_id,
                    runtime.job_id,
                    1,
                )
            except _ExecutionStopUnconfirmed:
                logger.exception(
                    "Could not confirm write-gate stop execution_id=%s",
                    runtime.execution_id,
                )
            except Exception:
                self._set_state(SupervisorState.DEGRADED)
                logger.exception(
                    "Infrastructure failure while closing Runtime Write Gate execution_id=%s",
                    runtime.execution_id,
                )
        return {
            "state": state,
            "epoch": epoch,
            "updated_at": now.isoformat(),
            "updated_by": actor,
        }

    def _dispatch(self, request: dict[str, Any], client_pid: int) -> dict[str, Any]:
        command = request.get("operation")
        if command == "health":
            return {"state": self.state.value}
        if command == "write_gate_status":
            return self._write_gate_status()
        if command == "file_operation_authorize":
            if self.state != SupervisorState.READY:
                return {
                    "authorized": False,
                    "reason": "supervisor_not_ready",
                }
            return self._authorize_file_operation(request)
        if command == "file_operation_lease_acquire":
            if self.state != SupervisorState.READY:
                return {
                    "leased": False,
                    "reason": "supervisor_not_ready",
                }
            return self._acquire_file_operation_lease(request)
        if command == "file_operation_lease_release":
            return self._release_file_operation_lease(request)
        if command == "file_operation_owner_status":
            return self._file_operation_owner_status(request)
        if command in {"write_gate_open", "write_gate_close"}:
            if self.state != SupervisorState.READY:
                raise SupervisorNotReady(
                    f"Supervisor is {self.state.value}"
                )
            if command == "write_gate_open":
                return self._write_gate_set(True)
            return self._write_gate_set(False)
        if command == "shutdown":
            raise PermissionError("Supervisor shutdown is controlled by its process host")
        if self.state != SupervisorState.READY:
            raise SupervisorNotReady(f"Supervisor is {self.state.value}")
        worker, task, execution_id, job_id = self._authorize(request, client_pid)
        try:
            if command == "start":
                return self._start_process(worker, task, execution_id, job_id, request)
            if command == "process_status":
                return self._process_status(execution_id)
            if command == "execution_status":
                return self._execution_status(execution_id, job_id)
            if command == "terminate":
                return self._terminate_execution(execution_id, job_id, int(request.get("exit_code", 1)))
            if command == "stop_execution":
                return self._stop_execution(execution_id, job_id)
            if command == "execution_finished":
                return self._acknowledge_finished(execution_id)
            if command == "write_stdin":
                return self._write_stdin(execution_id, request)
            if command == "close_stdin":
                return self._close_stdin(execution_id)
            if command == "stdin_flush":
                return self._flush_stdin(execution_id, request)
            if command == "stdin_status":
                return self._stdin_status(execution_id)
            if command == "read_output":
                return self._read_output(execution_id, request)
            if command == "active_processes":
                return self._active_processes(execution_id, job_id)
            raise ValueError("Unsupported Supervisor operation")
        except StdinBackpressure:
            raise
        except OutputOverflowError:
            raise
        except WriteGateClosed:
            raise
        except (PermissionError, ValueError):
            raise
        except _ExecutionStopUnconfirmed:
            raise
        except SQLAlchemyError:
            self._set_state(SupervisorState.DEGRADED)
            raise
        except (OSError, RuntimeError):
            self._set_state(SupervisorState.DEGRADED)
            raise

    def _authorize_file_operation(
        self,
        request: dict[str, Any],
    ) -> dict[str, Any]:
        try:
            execution_id = UUID(str(request["execution_id"]))
            job_id = UUID(str(request["job_id"]))
            process_id = int(request["process_id"])
        except (KeyError, TypeError, ValueError):
            return {
                "authorized": False,
                "reason": "invalid_file_operation_identity",
            }
        if process_id <= 0:
            return {
                "authorized": False,
                "reason": "invalid_file_operation_identity",
            }
        with self._runtime_lock:
            runtime = self._runtimes.get(execution_id)
            if (
                runtime is None
                or runtime.stopped
                or runtime.job_id != job_id
                or not runtime.write_admitted
                or not runtime.controlled_file_operations
                or not runtime.controller.contains_process(process_id)
            ):
                return {
                    "authorized": False,
                    "reason": "execution_or_job_mismatch",
                }
            task_id = runtime.task_id
            gate_epoch = runtime.gate_epoch
        with self._write_admission_lock:
            if self._write_gate_state != "open":
                return {
                    "authorized": False,
                    "reason": "write_gate_closed",
                }
            try:
                with self.session_factory() as db:
                    snapshot = read_runtime_write_gate(db)
                    task = db.get(Task, task_id)
                    stop_event = db.scalar(
                        select(TaskEvent.id).where(
                            TaskEvent.task_id == task_id,
                            TaskEvent.event_type.in_(
                                {
                                    "task.cancel_requested",
                                    "process.stop_requested",
                                }
                            ),
                        )
                    )
                    if (
                        not snapshot.is_open
                        or snapshot.epoch != self._write_gate_epoch
                        or snapshot.epoch != gate_epoch
                        or task is None
                        or task.status != "running"
                        or stop_event is not None
                    ):
                        return {
                            "authorized": False,
                            "reason": "execution_stopping",
                        }
                    return {
                        "authorized": True,
                        "task_id": str(task.id),
                        "project_id": (
                            str(task.project_id)
                            if task.project_id is not None
                            else None
                        ),
                        "execution_id": str(execution_id),
                        "job_id": str(job_id),
                        "gate_epoch": snapshot.epoch,
                    }
            except SQLAlchemyError:
                return {
                    "authorized": False,
                    "reason": "gate_state_unavailable",
                }

    def _acquire_file_operation_lease(
        self,
        request: dict[str, Any],
    ) -> dict[str, Any]:
        try:
            execution_id = UUID(str(request["execution_id"]))
            job_id = UUID(str(request["job_id"]))
            operation_id = UUID(str(request["operation_id"]))
            process_id = int(request["process_id"])
        except (KeyError, TypeError, ValueError):
            return {
                "leased": False,
                "reason": "invalid_lease_identity",
            }
        if process_id <= 0:
            return {
                "leased": False,
                "reason": "invalid_lease_identity",
            }
        with self._write_admission_lock:
            if self._write_gate_state != "open":
                return {
                    "leased": False,
                    "reason": "write_gate_closed",
                }
            with self._runtime_lock:
                runtime = self._runtimes.get(execution_id)
                if (
                    runtime is None
                    or runtime.stopped
                    or runtime.job_id != job_id
                    or not runtime.write_admitted
                    or not runtime.controlled_file_operations
                    or not runtime.controller.contains_process(process_id)
                ):
                    return {
                        "leased": False,
                        "reason": "execution_or_job_mismatch",
                    }
                task_id = runtime.task_id
                runtime_gate_epoch = runtime.gate_epoch
            try:
                with self.session_factory() as db:
                    snapshot = read_runtime_write_gate(db)
                    task = db.get(Task, task_id)
                    stop_event = db.scalar(
                        select(TaskEvent.id).where(
                            TaskEvent.task_id == task_id,
                            TaskEvent.event_type.in_(
                                {
                                    "task.cancel_requested",
                                    "process.stop_requested",
                                    "process.stop_confirmed",
                                }
                            ),
                        )
                    )
                    operation_exists = db.scalar(
                        select(ProjectFileOperation.id)
                        .join(
                            ProjectFileOperationSet,
                            ProjectFileOperationSet.id
                            == ProjectFileOperation.operation_set_id,
                        )
                        .where(
                            ProjectFileOperation.id == operation_id,
                            ProjectFileOperationSet.task_id == task_id,
                        )
                    )
                    if (
                        not snapshot.is_open
                        or snapshot.epoch != self._write_gate_epoch
                        or snapshot.epoch != runtime_gate_epoch
                        or task is None
                        or task.status != "running"
                        or stop_event is not None
                        or operation_exists is None
                    ):
                        return {
                            "leased": False,
                            "reason": "execution_stopping",
                        }
                    if any(
                        lease.execution_id == execution_id
                        and lease.operation_id == operation_id
                        and lease.job_id == job_id
                        for lease in self._file_operation_leases.values()
                    ):
                        return {
                            "leased": False,
                            "reason": "operation_in_progress",
                        }
                    lease = FileOperationLease(
                        lease_id=uuid4(),
                        execution_id=execution_id,
                        job_id=job_id,
                        task_id=task_id,
                        operation_id=operation_id,
                        process_id=process_id,
                        gate_epoch=snapshot.epoch,
                    )
                    self._file_operation_leases[
                        lease.lease_id
                    ] = lease
                    return {
                        "leased": True,
                        "lease_id": str(lease.lease_id),
                        "execution_id": str(execution_id),
                        "job_id": str(job_id),
                        "task_id": str(task_id),
                        "operation_id": str(operation_id),
                        "process_id": process_id,
                        "gate_epoch": snapshot.epoch,
                    }
            except SQLAlchemyError:
                return {
                    "leased": False,
                    "reason": "gate_state_unavailable",
                }

    def _release_file_operation_lease(
        self,
        request: dict[str, Any],
    ) -> dict[str, Any]:
        try:
            lease_id = UUID(str(request["lease_id"]))
            execution_id = UUID(str(request["execution_id"]))
            job_id = UUID(str(request["job_id"]))
            operation_id = UUID(str(request["operation_id"]))
            process_id = int(request["process_id"])
        except (KeyError, TypeError, ValueError):
            return {"released": False, "reason": "invalid_lease_identity"}
        with self._write_admission_lock:
            lease = self._file_operation_leases.get(lease_id)
            if (
                lease is None
                or lease.execution_id != execution_id
                or lease.job_id != job_id
                or lease.operation_id != operation_id
                or lease.process_id != process_id
            ):
                return {
                    "released": False,
                    "reason": "lease_invalid_or_expired",
                }
            self._file_operation_leases.pop(lease_id, None)
            return {"released": True}

    def _clear_file_operation_leases(
        self,
        execution_id: UUID,
    ) -> None:
        with self._write_admission_lock:
            stale = [
                lease_id
                for lease_id, lease in self._file_operation_leases.items()
                if lease.execution_id == execution_id
            ]
            for lease_id in stale:
                self._file_operation_leases.pop(lease_id, None)

    def _file_operation_owner_status(
        self,
        request: dict[str, Any],
    ) -> dict[str, Any]:
        try:
            execution_id = UUID(str(request["execution_id"]))
            job_id = UUID(str(request["job_id"]))
            caller_pid = int(request["process_id"])
            owner_pid = int(request["owner_pid"])
        except (KeyError, TypeError, ValueError):
            return {"active": None, "reason": "invalid_owner_identity"}
        if caller_pid <= 0 or owner_pid <= 0:
            return {"active": None, "reason": "invalid_owner_identity"}
        if self.state != SupervisorState.READY:
            return {"active": None, "reason": "supervisor_not_ready"}
        with self._runtime_lock:
            runtime = self._runtimes.get(execution_id)
            if runtime is None or runtime.stopped:
                return {"active": False, "reason": "execution_stopped"}
            if runtime.job_id != job_id:
                return {"active": None, "reason": "execution_job_mismatch"}
            if not runtime.controller.contains_process(caller_pid):
                return {"active": None, "reason": "caller_not_in_job"}
            return {
                "active": runtime.controller.contains_process(
                    owner_pid
                ),
                "reason": (
                    "owner_active"
                    if runtime.controller.contains_process(owner_pid)
                    else "owner_not_active"
                ),
            }

    def _authorize(self, request: dict[str, Any], client_pid: int):
        try:
            worker_id = str(request["worker_id"])
            instance_id = UUID(str(request["instance_id"]))
            task_id = UUID(str(request["task_id"]))
            execution_id = UUID(str(request["execution_id"]))
            job_id = UUID(str(request["job_id"]))
            supplied_pid = int(request["process_id"])
        except (KeyError, ValueError, TypeError) as exc:
            raise PermissionError("Invalid Worker identity or execution context") from exc
        if supplied_pid != client_pid:
            raise PermissionError("IPC client PID does not match the claimed Worker PID")
        with self.session_factory() as db:
            worker = db.scalar(
                select(Worker).where(
                    Worker.worker_id == worker_id,
                    Worker.instance_id == instance_id,
                )
            )
            if (
                worker is None
                or worker.process_id != client_pid
                or worker.current_task_id != task_id
                or process_identity_matches(client_pid, worker.process_started_at) is not True
            ):
                raise PermissionError("IPC client is not the registered Worker instance")
            task = db.get(Task, task_id)
            if (
                task is None
                or task.status != "running"
                or task.execution_backend != "local"
            ):
                raise ExecutionLost("Task is no longer running")
            event = db.scalar(
                select(TaskEvent)
                .where(TaskEvent.task_id == task_id, TaskEvent.event_type == "execution.created")
                .order_by(TaskEvent.sequence.desc())
                .limit(1)
            )
            metadata = event.metadata_json if event else None
            if not isinstance(metadata, dict):
                raise PermissionError("Task has no durable execution identity")
            if metadata.get("execution_id") != str(execution_id) or metadata.get("job_id") != str(job_id):
                raise PermissionError("Execution identity does not match the task event ledger")
            return worker, task, execution_id, job_id

    @staticmethod
    def _job_name(job_id: UUID) -> str:
        return f"Global\\RemoteAgent.{job_id}"

    @staticmethod
    def _same_path(left: str | None, right: str | None) -> bool:
        if not left or not right:
            return False
        return os.path.normcase(os.path.normpath(left)) == os.path.normcase(
            os.path.normpath(right)
        )

    def _validate_codex_start(
        self,
        task: Task,
        command: list[str],
        cwd: str | None,
        env: dict[str, str] | None,
        execution_id: UUID,
        job_id: UUID,
    ):
        candidate = (
            len(command) >= 3
            and Path(command[1]).name.casefold() == "codex.js"
            and command[2] == "exec"
        ) or (
            len(command) >= 2
            and Path(command[0]).name.casefold() in {"codex", "codex.exe"}
            and command[1] == "exec"
        )
        if not candidate:
            return None
        try:
            invocation = parse_codex_exec_argv(command)
            spec = resolve_provider(self.settings)
            CodexCliPaths(
                node_exe=spec.node_exe,
                js_entry=spec.js_entry,
                codex_home=spec.home,
                expected_version=spec.expected_version,
            ).verify_version()
            if not command or not self._same_path(command[0], spec.node_exe):
                raise CodexCliError("Unexpected Codex executable")
            if len(command) < 2 or not self._same_path(command[1], spec.js_entry):
                raise CodexCliError("Unexpected Codex entry point")
            for value, expected, label in (
                (command[0], spec.node_exe, "Node executable"),
                (command[1], spec.js_entry, "Codex entry point"),
            ):
                path = Path(value)
                expected_path = Path(expected)
                if not path.is_file() or not expected_path.is_file():
                    raise CodexCliError(f"{label} is missing")
                resolved = path.resolve(strict=True)
                expected_resolved = expected_path.resolve(strict=True)
                if not self._same_path(
                    str(resolved),
                    str(expected_resolved),
                ):
                    raise CodexCliError(
                        f"{label} resolved to an unexpected path"
                    )
                info = os.lstat(resolved)
                if os.name == "nt" and (
                    getattr(info, "st_file_attributes", 0)
                    & getattr(
                        stat,
                        "FILE_ATTRIBUTE_REPARSE_POINT",
                        0x400,
                    )
                ):
                    raise CodexCliError(
                        f"{label} must not be a reparse point"
                    )
            if not self._same_path(invocation.cwd, cwd):
                raise CodexCliError("Codex -C does not match Supervisor cwd")
            validate_codex_exec_env(
                env,
                expected_codex_home=spec.home,
                require_controlled_file_environment=bool(
                    invocation.controlled_file_operations
                ),
            )
            if (
                invocation.controlled_file_operations
                and invocation.controlled_file_env_vars
                != CONTROLLED_FILE_ENV_ORDER
            ):
                raise CodexCliError(
                    "Controlled file-operation MCP environment mismatch"
                )
        except CodexCliError as exc:
            raise PermissionError(str(exc)) from None

        try:
            decision = parse_policy_decision(task.policy_decision_json)
            validate_registered_decision(decision)
        except PolicyExecutionError as exc:
            raise PermissionError(
                "Codex task has no valid PolicyDecision"
            ) from exc
        controlled_file_create = (
            decision.rule_id == PROJECT_FILE_CREATE_RULE.rule_id
        )
        if controlled_file_create:
            if decision.execution_profile_id != PROJECT_FILE_CREATE_PROFILE:
                raise PermissionError(
                    "Controlled file creation profile mismatch"
                )
            if invocation.sandbox != "read-only":
                raise PermissionError(
                    "Controlled file creation requires a read-only "
                    "Codex main process"
                )
            if not invocation.controlled_file_operations:
                raise PermissionError(
                    "Controlled file creation requires the dedicated MCP"
                )
        elif (
            decision.execution_profile_id
            == GENERIC_CODEX_WORKSPACE_WRITE_PROFILE
        ):
            if invocation.sandbox != "workspace-write":
                raise PermissionError(
                    "Generic workspace-write profile requires "
                    "workspace-write"
                )
            if invocation.controlled_file_operations:
                raise PermissionError(
                    "Generic workspace-write cannot use the controlled "
                    "file-operation MCP"
                )
        elif (
            decision.execution_profile_id
            == GENERIC_CODEX_READ_ONLY_PROFILE
        ):
            if invocation.sandbox != "read-only":
                raise PermissionError(
                    "Generic read-only profile requires read-only"
                )
            if invocation.controlled_file_operations:
                raise PermissionError(
                    "Generic read-only tasks cannot carry controlled "
                    "file operations"
                )
            return ValidatedCodexStart(
                invocation=invocation,
            )
        else:
            raise PermissionError(
                "Task PolicyDecision does not authorize this Codex profile"
            )
        if task.project_id is None:
            raise PermissionError(
                "Project write execution requires a Project task"
            )
        if invocation.controlled_file_operations:
            try:
                expected_environment = ControlledExecutionContext(
                    execution_id=execution_id,
                    job_id=job_id,
                    task_id=task.id,
                    database_url=self.settings.database_url,
                    supervisor_pipe_name=(
                        self.settings.supervisor_pipe_name
                    ),
                ).environment()
            except CodexCliError as exc:
                raise PermissionError(str(exc)) from None
            for key, expected in expected_environment.items():
                if env.get(key) != expected:
                    raise PermissionError(
                        "Controlled file execution environment mismatch"
                    )
        with self.session_factory() as db:
            revalidated = validate_project_write_task(
                db,
                self.settings,
                task,
                require_approval_binding=True,
            )
            if not revalidated.authorized or revalidated.project is None:
                raise PermissionError(
                    revalidated.reason_code
                    or "Project write revalidation failed"
                )
            try:
                root = ProjectService(
                    db,
                    self.settings,
                ).validate_usable_path(revalidated.project)
            except Exception as exc:
                raise PermissionError(
                    "Project path failed write validation"
                ) from exc
        if (
            revalidated.snapshot is None
            or not revalidated.snapshot.root_identity
        ):
            raise PermissionError(
                "Project write has no verified root identity"
            )
        config_path = (
            Path(spec.home) / "config.toml"
        )
        config_pin: PinnedCodexConfig | None = None
        try:
            config_pin = pin_validated_codex_config(
                config_path,
                settings=self.settings,
                spec=spec,
            )
            config_sha256 = config_pin.sha256
        except CodexCliError as exc:
            raise PermissionError(str(exc)) from None
        finally:
            if config_pin is not None:
                config_pin.close()
        if not self._same_path(str(root), cwd):
            raise PermissionError(
                "Codex cwd does not match the managed Project root"
            )
        return ValidatedCodexStart(
            invocation=invocation,
            root_identity=tuple(
                revalidated.snapshot.root_identity
            ),
            config_path=config_path,
            config_sha256=config_sha256,
        )

    def _start_process(self, worker, task, execution_id: UUID, job_id: UUID, request: dict[str, Any]):
        if self.state != SupervisorState.READY:
            raise SupervisorNotReady(f"Supervisor is {self.state.value}")
        if self._has_execution_event(task.id, execution_id, job_id, "process.stop_confirmed"):
            raise PermissionError("Execution already has durable process.stop_confirmed evidence")
        command = request.get("argv")
        cwd = request.get("cwd")
        env = request.get("env")
        if not isinstance(command, list) or not command or any(not isinstance(x, str) for x in command):
            raise ValueError("command must be a non-empty list of strings")
        if env is not None and (not isinstance(env, dict) or any(not isinstance(k, str) or not isinstance(v, str) for k, v in env.items())):
            raise ValueError("env must map strings to strings")
        validated = self._validate_codex_start(
            task,
            command,
            cwd,
            env,
            execution_id,
            job_id,
        )
        invocation = (
            validated.invocation
            if validated is not None
            else None
        )
        is_write = bool(
            invocation is not None
            and (
                invocation.sandbox == "workspace-write"
                or invocation.controlled_file_operations
            )
        )
        redaction_secrets = secret_values_from_env(env)
        stdio_endpoint = None
        admission_context = (
            self._write_admission_lock
            if is_write
            else nullcontext()
        )
        with admission_context:
            gate_epoch = None
            pinned_directory: PinnedDirectory | None = None
            pinned_config: PinnedCodexConfig | None = None
            if is_write:
                with self.session_factory() as db:
                    gate = read_runtime_write_gate(db)
                if (
                    self._write_gate_state != "open"
                    or not gate.is_open
                    or gate.epoch != self._write_gate_epoch
                ):
                    raise WriteGateClosed(
                        "Runtime Write Gate is closed or stale"
                    )
                gate_epoch = gate.epoch
                try:
                    pinned_directory = pin_directory(
                        Path(cwd or ""),
                        expected=Path(cwd or ""),
                    )
                    if (
                        not self._same_path(
                            str(pinned_directory.path),
                            cwd,
                        )
                        or tuple(pinned_directory.identity)
                        != validated.root_identity
                    ):
                        raise PermissionError(
                            "Project root identity changed after validation"
                        )
                    if (
                        validated.config_path is None
                        or validated.config_sha256 is None
                    ):
                        raise PermissionError(
                            "Verified Codex config identity is missing"
                        )
                    pinned_config = PinnedCodexConfig(
                        validated.config_path
                    )
                    if (
                        pinned_config.sha256
                        != validated.config_sha256
                    ):
                        raise PermissionError(
                            "Codex config hash changed after validation"
                        )
                except Exception:
                    if pinned_directory is not None:
                        pinned_directory.close()
                    if pinned_config is not None:
                        pinned_config.close()
                    raise
                self._append_execution_event(
                    task.id,
                    execution_id,
                    job_id,
                    "execution.write_admitted",
                    metadata={"gate_epoch": gate_epoch},
                )
            try:
                with self._runtime_lock:
                    if execution_id in self._runtimes:
                        raise RuntimeError("This execution already has a process runtime")
                    self._append_execution_event(
                        task.id,
                        execution_id,
                        job_id,
                        "process.start_requested",
                        metadata={
                            "worker_id": worker.worker_id,
                            "worker_instance_id": str(worker.instance_id),
                            **(
                                {
                                    "sandbox_mode": invocation.sandbox,
                                    "gate_epoch": gate_epoch,
                                }
                                if is_write
                                else {}
                            ),
                        },
                    )
                    controller = ProcessSupervisor(job_name=self._job_name(job_id))
                    runtime = ExecutionRuntime(
                        task.id,
                        execution_id,
                        job_id,
                        worker.worker_id,
                        worker.instance_id,
                        controller,
                        sandbox_mode=(
                            invocation.sandbox
                            if invocation is not None
                            else None
                        ),
                        write_admitted=is_write,
                        controlled_file_operations=bool(
                            invocation is not None
                            and invocation.controlled_file_operations
                        ),
                        gate_epoch=gate_epoch,
                        directory_pin=pinned_directory,
                        config_pin=pinned_config,
                    )
                    pinned_directory = None
                    pinned_config = None
                    self._runtimes[execution_id] = runtime

                    def persist_process_identity(managed) -> None:
                        if not is_write:
                            return
                        pin_identity = (
                            list(runtime.directory_pin.identity)
                            if runtime.directory_pin is not None
                            else None
                        )
                        self._append_execution_event(
                            task.id,
                            execution_id,
                            job_id,
                            "process.process_created",
                            metadata={
                                "pid": managed.process_id,
                                "process_started_at": (
                                    managed.process_started_at.isoformat()
                                ),
                                "sandbox_mode": runtime.sandbox_mode,
                                "gate_epoch": gate_epoch,
                                "project_root_identity": pin_identity,
                            },
                        )

                    try:
                        controller.create_job()
                        self._append_execution_event(
                            task.id,
                            execution_id,
                            job_id,
                            "process.job_created",
                        )
                        stdio_endpoint = None
                        if request.get("stdio") is True:
                            runtime.spool_dir = self._spool_store.create_execution_dir(str(execution_id))
                            runtime.spool_quota = ExecutionSpool(
                                self.settings.supervisor_output_execution_limit,
                                self._spool_store,
                            )
                            stdout = StreamBuffer(
                                "stdout",
                                runtime.spool_dir / "stdout.bin",
                                self.settings.supervisor_output_memory_limit,
                                runtime.spool_quota,
                                memory_budget=self._memory_budget,
                            )
                            stderr = StreamBuffer(
                                "stderr",
                                runtime.spool_dir / "stderr.bin",
                                self.settings.supervisor_output_memory_limit,
                                runtime.spool_quota,
                                memory_budget=self._memory_budget,
                            )
                            stdio_endpoint = StdioEndpoint(
                                stdout,
                                stderr,
                                StdinController(self.settings.supervisor_stdin_max_pending),
                                overflow_callback=lambda stream, eid=execution_id: self._handle_output_overflow(eid, stream),
                                redaction_secrets=redaction_secrets,
                            )
                            runtime.stdio = stdio_endpoint
                        runtime.process = controller.start(
                            command,
                            cwd=cwd,
                            env=env,
                            stdio_endpoint=stdio_endpoint,
                            before_resume=(
                                persist_process_identity
                                if is_write
                                else None
                            ),
                        )
                        self._append_execution_event(
                            task.id,
                            execution_id,
                            job_id,
                            "process.started",
                            metadata={
                                "pid": runtime.process.process_id,
                                "process_started_at": runtime.process.process_started_at.isoformat(),
                                **(
                                    {
                                        "sandbox_mode": runtime.sandbox_mode,
                                        "gate_epoch": gate_epoch,
                                    }
                                    if is_write
                                    else {}
                                ),
                            },
                        )
                        return {
                            "pid": runtime.process.process_id,
                            "process_started_at": runtime.process.process_started_at.isoformat(),
                        }
                    except Exception as exc:
                        self._set_state(SupervisorState.DEGRADED)
                        try:
                            controller.close()
                        except Exception:
                            logger.exception(
                                "Could not confirm failed process launch cleanup execution_id=%s",
                                execution_id,
                            )
                        if stdio_endpoint is not None:
                            try:
                                stdio_endpoint.finalize()
                            except Exception:
                                logger.exception(
                                    "Could not finalize failed stdio cleanup execution_id=%s",
                                    execution_id,
                                )
                        if runtime.spool_quota is not None:
                            runtime.spool_quota.remove_all()
                            runtime.spool_quota = None
                        if runtime.spool_dir is not None:
                            SpoolStore.remove_execution_dir(runtime.spool_dir)
                            runtime.spool_dir = None
                        if runtime.directory_pin is not None:
                            runtime.directory_pin.close()
                            runtime.directory_pin = None
                        if runtime.config_pin is not None:
                            runtime.config_pin.close()
                            runtime.config_pin = None
                        if is_write:
                            try:
                                self._append_execution_event(
                                    task.id,
                                    execution_id,
                                    job_id,
                                    "execution.write_aborted",
                                    metadata={
                                        "gate_epoch": gate_epoch,
                                        "reason_code": "process_start_failed",
                                    },
                                )
                            except Exception:
                                logger.exception(
                                    "Could not persist write launch abort execution_id=%s",
                                    execution_id,
                                )
                        safe_message = redact_text(str(exc), redaction_secrets)
                        if safe_message != str(exc):
                            raise RuntimeError(safe_message) from None
                        raise
            finally:
                if pinned_directory is not None:
                    pinned_directory.close()
                if pinned_config is not None:
                    pinned_config.close()

    def _process_status(self, execution_id: UUID) -> dict[str, Any]:
        runtime = self._runtimes.get(execution_id)
        if runtime is None or runtime.process is None:
            raise ExecutionLost("Execution has no active process")
        if runtime.stopped:
            return {
                "stopped": True,
                "state": "succeeded" if runtime.exit_code == 0 else "failed",
                "exit_code": runtime.exit_code,
                "active_process_count": 0,
            }
        if runtime.process.process.poll() is None:
            return {"stopped": False, "active_process_count": runtime.controller.active_job_processes}
        runtime.exit_code = runtime.process.process.returncode
        if runtime.controller.active_job_processes:
            self._append_execution_event(runtime.task_id, runtime.execution_id, runtime.job_id, "process.stop_requested", content="Root process exited with descendants still active")
        runtime.controller.wait(runtime.process, timeout_seconds=self.settings.supervisor_operation_timeout)
        runtime.stopped = True
        return {
            "stopped": True,
            "state": "succeeded" if runtime.exit_code == 0 else "failed",
            "exit_code": runtime.exit_code,
            "active_process_count": 0,
        }

    def _stdio_runtime(self, execution_id: UUID) -> ExecutionRuntime:
        runtime = self._runtimes.get(execution_id)
        if runtime is None or runtime.stdio is None:
            raise ExecutionLost("Execution has no stdio channel")
        return runtime

    def _write_stdin(self, execution_id: UUID, request: dict[str, Any]) -> dict[str, Any]:
        runtime = self._stdio_runtime(execution_id)
        try:
            data = base64.b64decode(request["data_b64"], validate=True)
        except (KeyError, ValueError) as exc:
            raise ValueError("Invalid stdin payload") from exc
        try:
            accepted = runtime.stdio.write_stdin(data)
        except RuntimeError as exc:
            raise ValueError(str(exc)) from exc
        if not accepted:
            raise StdinBackpressure("stdin queue is full")
        return {"accepted": True, "pending": runtime.stdio.stdin.pending}

    def _close_stdin(self, execution_id: UUID) -> dict[str, Any]:
        runtime = self._stdio_runtime(execution_id)
        runtime.stdio.close_stdin()
        return {"closed": True}

    def _flush_stdin(self, execution_id: UUID, request: dict[str, Any]) -> dict[str, Any]:
        runtime = self._stdio_runtime(execution_id)
        timeout = float(request.get("timeout", self.settings.supervisor_stdin_flush_timeout))
        return runtime.stdio.flush_stdin(timeout)

    def _stdin_status(self, execution_id: UUID) -> dict[str, Any]:
        runtime = self._stdio_runtime(execution_id)
        return runtime.stdio.stdin_status()

    def _read_output(self, execution_id: UUID, request: dict[str, Any]) -> dict[str, Any]:
        runtime = self._stdio_runtime(execution_id)
        stream = request.get("stream")
        if stream not in ("stdout", "stderr"):
            raise ValueError("stream must be 'stdout' or 'stderr'")
        after_seq = int(request.get("after_seq", 0))
        max_bytes = int(request.get("max_bytes", self.settings.supervisor_output_chunk_size))
        if after_seq < 0:
            raise ValueError("after_seq must be non-negative")
        if not 1 <= max_bytes <= self.settings.supervisor_output_chunk_size:
            raise ValueError("max_bytes is outside the configured output chunk limit")
        try:
            sequence, data, eof = runtime.stdio.read_stream(stream, after_seq, max_bytes)
        except OutputOverflow as exc:
            raise OutputOverflowError(str(exc)) from exc
        return {
            "stream": stream,
            "sequence": sequence,
            "data_b64": base64.b64encode(data).decode("ascii"),
            "eof": eof,
        }

    def _active_processes(self, execution_id: UUID, job_id: UUID) -> dict[str, Any]:
        runtime = self._runtimes.get(execution_id)
        if runtime is not None:
            return {"count": runtime.controller.active_job_processes}
        try:
            count = ProcessSupervisor.recover_named_job(self._job_name(job_id), terminate=False)
        except OSError as exc:
            if getattr(exc, "winerror", None) == 2:
                # The Job was never created, so no supervised process exists.
                return {"count": 0}
            raise
        return {"count": count}

    def _handle_output_overflow(self, execution_id: UUID, stream: str) -> None:
        def handler() -> None:
            try:
                runtime = self._runtimes.get(execution_id)
                if runtime is None or runtime.stopped:
                    return
                self._append_execution_event(
                    runtime.task_id,
                    runtime.execution_id,
                    runtime.job_id,
                    "process.output_overflow",
                    metadata={"stream": stream},
                )
                runtime.controller.close()
                runtime.stopped = True
                if runtime.process is not None:
                    runtime.exit_code = runtime.process.process.returncode
                self._record_stop_confirmed(
                    runtime.task_id,
                    runtime.execution_id,
                    runtime.job_id,
                    reason="output_overflow",
                )
            except Exception:
                self._set_state(SupervisorState.DEGRADED)
                logger.exception("Output overflow handling failed execution_id=%s", execution_id)

        threading.Thread(
            target=handler,
            name="remote-agent-output-overflow",
            daemon=True,
        ).start()

    def _execution_status(self, execution_id: UUID, job_id: UUID) -> dict[str, Any]:
        runtime = self._runtimes.get(execution_id)
        if runtime is not None:
            if runtime.stopped:
                return {"active": False, "confirmed": True}
            return {"active": bool(runtime.controller.active_job_processes), "confirmed": True}
        active = ProcessSupervisor.recover_named_job(self._job_name(job_id), terminate=False)
        return {"active": active > 0, "confirmed": active == 0}

    def _task_id_is_workspace_write(self, task_id: UUID) -> bool:
        with self.session_factory() as db:
            task = db.get(Task, task_id)
            return bool(
                task is not None
                and self._task_is_project_write(task)
            )

    def _raise_execution_stop_unconfirmed(
        self,
        *,
        task_id: UUID,
        execution_id: UUID,
        job_id: UUID,
        reason_code: str,
        cause: Exception | None = None,
    ) -> None:
        # Event persistence failures are infrastructure failures and are not
        # swallowed here. Only a known write-execution stop failure becomes
        # an execution-scoped exception.
        self._append_execution_event(
            task_id,
            execution_id,
            job_id,
            "process.stop_unconfirmed",
            metadata={"reason_code": reason_code},
        )
        raise _ExecutionStopUnconfirmed(
            f"workspace-write stop unconfirmed: {reason_code}"
        ) from cause

    def _terminate_execution(self, execution_id: UUID, job_id: UUID, exit_code: int) -> dict[str, Any]:
        runtime = self._runtimes.get(execution_id)
        task_id = (
            runtime.task_id
            if runtime is not None
            else self._task_id_for_execution(execution_id)
        )
        is_write = (
            runtime.write_admitted
            if runtime is not None
            else self._task_id_is_workspace_write(task_id)
        )
        self._append_execution_event(
            task_id,
            execution_id,
            job_id,
            "process.stop_requested",
            metadata={"reason": "worker_cancel_or_timeout"},
        )
        if runtime is not None:
            try:
                runtime.controller.close()
            except Exception as exc:
                if is_write:
                    self._raise_execution_stop_unconfirmed(
                        task_id=task_id,
                        execution_id=execution_id,
                        job_id=job_id,
                        reason_code="worker_terminate_failed",
                        cause=exc,
                    )
                raise
            runtime.stopped = True
            if runtime.process is not None:
                runtime.exit_code = runtime.process.process.returncode
        else:
            try:
                active = ProcessSupervisor.recover_named_job(
                    self._job_name(job_id),
                    terminate=True,
                )
            except Exception as exc:
                if is_write:
                    self._raise_execution_stop_unconfirmed(
                        task_id=task_id,
                        execution_id=execution_id,
                        job_id=job_id,
                        reason_code="job_terminate_failed",
                        cause=exc,
                    )
                raise
            if active != 0:
                if is_write:
                    self._raise_execution_stop_unconfirmed(
                        task_id=task_id,
                        execution_id=execution_id,
                        job_id=job_id,
                        reason_code="job_still_active",
                    )
                raise RuntimeError("Job still has active processes after termination")
        self._record_stop_confirmed(
            task_id,
            execution_id,
            job_id,
            reason="terminate_confirmed",
        )
        return {"confirmed": True, "exit_code": runtime.exit_code if runtime else exit_code}

    def _stop_execution(self, execution_id: UUID, job_id: UUID) -> dict[str, Any]:
        runtime = self._runtimes.get(execution_id)
        task_id = runtime.task_id if runtime else self._task_id_for_execution(execution_id)
        is_write = (
            runtime.write_admitted
            if runtime is not None
            else self._task_id_is_workspace_write(task_id)
        )
        has_start_request = self._has_execution_event(task_id, execution_id, job_id, "process.start_requested")
        if has_start_request:
            self._append_execution_event(
                task_id, execution_id, job_id, "process.stop_requested", metadata={"reason": "execution_finished"}
            )
        if runtime is not None:
            try:
                runtime.controller.close()
            except Exception as exc:
                if is_write:
                    self._raise_execution_stop_unconfirmed(
                        task_id=task_id,
                        execution_id=execution_id,
                        job_id=job_id,
                        reason_code="execution_finish_stop_failed",
                        cause=exc,
                    )
                raise
            runtime.stopped = True
            if runtime.process is not None:
                runtime.exit_code = runtime.process.process.returncode
        elif has_start_request:
            context = self._execution_context(task_id)
            if context is None or context[1] != execution_id or context[2] != job_id:
                raise RuntimeError("Execution ledger does not match the requested Job stop")
            self._ensure_stopped(
                task_id,
                execution_id,
                job_id,
                context[3],
                workspace_write=is_write,
            )
        self._record_stop_confirmed(task_id, execution_id, job_id, reason="execution_finished")
        return {"confirmed": True, "exit_code": runtime.exit_code if runtime else None}

    def _acknowledge_finished(self, execution_id: UUID) -> dict[str, Any]:
        runtime = self._runtimes.get(execution_id)
        if runtime is not None:
            if not runtime.stopped:
                raise RuntimeError("Cannot release a Job before stop confirmation")
            runtime.controller.close()
            if runtime.directory_pin is not None:
                runtime.directory_pin.close()
                runtime.directory_pin = None
            if runtime.config_pin is not None:
                runtime.config_pin.close()
                runtime.config_pin = None
            self._runtimes.pop(execution_id, None)
            if runtime.spool_quota is not None:
                runtime.spool_quota.remove_all()
            if runtime.spool_dir is not None:
                SpoolStore.remove_execution_dir(runtime.spool_dir)
        return {"released": True}

    def _monitor_workers(self) -> None:
        with self.session_factory() as db:
            active = list(db.scalars(select(Worker).where(Worker.current_task_id.is_not(None))))
        for worker in active:
            with self.session_factory() as db:
                task = db.get(Task, worker.current_task_id)
                if task is None or task.execution_backend != "local":
                    continue
            if process_identity_matches(worker.process_id, worker.process_started_at) is not False:
                continue
            task_id = worker.current_task_id
            if task_id is None:
                continue
            context = self._execution_context(task_id)
            if context is None:
                self._set_state(SupervisorState.DEGRADED)
                continue
            task, execution_id, job_id, events = context
            workspace_write = self._task_is_project_write(task)
            try:
                self._ensure_stopped(
                    task.id,
                    execution_id,
                    job_id,
                    events,
                    workspace_write=workspace_write,
                )
                self._interrupt_task(task.id, worker, execution_id, job_id)
            except _ExecutionStopUnconfirmed as exc:
                logger.warning(
                    "Workspace-write recovery stop remains unconfirmed "
                    "task_id=%s execution_id=%s reason=%s",
                    task_id,
                    execution_id,
                    exc,
                )
            except Exception:
                self._set_state(SupervisorState.DEGRADED)
                logger.exception("Could not safely recover dead Worker task_id=%s", task_id)

    def _recover_all(self) -> None:
        self._set_state(SupervisorState.RECOVERING)
        unknown = False
        with self.session_factory() as db:
            running = list(
                db.scalars(
                    select(Task).where(
                        Task.status == "running",
                        Task.execution_backend == "local",
                    )
                )
            )
        for task in running:
            context = self._execution_context(task.id)
            if context is None:
                unknown = True
                logger.error("Running task has no durable execution identity task_id=%s", task.id)
                continue
            task, execution_id, job_id, events = context
            worker = self._worker_for_task(task.id)
            if worker is None:
                unknown = True
                logger.error("Running task has no Worker owner task_id=%s", task.id)
                continue
            workspace_write = self._task_is_project_write(task)
            try:
                self._ensure_stopped(
                    task.id,
                    execution_id,
                    job_id,
                    events,
                    workspace_write=workspace_write,
                )
                alive = process_identity_matches(worker.process_id, worker.process_started_at)
                if alive is None:
                    unknown = True
                    continue
                if alive is False:
                    self._interrupt_task(task.id, worker, execution_id, job_id)
            except _ExecutionStopUnconfirmed as exc:
                logger.warning(
                    "Workspace-write execution stop remains unconfirmed "
                    "task_id=%s execution_id=%s reason=%s",
                    task.id,
                    execution_id,
                    exc,
                )
                continue
            except Exception:
                unknown = True
                logger.exception("Execution recovery is unresolved task_id=%s execution_id=%s", task.id, execution_id)
        pipe_ready = getattr(self.pipe, "ready", None)
        if unknown or (pipe_ready is not None and not pipe_ready.is_set()):
            self._set_state(SupervisorState.DEGRADED)
        else:
            self._set_state(SupervisorState.READY)

    def _execution_context(self, task_id: UUID):
        with self.session_factory() as db:
            events = list(
                db.scalars(
                    select(TaskEvent).where(TaskEvent.task_id == task_id).order_by(TaskEvent.sequence)
                )
            )
        created = next((event for event in reversed(events) if event.event_type == "execution.created"), None)
        if created is None or not isinstance(created.metadata_json, dict):
            return None
        try:
            execution_id = UUID(created.metadata_json["execution_id"])
            job_id = UUID(created.metadata_json["job_id"])
        except (KeyError, ValueError, TypeError):
            return None
        with self.session_factory() as db:
            task = db.get(Task, task_id)
        return (task, execution_id, job_id, events) if task is not None else None

    def _worker_for_task(self, task_id: UUID):
        with self.session_factory() as db:
            return db.scalar(select(Worker).where(Worker.current_task_id == task_id))

    def _ensure_stopped(
        self,
        task_id: UUID,
        execution_id: UUID,
        job_id: UUID,
        events,
        *,
        workspace_write: bool = False,
    ) -> None:
        has_start = any(
            self._event_matches(e, task_id, execution_id, job_id, "process.start_requested")
            for e in events
        )
        if not has_start:
            self._record_stop_confirmed(task_id, execution_id, job_id, reason="no_process_start_requested")
            return
        try:
            active = ProcessSupervisor.recover_named_job(self._job_name(job_id), terminate=True)
        except OSError as exc:
            if getattr(exc, "winerror", None) == 2:
                has_started = any(
                    self._event_matches(e, task_id, execution_id, job_id, "process.started")
                    for e in events
                )
                has_created = any(
                    self._event_matches(e, task_id, execution_id, job_id, "process.job_created")
                    for e in events
                )
                if has_created != has_started:
                    raise RuntimeError("Job is absent but durable process start evidence is incomplete") from exc
                # Both absent means process creation was never authorized by the
                # durable protocol; both present means the uniquely named Job
                # completed JOB_LIST start and was later closed. A partial pair
                # remains unknown and must retain the project lock.
                active = 0
            else:
                if workspace_write:
                    self._raise_execution_stop_unconfirmed(
                        task_id=task_id,
                        execution_id=execution_id,
                        job_id=job_id,
                        reason_code="job_recovery_terminate_failed",
                        cause=exc,
                    )
                raise
        except ProcessTreeTerminationUnconfirmed as exc:
            if workspace_write:
                self._raise_execution_stop_unconfirmed(
                    task_id=task_id,
                    execution_id=execution_id,
                    job_id=job_id,
                    reason_code="job_recovery_terminate_unconfirmed",
                    cause=exc,
                )
            raise
        if active != 0:
            if workspace_write:
                self._raise_execution_stop_unconfirmed(
                    task_id=task_id,
                    execution_id=execution_id,
                    job_id=job_id,
                    reason_code="job_still_active",
                )
            raise RuntimeError("Job termination was not confirmed")
        self._record_stop_confirmed(task_id, execution_id, job_id, reason="job_empty_confirmed")

    @staticmethod
    def _event_matches(
        event: TaskEvent,
        task_id: UUID,
        execution_id: UUID,
        job_id: UUID,
        event_type: str,
    ) -> bool:
        metadata = event.metadata_json
        return (
            event.task_id == task_id
            and event.event_type == event_type
            and isinstance(metadata, dict)
            and metadata.get("execution_id") == str(execution_id)
            and metadata.get("job_id") == str(job_id)
        )

    def _has_execution_event(self, task_id: UUID, execution_id: UUID, job_id: UUID, event_type: str) -> bool:
        with self.session_factory() as db:
            events = db.scalars(
                select(TaskEvent).where(TaskEvent.task_id == task_id, TaskEvent.event_type == event_type)
            )
            return any(self._event_matches(event, task_id, execution_id, job_id, event_type) for event in events)

    def _append_execution_event(
        self, task_id: UUID, execution_id: UUID, job_id: UUID, event_type: str,
        *, content: str | None = None, metadata: dict[str, Any] | None = None,
    ) -> None:
        with self.session_factory() as db:
            with transaction(db):
                task = db.get(Task, task_id)
                if task is None:
                    raise RuntimeError("Task disappeared before process event persistence")
                existing = list(
                    db.scalars(select(TaskEvent).where(TaskEvent.task_id == task_id, TaskEvent.event_type == event_type))
                )
                if any(self._event_matches(event, task_id, execution_id, job_id, event_type) for event in existing):
                    return
                event_metadata = {
                    "execution_id": str(execution_id),
                    "job_id": str(job_id),
                    **(metadata or {}),
                }
                append_event(db, task, event_type, content, event_metadata)

    def _record_stop_confirmed(self, task_id: UUID, execution_id: UUID, job_id: UUID, *, reason: str) -> None:
        self._append_execution_event(
            task_id,
            execution_id,
            job_id,
            "process.stop_confirmed",
            metadata={"reason": reason, "confirmed_at": utc_now().isoformat()},
        )
        self._clear_file_operation_leases(execution_id)

    def _interrupt_task(self, task_id: UUID, worker: Worker, execution_id: UUID, job_id: UUID) -> None:
        now = utc_now()
        change_metadata = None
        with self.session_factory() as db:
            existing_task = db.get(Task, task_id)
            existing_project = (
                db.get(Project, existing_task.project_id)
                if existing_task is not None
                and existing_task.project_id is not None
                and self._task_is_project_write(existing_task)
                else None
            )
        if existing_project is not None:
            after = capture_project_snapshot(
                existing_project.root_path
            )
            change_metadata = {
                "status": "incomplete",
                "reason_code": "baseline_unavailable_after_worker_interruption",
                "execution_id": str(execution_id),
                "job_id": str(job_id),
                "record_count": after.record_count,
                "total_bytes": after.total_bytes,
                "added": [],
                "modified": [],
                "deleted": [],
            }
        with self.session_factory() as db:
            with transaction(db):
                task = db.scalar(select(Task).where(Task.id == task_id))
                if task is None or task.status != "running":
                    return
                if not self._has_stop_confirmed_in_session(db, task_id, execution_id, job_id):
                    raise RuntimeError("Cannot interrupt a task without persisted process.stop_confirmed")
                if (
                    change_metadata is not None
                    and not self._has_file_change_report_in_session(
                        db,
                        task_id,
                        execution_id,
                        job_id,
                    )
                ):
                    append_event(
                        db,
                        task,
                        "task.filesystem_changes",
                        "Project file-state verification incomplete after Worker interruption",
                        change_metadata,
                    )
                TaskStateMachine(db).transition(
                    task_id,
                    "interrupted",
                    "task.interrupted",
                    content="Worker exited after the supervised process tree stopped",
                    metadata={"execution_id": str(execution_id), "job_id": str(job_id)},
                    error_message="Worker exited; task requires manual review",
                )
                changed = db.execute(
                    update(Worker)
                    .where(
                        Worker.worker_id == worker.worker_id,
                        Worker.instance_id == worker.instance_id,
                        Worker.current_task_id == task_id,
                    )
                    .values(current_task_id=None, status="error", last_heartbeat=now, updated_at=now)
                )
                if changed.rowcount != 1:
                    raise RuntimeError("Worker task ownership changed during recovery")

    @staticmethod
    def _has_file_change_report_in_session(
        db,
        task_id: UUID,
        execution_id: UUID,
        job_id: UUID,
    ) -> bool:
        events = db.scalars(
            select(TaskEvent).where(
                TaskEvent.task_id == task_id,
                TaskEvent.event_type == "task.filesystem_changes",
            )
        )
        return any(
            isinstance(event.metadata_json, dict)
            and event.metadata_json.get("execution_id")
            == str(execution_id)
            and event.metadata_json.get("job_id") == str(job_id)
            for event in events
        )

    @staticmethod
    def _has_stop_confirmed_in_session(db, task_id: UUID, execution_id: UUID, job_id: UUID) -> bool:
        events = db.scalars(
            select(TaskEvent).where(
                TaskEvent.task_id == task_id,
                TaskEvent.event_type == "process.stop_confirmed",
            )
        )
        return any(
            SupervisorService._event_matches(
                event, task_id, execution_id, job_id, "process.stop_confirmed"
            )
            for event in events
        )

    def _task_id_for_execution(self, execution_id: UUID) -> UUID:
        with self.session_factory() as db:
            events = list(db.scalars(select(TaskEvent).where(TaskEvent.event_type == "execution.created")))
        for event in events:
            metadata = event.metadata_json
            if isinstance(metadata, dict) and metadata.get("execution_id") == str(execution_id):
                return event.task_id
        raise RuntimeError("Execution ID is not present in the task event ledger")

    def _graceful_stop(self) -> None:
        self._set_state(SupervisorState.DEGRADED)
        for execution_id, runtime in list(self._runtimes.items()):
            try:
                if not runtime.stopped:
                    self._append_execution_event(
                        runtime.task_id,
                        execution_id,
                        runtime.job_id,
                        "process.stop_requested",
                        metadata={"reason": "supervisor_shutdown"},
                    )
                    runtime.controller.close()
                    runtime.stopped = True
                self._record_stop_confirmed(runtime.task_id, execution_id, runtime.job_id, reason="supervisor_shutdown")
                if runtime.directory_pin is not None:
                    runtime.directory_pin.close()
                    runtime.directory_pin = None
                if runtime.config_pin is not None:
                    runtime.config_pin.close()
                    runtime.config_pin = None
            except Exception:
                logger.exception("Supervisor shutdown could not confirm execution_id=%s", execution_id)
        if self._mutex is not None:
            kernel32, handle = self._mutex
            kernel32.ReleaseMutex.argtypes = [ctypes.c_void_p]
            kernel32.CloseHandle.argtypes = [ctypes.c_void_p]
            kernel32.ReleaseMutex(handle)
            kernel32.CloseHandle(handle)
            self._mutex = None
