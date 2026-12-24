"""Independent local process Supervisor with fail-closed recovery semantics."""

from __future__ import annotations

import base64
import ctypes
import logging
import os
import threading
import time
from dataclasses import dataclass
from datetime import timedelta
from enum import StrEnum
from pathlib import Path
from typing import Any
from uuid import UUID
from ctypes import wintypes

from sqlalchemy import select, update
from sqlalchemy.orm import sessionmaker

from backend.process.identity import process_identity_matches
from backend.process.ipc import ExecutionLost, NamedPipe, OutputOverflowError, StdinBackpressure, SupervisorNotReady
from backend.process.supervisor import ManagedProcess, ProcessSupervisor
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
from backend.services.task_state_machine import TaskStateMachine, append_event
from backend.security.redaction import redact_text, secret_values_from_env
from backend.settings import Settings
from backend.storage.models import Task, TaskEvent, Worker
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


class SupervisorService:
    """Owns all RemoteAgent Job handles and serves authenticated local requests."""

    def __init__(self, session_factory: sessionmaker, settings: Settings):
        self.session_factory = session_factory
        self.settings = settings
        self.pipe = NamedPipe(settings.supervisor_pipe_name)
        self._state = SupervisorState.STARTING
        self._state_lock = threading.RLock()
        self._runtime_lock = threading.RLock()
        self._runtimes: dict[UUID, ExecutionRuntime] = {}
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

    def _dispatch(self, request: dict[str, Any], client_pid: int) -> dict[str, Any]:
        command = request.get("operation")
        if command == "health":
            return {"state": self.state.value}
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
        except (OSError, RuntimeError):
            self._set_state(SupervisorState.DEGRADED)
            raise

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
        redaction_secrets = secret_values_from_env(env)
        stdio_endpoint = None
        with self._runtime_lock:
            if execution_id in self._runtimes:
                raise RuntimeError("This execution already has a process runtime")
            self._append_execution_event(
                task.id,
                execution_id,
                job_id,
                "process.start_requested",
                metadata={"worker_id": worker.worker_id, "worker_instance_id": str(worker.instance_id)},
            )
            controller = ProcessSupervisor(job_name=self._job_name(job_id))
            runtime = ExecutionRuntime(
                task.id, execution_id, job_id, worker.worker_id, worker.instance_id, controller
            )
            self._runtimes[execution_id] = runtime
            try:
                controller.create_job()
                self._append_execution_event(task.id, execution_id, job_id, "process.job_created")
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
                )
                self._append_execution_event(
                    task.id,
                    execution_id,
                    job_id,
                    "process.started",
                    metadata={
                        "pid": runtime.process.process_id,
                        "process_started_at": runtime.process.process_started_at.isoformat(),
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
                    logger.exception("Could not confirm failed process launch cleanup execution_id=%s", execution_id)
                if stdio_endpoint is not None:
                    try:
                        stdio_endpoint.finalize()
                    except Exception:
                        logger.exception("Could not finalize failed stdio cleanup execution_id=%s", execution_id)
                if runtime.spool_quota is not None:
                    runtime.spool_quota.remove_all()
                    runtime.spool_quota = None
                if runtime.spool_dir is not None:
                    SpoolStore.remove_execution_dir(runtime.spool_dir)
                    runtime.spool_dir = None
                safe_message = redact_text(str(exc), redaction_secrets)
                if safe_message != str(exc):
                    raise RuntimeError(safe_message) from None
                raise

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

    def _terminate_execution(self, execution_id: UUID, job_id: UUID, exit_code: int) -> dict[str, Any]:
        runtime = self._runtimes.get(execution_id)
        self._append_execution_event(
            runtime.task_id if runtime else self._task_id_for_execution(execution_id),
            execution_id,
            job_id,
            "process.stop_requested",
            metadata={"reason": "worker_cancel_or_timeout"},
        )
        if runtime is not None:
            runtime.controller.close()
            runtime.stopped = True
            if runtime.process is not None:
                runtime.exit_code = runtime.process.process.returncode
        else:
            active = ProcessSupervisor.recover_named_job(self._job_name(job_id), terminate=True)
            if active != 0:
                raise RuntimeError("Job still has active processes after termination")
        return {"confirmed": True, "exit_code": runtime.exit_code if runtime else exit_code}

    def _stop_execution(self, execution_id: UUID, job_id: UUID) -> dict[str, Any]:
        runtime = self._runtimes.get(execution_id)
        task_id = runtime.task_id if runtime else self._task_id_for_execution(execution_id)
        has_start_request = self._has_execution_event(task_id, execution_id, job_id, "process.start_requested")
        if has_start_request:
            self._append_execution_event(
                task_id, execution_id, job_id, "process.stop_requested", metadata={"reason": "execution_finished"}
            )
        if runtime is not None:
            runtime.controller.close()
            runtime.stopped = True
            if runtime.process is not None:
                runtime.exit_code = runtime.process.process.returncode
        elif has_start_request:
            context = self._execution_context(task_id)
            if context is None or context[1] != execution_id or context[2] != job_id:
                raise RuntimeError("Execution ledger does not match the requested Job stop")
            self._ensure_stopped(task_id, execution_id, job_id, context[3])
        self._record_stop_confirmed(task_id, execution_id, job_id, reason="execution_finished")
        return {"confirmed": True, "exit_code": runtime.exit_code if runtime else None}

    def _acknowledge_finished(self, execution_id: UUID) -> dict[str, Any]:
        runtime = self._runtimes.get(execution_id)
        if runtime is not None:
            if not runtime.stopped:
                raise RuntimeError("Cannot release a Job before stop confirmation")
            runtime.controller.close()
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
            try:
                self._ensure_stopped(task.id, execution_id, job_id, events)
                self._interrupt_task(task.id, worker, execution_id, job_id)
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
            try:
                self._ensure_stopped(task.id, execution_id, job_id, events)
                alive = process_identity_matches(worker.process_id, worker.process_started_at)
                if alive is None:
                    unknown = True
                    continue
                if alive is False:
                    self._interrupt_task(task.id, worker, execution_id, job_id)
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

    def _ensure_stopped(self, task_id: UUID, execution_id: UUID, job_id: UUID, events) -> None:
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
                raise
        if active != 0:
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

    def _interrupt_task(self, task_id: UUID, worker: Worker, execution_id: UUID, job_id: UUID) -> None:
        now = utc_now()
        with self.session_factory() as db:
            with transaction(db):
                task = db.scalar(select(Task).where(Task.id == task_id))
                if task is None or task.status != "running":
                    return
                if not self._has_stop_confirmed_in_session(db, task_id, execution_id, job_id):
                    raise RuntimeError("Cannot interrupt a task without persisted process.stop_confirmed")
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
            except Exception:
                logger.exception("Supervisor shutdown could not confirm execution_id=%s", execution_id)
        if self._mutex is not None:
            kernel32, handle = self._mutex
            kernel32.ReleaseMutex.argtypes = [ctypes.c_void_p]
            kernel32.CloseHandle.argtypes = [ctypes.c_void_p]
            kernel32.ReleaseMutex(handle)
            kernel32.CloseHandle(handle)
            self._mutex = None
