"""Independent polling Worker process and task execution loop."""

import logging
import os
import socket
import threading
import time
from datetime import datetime
from uuid import UUID, uuid4

from sqlalchemy import case, select, update
from sqlalchemy.orm import sessionmaker

from backend.adapters.base import AgentAdapter, TaskCancelled, TaskInput, TaskTimedOut
from backend.adapters.mock_adapter import MockAdapter
from backend.process.identity import process_identity_matches, process_started_at
from backend.process.ipc import ExecutionLost, SupervisorClient, SupervisorNotReady, SupervisorUnavailable
from backend.process.supervisor import ProcessSupervisor
from backend.security.redaction import redact_text
from backend.services.db import transaction
from backend.services.errors import DomainError
from backend.services.task_state_machine import TaskStateMachine, append_event
from backend.settings import Settings
from backend.storage.models import Task, TaskEvent, Worker as WorkerRecord
from backend.storage.models.base import utc_now
from backend.workers.scheduler import ExecutionClaim, Scheduler

logger = logging.getLogger(__name__)


class Worker:
    def __init__(
        self,
        session_factory: sessionmaker,
        settings: Settings,
        *,
        adapter: AgentAdapter | None = None,
        process_supervisor=None,
        worker_id: str | None = None,
    ):
        self.session_factory = session_factory
        self.settings = settings
        self.instance_id = uuid4()
        self.worker_id = worker_id or settings.worker_id or f"{socket.gethostname()}:{os.getpid()}"
        self.adapter = adapter or MockAdapter(progress_interval=settings.worker_progress_interval)
        self.process_supervisor = process_supervisor or SupervisorClient(
            settings.supervisor_pipe_name,
            worker_id=self.worker_id,
            instance_id=str(self.instance_id),
            process_id=os.getpid(),
            connect_retries=settings.supervisor_ipc_connect_retries,
            connect_backoff=settings.supervisor_ipc_connect_backoff,
        )
        self._remote_supervisor = isinstance(self.process_supervisor, SupervisorClient)
        self._stop = threading.Event()
        self._heartbeat_stop = threading.Event()
        self._heartbeat_thread: threading.Thread | None = None
        self.process_id = os.getpid()
        self.process_started_at: datetime | None = None
        self._started = False
        self._recovery_attempts = 0

    def start(self) -> None:
        if self._started:
            return
        if self.settings.worker_stale_after <= self.settings.worker_heartbeat_interval:
            raise ValueError("worker_stale_after must be greater than worker_heartbeat_interval")
        self.process_started_at = process_started_at(self.process_id)
        if self.process_started_at is None:
            raise RuntimeError("Could not verify this Worker process start time")

        if self._remote_supervisor:
            deadline = time.monotonic() + self.settings.supervisor_startup_timeout
            while True:
                try:
                    self.process_supervisor.assert_ready()
                    break
                except (SupervisorUnavailable, SupervisorNotReady):
                    if time.monotonic() >= deadline or self._stop.wait(1):
                        raise RuntimeError("Process Supervisor did not become READY; Worker was not registered")
        self._register()
        self._started = True
        self._heartbeat_thread = threading.Thread(
            target=self._heartbeat_loop,
            name=f"remote-agent-heartbeat-{self.instance_id}",
            daemon=True,
        )
        self._heartbeat_thread.start()
        logger.info(
            "Worker started worker_id=%s instance_id=%s process_id=%s",
            self.worker_id,
            self.instance_id,
            self.process_id,
        )

    def _register(self) -> None:
        now = utc_now()
        with self.session_factory() as db:
            with transaction(db):
                record = db.scalar(select(WorkerRecord).where(WorkerRecord.worker_id == self.worker_id))
                if record is not None:
                    alive = process_identity_matches(record.process_id, record.process_started_at)
                    if alive is True:
                        raise RuntimeError(f"Worker id is already running: {self.worker_id}")
                    if record.current_task_id is not None:
                        raise RuntimeError(f"Worker still owns an unresolved task: {self.worker_id}")
                    if alive is None and record.status != "stopped":
                        raise RuntimeError(f"Existing Worker identity is unverifiable: {self.worker_id}")
                    record.instance_id = self.instance_id
                    record.process_id = self.process_id
                    record.process_started_at = self.process_started_at
                    record.status = "idle"
                    record.current_task_id = None
                    record.started_at = now
                    record.last_heartbeat = now
                    record.updated_at = now
                else:
                    db.add(
                        WorkerRecord(
                            worker_id=self.worker_id,
                            instance_id=self.instance_id,
                            process_id=self.process_id,
                            process_started_at=self.process_started_at,
                            status="idle",
                            current_task_id=None,
                            started_at=now,
                            last_heartbeat=now,
                        )
                    )
                db.flush()

    def run_once(self) -> bool:
        if not self._started:
            raise RuntimeError("Worker.start() must be called first")
        if self._remote_supervisor:
            self.process_supervisor.assert_ready()
        if self._has_owned_task():
            return self._recover_owned_task()
        self._recovery_attempts = 0
        with self.session_factory() as db:
            claim = Scheduler(db).claim_next(self.worker_id, self.instance_id)
        if claim is None:
            return False
        if not isinstance(claim, ExecutionClaim):
            # Compatibility for injected unit-test schedulers from earlier stages.
            claim = ExecutionClaim(claim, uuid4(), uuid4())
        if self._remote_supervisor:
            self.process_supervisor.bind_execution(str(claim.task_id), str(claim.execution_id), str(claim.job_id))
        self._execute(claim)
        return True

    def run_forever(self) -> None:
        self.start()
        try:
            while not self._stop.is_set():
                try:
                    did_work = self.run_once()
                except (SupervisorUnavailable, SupervisorNotReady):
                    logger.warning("Process Supervisor is not READY; Worker will wait before claiming tasks")
                    self._stop.wait(self.settings.worker_poll_interval)
                    continue
                except DomainError as exc:
                    if exc.status_code == 409 and self._has_owned_task():
                        logger.warning(
                            "Worker retains task ownership; waiting for Supervisor recovery before claiming "
                            "worker_id=%s instance_id=%s detail=%s",
                            self.worker_id,
                            self.instance_id,
                            exc.detail,
                        )
                        self._stop.wait(self.settings.worker_poll_interval)
                        continue
                    raise
                if not did_work:
                    self._stop.wait(self.settings.worker_poll_interval)
        finally:
            self._shutdown()

    def _has_owned_task(self) -> bool:
        with self.session_factory() as db:
            record = db.scalar(
                select(WorkerRecord).where(
                    WorkerRecord.worker_id == self.worker_id,
                    WorkerRecord.instance_id == self.instance_id,
                )
            )
            return record is not None and record.current_task_id is not None

    def _owned_task_id(self) -> UUID | None:
        with self.session_factory() as db:
            record = db.scalar(
                select(WorkerRecord).where(
                    WorkerRecord.worker_id == self.worker_id,
                    WorkerRecord.instance_id == self.instance_id,
                )
            )
            return record.current_task_id if record is not None else None

    def _owned_claim_from_db(self) -> ExecutionClaim | None:
        """Rebuild the ExecutionClaim for the task this Worker instance owns.

        The durable execution identity lives in the ``execution.created`` event
        metadata; a PID is never used to infer it.  If the identity cannot be
        rebuilt unambiguously this returns ``None`` and the caller must fail
        closed without releasing the task or project lock.
        """
        task_id = self._owned_task_id()
        if task_id is None:
            return None
        with self.session_factory() as db:
            events = list(
                db.scalars(
                    select(TaskEvent).where(
                        TaskEvent.task_id == task_id,
                        TaskEvent.event_type == "execution.created",
                    ).order_by(TaskEvent.sequence.desc())
                )
            )
        pairs: set[tuple[UUID, UUID]] = set()
        for event in events:
            metadata = event.metadata_json
            if not isinstance(metadata, dict):
                continue
            if metadata.get("worker_instance_id") != str(self.instance_id):
                continue
            try:
                execution_id = UUID(metadata["execution_id"])
                job_id = UUID(metadata["job_id"])
            except (KeyError, ValueError, TypeError):
                continue
            pairs.add((execution_id, job_id))
        if len(pairs) != 1:
            logger.error(
                "Could not rebuild a unique execution identity worker_id=%s instance_id=%s task_id=%s matches=%d",
                self.worker_id,
                self.instance_id,
                task_id,
                len(pairs),
            )
            return None
        execution_id, job_id = next(iter(pairs))
        return ExecutionClaim(task_id, execution_id, job_id)

    def _has_stop_confirmed(self, task_id: UUID, execution_id: UUID, job_id: UUID) -> bool:
        with self.session_factory() as db:
            events = db.scalars(
                select(TaskEvent).where(
                    TaskEvent.task_id == task_id,
                    TaskEvent.event_type == "process.stop_confirmed",
                )
            )
            return any(
                isinstance(event.metadata_json, dict)
                and event.metadata_json.get("execution_id") == str(execution_id)
                and event.metadata_json.get("job_id") == str(job_id)
                for event in events
            )

    def _has_manual_review(self, task_id: UUID) -> bool:
        """True when an unresolved manual-review marker exists for the task.

        No automatic resolution path exists yet, so any persisted
        ``recovery.manual_review_required`` event is treated as unresolved.
        """
        with self.session_factory() as db:
            return (
                db.scalar(
                    select(TaskEvent.id).where(
                        TaskEvent.task_id == task_id,
                        TaskEvent.event_type == "recovery.manual_review_required",
                    ).limit(1)
                )
                is not None
            )

    def _recover_owned_task(self) -> bool:
        """Fail-closed recovery for a task whose adapter context was lost.

        Never replays the prompt or creates a new Execution; it only stops the
        original Job and confirms the durable ``process.stop_confirmed`` before
        finalizing the task and releasing ownership.
        """
        task_id = self._owned_task_id()
        if task_id is None:
            return False
        if self._has_manual_review(task_id):
            logger.warning(
                "Task is under manual review; refusing automatic recovery worker_id=%s task_id=%s",
                self.worker_id,
                task_id,
            )
            return False
        claim = self._owned_claim_from_db()
        if claim is None:
            self._record_manual_review(None, "execution identity could not be rebuilt")
            return False
        if self._remote_supervisor:
            self.process_supervisor.bind_execution(
                str(claim.task_id), str(claim.execution_id), str(claim.job_id)
            )

        if self._has_stop_confirmed(claim.task_id, claim.execution_id, claim.job_id):
            self._finish_interrupted(claim)
            self._recovery_attempts = 0
            return True

        if not self._confirm_execution_stopped(claim):
            self._recovery_attempts += 1
            if self._recovery_attempts >= self.settings.worker_recovery_max_attempts:
                self._record_manual_review(
                    claim, "Supervisor stop confirmation failed after retries"
                )
                logger.error(
                    "Execution recovery exhausted retries; manual review required worker_id=%s task_id=%s execution_id=%s",
                    self.worker_id,
                    claim.task_id,
                    claim.execution_id,
                )
                return False
            self._stop.wait(self.settings.worker_recovery_backoff_seconds)
            return False

        if not self._has_stop_confirmed(claim.task_id, claim.execution_id, claim.job_id):
            self._record_manual_review(
                claim, "stop confirmation missing after Supervisor close"
            )
            return False

        self._finish_interrupted(claim)
        self._recovery_attempts = 0
        return True

    def _finish_interrupted(self, claim: ExecutionClaim) -> None:
        task_id = claim.task_id
        with self.session_factory() as db:
            task = db.get(Task, task_id)
            if task is None or task.status != "running":
                return
        try:
            # The cancel_requested check happens inside _finish()'s transaction
            # so a user cancellation is never lost between read and transition.
            self._finish(
                task_id,
                "interrupted",
                "task.interrupted",
                content="Execution could not be resumed; task requires manual review",
                error_message="Worker could not resume execution; process tree stopped",
                claim=claim,
            )
        except DomainError:
            # Another path already finalized the task; the lock is no longer ours.
            logger.warning(
                "Task already finalized during recovery worker_id=%s task_id=%s",
                self.worker_id,
                task_id,
            )

    def _record_manual_review(self, claim: ExecutionClaim | None, reason: str) -> None:
        task_id = claim.task_id if claim is not None else self._owned_task_id()
        if task_id is None:
            return
        with self.session_factory() as db:
            task = db.get(Task, task_id)
            if task is None or task.status != "running":
                return
            existing = db.scalars(
                select(TaskEvent).where(
                    TaskEvent.task_id == task_id,
                    TaskEvent.event_type == "recovery.manual_review_required",
                )
            )
            already = any(
                isinstance(event.metadata_json, dict)
                and event.metadata_json.get("execution_id")
                == (str(claim.execution_id) if claim is not None else None)
                for event in existing
            )
            if already:
                return
            with transaction(db):
                db.execute(
                    update(Task).where(Task.id == task_id, Task.status == "running").values(
                        updated_at=Task.updated_at
                    )
                )
                append_event(
                    db,
                    task,
                    "recovery.manual_review_required",
                    "Worker could not safely recover execution; manual review required",
                    {
                        "worker_id": self.worker_id,
                        "worker_instance_id": str(self.instance_id),
                        **(
                            {"execution_id": str(claim.execution_id), "job_id": str(claim.job_id)}
                            if claim is not None
                            else {}
                        ),
                        "reason": reason,
                    },
                )

    def stop(self) -> None:
        self._stop.set()
        if not self._started:
            return
        with self.session_factory() as db:
            with transaction(db):
                db.execute(
                    update(WorkerRecord)
                    .where(
                        WorkerRecord.worker_id == self.worker_id,
                        WorkerRecord.instance_id == self.instance_id,
                    )
                    .values(status="stopping", updated_at=utc_now())
                )

    def request_stop(self) -> None:
        """Signal-only variant suitable for a console signal handler."""
        self._stop.set()

    def _shutdown(self) -> None:
        self._stop.set()
        self._heartbeat_stop.set()
        process_cleanup_ok = True
        try:
            self.process_supervisor.close()
        except Exception:
            process_cleanup_ok = False
            logger.exception("Worker process cleanup was not confirmed worker_id=%s", self.worker_id)
        if self._heartbeat_thread and self._heartbeat_thread is not threading.current_thread():
            self._heartbeat_thread.join(timeout=max(1, self.settings.worker_heartbeat_interval + 1))
        if self._started:
            with self.session_factory() as db:
                with transaction(db):
                    db.execute(
                        update(WorkerRecord)
                        .where(
                            WorkerRecord.worker_id == self.worker_id,
                            WorkerRecord.instance_id == self.instance_id,
                        )
                        .values(
                            status=case(
                                (
                                    WorkerRecord.current_task_id.is_(None) & process_cleanup_ok,
                                    "stopped",
                                ),
                                else_="error",
                            ),
                            last_heartbeat=utc_now(),
                            updated_at=utc_now(),
                        )
                    )
            logger.info("Worker stopped worker_id=%s instance_id=%s", self.worker_id, self.instance_id)
            self._started = False

    def _heartbeat_loop(self) -> None:
        while not self._heartbeat_stop.wait(self.settings.worker_heartbeat_interval):
            try:
                now = utc_now()
                with self.session_factory() as db:
                    with transaction(db):
                        db.execute(
                            update(WorkerRecord)
                            .where(
                                WorkerRecord.worker_id == self.worker_id,
                                WorkerRecord.instance_id == self.instance_id,
                            )
                            .values(last_heartbeat=now, updated_at=now)
                        )
            except Exception:
                logger.exception(
                    "Worker heartbeat failed worker_id=%s instance_id=%s",
                    self.worker_id,
                    self.instance_id,
                )

    def _execute(self, claim: ExecutionClaim) -> None:
        task_id = claim.task_id
        with self.session_factory() as db:
            task = db.get(Task, task_id)
            if task is None:
                logger.error("Claimed task disappeared worker_id=%s task_id=%s", self.worker_id, task_id)
                return
            task_input = TaskInput(
                id=task.id,
                project_id=task.project_id,
                task_type=task.task_type,
                description=task.description,
                timeout_seconds=task.timeout_seconds,
            )

        def emit(event_type: str, content: str | None, metadata: dict | None) -> None:
            with self.session_factory() as event_db:
                with transaction(event_db):
                    event_db.execute(
                        update(Task)
                        .where(Task.id == task_id, Task.status == "running")
                        .values(updated_at=Task.updated_at)
                    )
                    current = event_db.get(Task, task_id)
                    if current is not None and current.status == "running":
                        append_event(event_db, current, event_type, content, metadata)

        def cancellation_requested() -> bool:
            try:
                with self.session_factory() as check_db:
                    return (
                        check_db.scalar(
                            select(TaskEvent.id)
                            .where(
                                TaskEvent.task_id == task_id,
                                TaskEvent.event_type == "task.cancel_requested",
                            )
                            .limit(1)
                        )
                        is not None
                    )
            except Exception:
                logger.exception("Could not read cancellation request task_id=%s", task_id)
                return False

        try:
            result = self.adapter.execute(
                task_input,
                emit=emit,
                cancellation_requested=cancellation_requested,
                process_supervisor=self.process_supervisor,
            )
        except TaskCancelled as exc:
            if not self._confirm_execution_stopped(claim):
                return
            self._finish(task_id, "cancelled", "task.cancelled", content=str(exc), claim=claim)
            return
        except TaskTimedOut as exc:
            if not self._confirm_execution_stopped(claim):
                return
            self._finish(
                task_id,
                "timed_out",
                "task.timed_out",
                content=str(exc),
                error_message=str(exc),
                claim=claim,
            )
            return
        except ExecutionLost:
            logger.error("Supervisor reports execution lost; retaining task ownership task_id=%s", task_id)
            return
        except (SupervisorUnavailable, SupervisorNotReady):
            logger.exception("Supervisor became unavailable; retaining task ownership task_id=%s", task_id)
            return
        except Exception as exc:
            safe_message = redact_text(str(exc)) or "Adapter failed"
            if not self._confirm_execution_stopped(claim):
                return
            logger.error(
                "Task adapter failed worker_id=%s task_id=%s error=%s",
                self.worker_id,
                task_id,
                safe_message,
            )
            self._finish(
                task_id,
                "failed",
                "task.failed",
                content="Adapter execution failed",
                error_message=safe_message,
                exit_code=1,
                claim=claim,
            )
            return
        try:
            leftover_processes = self.process_supervisor.active_processes()
        except ExecutionLost:
            logger.error("Supervisor reports execution lost; retaining task ownership task_id=%s", task_id)
            return
        except (SupervisorUnavailable, SupervisorNotReady):
            logger.exception("Supervisor became unavailable; retaining task ownership task_id=%s", task_id)
            return
        if not self._confirm_execution_stopped(claim):
            return
        if leftover_processes:
            self._finish(
                task_id,
                "failed",
                "task.failed",
                content="Adapter returned before its supervised process tree stopped",
                error_message="Adapter left a supervised process running",
                exit_code=1,
                claim=claim,
            )
            return
        status = "succeeded" if result.succeeded else "failed"
        event_type = "task.succeeded" if result.succeeded else "task.failed"
        self._finish(
            task_id,
            status,
            event_type,
            content=result.summary,
            exit_code=result.exit_code,
            result_summary=result.summary,
            error_message=result.error_message,
            claim=claim,
        )

    def _confirm_execution_stopped(self, claim: ExecutionClaim) -> bool:
        try:
            self.process_supervisor.close()
            if self._remote_supervisor:
                self.process_supervisor.acknowledge_finished()
            return True
        except Exception:
            logger.exception(
                "Execution stop was not confirmed; retaining task ownership task_id=%s execution_id=%s",
                claim.task_id,
                claim.execution_id,
            )
            return False

    def _finish(
        self,
        task_id: UUID,
        status: str,
        event_type: str,
        *,
        content: str,
        exit_code: int | None = None,
        result_summary: str | None = None,
        error_message: str | None = None,
        claim: ExecutionClaim | None = None,
    ) -> None:
        now = utc_now()
        with self.session_factory() as db:
            with transaction(db):
                reservation = db.execute(
                    update(Task)
                    .where(Task.id == task_id, Task.status == "running")
                    .values(updated_at=Task.updated_at)
                )
                if reservation.rowcount != 1:
                    logger.error("Task completion conflict worker_id=%s task_id=%s", self.worker_id, task_id)
                    return
                task = db.get(Task, task_id)
                if task is None or task.status != "running":
                    logger.error("Task completion conflict worker_id=%s task_id=%s", self.worker_id, task_id)
                    return
                if self._remote_supervisor:
                    if claim is None:
                        raise RuntimeError("Execution claim is required for remote process completion")
                    stop_events = db.scalars(
                        select(TaskEvent).where(
                            TaskEvent.task_id == task_id,
                            TaskEvent.event_type == "process.stop_confirmed",
                        )
                    )
                    if not any(
                        event.task_id == task_id
                        and event.event_type == "process.stop_confirmed"
                        and isinstance(event.metadata_json, dict)
                        and event.metadata_json.get("execution_id") == str(claim.execution_id)
                        and event.metadata_json.get("job_id") == str(claim.job_id)
                        for event in stop_events
                    ):
                        raise RuntimeError("Cannot finish task without durable process.stop_confirmed")
                if status in {"succeeded", "failed", "interrupted"} and db.scalar(
                    select(TaskEvent.id)
                    .where(
                        TaskEvent.task_id == task_id,
                        TaskEvent.event_type == "task.cancel_requested",
                    )
                    .limit(1)
                ) is not None:
                    status = "cancelled"
                    event_type = "task.cancelled"
                    content = "Execution stopped after cancellation request"
                    exit_code = None
                    result_summary = None
                    error_message = None
                TaskStateMachine(db).transition(
                    task_id,
                    status,
                    event_type,
                    content=content,
                    metadata={
                        "worker_id": self.worker_id,
                        "worker_instance_id": str(self.instance_id),
                        **({"execution_id": str(claim.execution_id), "job_id": str(claim.job_id)} if claim else {}),
                    },
                    exit_code=exit_code,
                    result_summary=result_summary,
                    error_message=redact_text(error_message) if error_message else None,
                )
                assignment = db.execute(
                    update(WorkerRecord)
                    .where(
                        WorkerRecord.worker_id == self.worker_id,
                        WorkerRecord.instance_id == self.instance_id,
                        WorkerRecord.current_task_id == task_id,
                    )
                    .values(
                        current_task_id=None,
                        status="stopping" if self._stop.is_set() else "idle",
                        last_heartbeat=now,
                        updated_at=now,
                    )
                )
                if assignment.rowcount != 1:
                    raise RuntimeError("Worker task ownership changed before completion was committed")


def run_worker(settings: Settings | None = None) -> None:
    from backend.storage.database import SessionLocal
    from backend.settings import get_settings

    worker = Worker(SessionLocal, settings or get_settings())
    worker.run_forever()
