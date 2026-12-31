"""Independent polling Worker process and task execution loop."""

import hashlib
import logging
import os
import socket
import sqlite3
import threading
import time
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID, uuid4

from sqlalchemy import case, exists, select, update
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import sessionmaker

from backend.adapters.base import AdapterResult, AgentAdapter, TaskCancelled, TaskInput, TaskTimedOut
from backend.process.identity import process_identity_matches, process_started_at
from backend.process.ipc import ExecutionLost, SupervisorClient, SupervisorNotReady, SupervisorUnavailable
from backend.process.supervisor import ProcessSupervisor
from backend.security.policy_engine import PROJECT_FILE_CREATE_CAPABILITY
from backend.security.policy_runtime import (
    parse_policy_decision,
    resolve_execution_profile,
    task_execution_sandbox,
)
from backend.security.redaction import redact_text
from backend.services.conversation_workspace_service import (
    ConversationWorkspaceService,
)
from backend.services.db import transaction
from backend.services.errors import DomainError
from backend.services.project_file_access import FileSystemAccessError, FileSystemContext
from backend.services.project_write_authorization import (
    is_controlled_project_file_create_task,
    is_project_write_task,
    validate_project_write_task,
)
from backend.services.project_change_service import (
    ProjectChangeReport,
    ProjectSnapshot,
    compare_project_snapshots,
    capture_project_snapshot,
)
from backend.services.project_file_operation_service import (
    DirectoryObservation,
    FileOperationSet,
    capture_directory_evidence,
    load_operation_set,
    verify_completed_file_operation_execution,
)
from backend.services.result_validator import (
    VALIDATOR_VERSION,
    ResultValidator,
    ValidationError,
    ValidationReport,
)
from backend.services.task_state_machine import (
    TERMINAL_STATES,
    TaskStateMachine,
    append_event,
)
from backend.settings import Settings
from backend.storage.models import (
    Conversation,
    Project,
    SessionRecord,
    Task,
    TaskEvent,
    Worker as WorkerRecord,
)
from backend.storage.models.base import utc_now
from backend.workers.scheduler import ExecutionClaim, Scheduler

logger = logging.getLogger(__name__)

_FINISH_RETRY_MAX_ATTEMPTS = 3
_FINISH_RETRY_BACKOFF_SECONDS = 0.25
_FINAL_ANSWER_PERSISTENCE_LIMIT = 100_000


class ValidationSpecInvalid(Exception):
    """The persisted ValidationSpec is malformed or has inconsistent data."""


class ValidationSpecStorageError(Exception):
    """Base class for database failures while reading a ValidationSpec."""


class ValidationSpecStorageTransient(ValidationSpecStorageError):
    """Transient database contention (SQLite busy/locked) while reading."""


class ValidationSpecStorageUnavailable(ValidationSpecStorageError):
    """Database session, connection, or infrastructure failure while reading."""


@dataclass
class PendingFinalization:
    """In-memory finalization state preserved across database retries.

    Only the current Worker process can hold this; it is never persisted.  The
    complete ``AdapterResult`` (including ``final_answer``) is kept here so a
    transient database failure does not discard an already-completed execution.
    """

    claim: ExecutionClaim
    result: AdapterResult
    report: ValidationReport | None = None
    validation_resolved: bool = False
    controlled_file_task: bool = False
    change_report: ProjectChangeReport | None = None
    final_snapshot: ProjectSnapshot | None = None
    directory_evidence: tuple[DirectoryObservation, ...] = ()


class Worker:
    def __init__(
        self,
        session_factory: sessionmaker,
        settings: Settings,
        *,
        adapter: AgentAdapter,
        process_supervisor=None,
        worker_id: str | None = None,
        validator: ResultValidator | None = None,
    ):
        if adapter is None:
            raise TypeError("Worker requires an explicit adapter")
        self.session_factory = session_factory
        self.settings = settings
        self.instance_id = uuid4()
        self.worker_id = worker_id or settings.worker_id or f"{socket.gethostname()}:{os.getpid()}"
        self.adapter = adapter
        self.result_validator = validator or ResultValidator()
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
        self._pending_finalization: PendingFinalization | None = None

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
        if self._pending_finalization is not None:
            return self._resume_pending_finalization()
        if self._has_owned_task():
            return self._recover_owned_task()
        self._recovery_attempts = 0
        runtime_profile = resolve_execution_profile(
            self.settings, adapter=self.adapter
        )
        with self.session_factory() as db:
            claim = Scheduler(
                db,
                runtime_profile=runtime_profile,
                settings=self.settings,
            ).claim_next(self.worker_id, self.instance_id)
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
                    if exc.status_code == 409:
                        try:
                            owned = self._has_owned_task()
                        except OperationalError:
                            owned = self._pending_finalization is not None
                        if owned:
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
                except ValidationSpecStorageError:
                    if self._pending_finalization is not None:
                        logger.warning(
                            "Validation spec storage is unavailable; retaining pending finalization "
                            "worker_id=%s instance_id=%s",
                            self.worker_id,
                            self.instance_id,
                        )
                        self._stop.wait(self.settings.worker_poll_interval)
                        continue
                    raise
                except OperationalError:
                    if self._pending_finalization is not None:
                        logger.warning(
                            "Finalization database error; retaining pending finalization "
                            "worker_id=%s instance_id=%s",
                            self.worker_id,
                            self.instance_id,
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

    @staticmethod
    def _is_transient_db_error(exc: OperationalError) -> bool:
        code = getattr(getattr(exc, "orig", None), "sqlite_errorcode", None)
        return code in {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED}

    def _load_validation_spec(self, task_id: UUID) -> dict | None:
        """Return the normalized ValidationSpec, or ``None`` when unrequested.

        Raises:
          ValidationSpecInvalid: the persisted spec is malformed or inconsistent.
          ValidationSpecStorageTransient: SQLite busy/locked while reading.
          ValidationSpecStorageUnavailable: session/connection infrastructure failure.
        """
        try:
            with self.session_factory() as db:
                events = list(
                    db.scalars(
                        select(TaskEvent)
                        .where(
                            TaskEvent.task_id == task_id,
                            TaskEvent.event_type == "task.validation_spec",
                        )
                        .order_by(TaskEvent.sequence)
                    )
                )
        except OperationalError as exc:
            if self._is_transient_db_error(exc):
                raise ValidationSpecStorageTransient(
                    "database busy while reading validation spec"
                ) from exc
            raise ValidationSpecStorageUnavailable(
                "database error while reading validation spec"
            ) from exc
        except Exception as exc:
            logger.exception("Session failure while reading validation spec task_id=%s", task_id)
            raise ValidationSpecStorageUnavailable(
                "could not read the task validation spec"
            ) from exc
        if not events:
            return None
        if len(events) > 1:
            raise ValidationSpecInvalid("multiple task.validation_spec events found")
        metadata = events[0].metadata_json
        if not isinstance(metadata, dict):
            raise ValidationSpecInvalid("task.validation_spec metadata is not an object")
        try:
            return self.result_validator.validate_spec(metadata)
        except ValidationError as exc:
            raise ValidationSpecInvalid(f"invalid persisted validation spec: {exc}") from exc

    def _load_project_root(self, task_id: UUID) -> str:
        """Load the Task's validated Project or Projectless execution root."""
        try:
            with self.session_factory() as db:
                task = db.get(Task, task_id)
                if task is None:
                    raise ValidationSpecStorageUnavailable(
                        "task not found while loading project root"
                    )
                if task.project_id is None:
                    session = db.get(SessionRecord, task.session_id)
                    if (
                        session is None
                        or session.user_id != task.user_id
                        or session.project_id is not None
                        or session.conversation_id is None
                        or not session.workspace_root
                    ):
                        raise ValidationSpecStorageUnavailable(
                            "projectless session is missing its workspace"
                        )
                    try:
                        workspace = ConversationWorkspaceService(
                            self.settings
                        ).validate_existing_workspace(
                            session.workspace_root,
                            session.conversation_id,
                        )
                    except DomainError as exc:
                        raise FileSystemAccessError(
                            "workspace is unavailable"
                        ) from exc
                    return str(workspace)
                project = db.get(Project, task.project_id)
                if (
                    project is None
                    or not project.root_path
                    or project.owner_id != task.user_id
                ):
                    raise ValidationSpecStorageUnavailable(
                        "project not found while loading project root"
                    )
                return project.root_path
        except ValidationSpecStorageError:
            raise
        except OperationalError as exc:
            if self._is_transient_db_error(exc):
                raise ValidationSpecStorageTransient(
                    "database busy while reading project root"
                ) from exc
            raise ValidationSpecStorageUnavailable(
                "database error while reading project root"
            ) from exc
        except Exception as exc:
            logger.exception("Could not read project root for validation task_id=%s", task_id)
            raise ValidationSpecStorageUnavailable(
                "could not read the project root"
            ) from exc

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
        self._record_interrupted_change_report(claim)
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

    def _record_interrupted_change_report(
        self,
        claim: ExecutionClaim,
    ) -> None:
        """Persist one incomplete report when an interrupted write has no baseline."""
        with self.session_factory() as db:
            task = db.get(Task, claim.task_id)
            if task is None or not is_project_write_task(task):
                return
            existing = db.scalar(
                select(TaskEvent.id)
                .where(
                    TaskEvent.task_id == task.id,
                    TaskEvent.event_type == "task.filesystem_changes",
                )
            )
            if existing is not None:
                events = list(
                    db.scalars(
                        select(TaskEvent).where(
                            TaskEvent.task_id == task.id,
                            TaskEvent.event_type
                            == "task.filesystem_changes",
                        )
                    )
                )
                if any(
                    isinstance(event.metadata_json, dict)
                    and event.metadata_json.get("execution_id")
                    == str(claim.execution_id)
                    for event in events
                ):
                    return
            project = (
                db.get(Project, task.project_id)
                if task.project_id is not None
                else None
            )
        record_count = 0
        total_bytes = 0
        if project is not None:
            after = capture_project_snapshot(project.root_path)
            record_count = after.record_count
            total_bytes = after.total_bytes
        with self.session_factory() as db:
            with transaction(db):
                task = db.get(Task, claim.task_id)
                if task is None or task.status != "running":
                    return
                events = list(
                    db.scalars(
                        select(TaskEvent).where(
                            TaskEvent.task_id == task.id,
                            TaskEvent.event_type
                            == "task.filesystem_changes",
                        )
                    )
                )
                if any(
                    isinstance(event.metadata_json, dict)
                    and event.metadata_json.get("execution_id")
                    == str(claim.execution_id)
                    for event in events
                ):
                    return
                append_event(
                    db,
                    task,
                    "task.filesystem_changes",
                    "Project file-state verification incomplete after interruption",
                    {
                        "status": "incomplete",
                        "reason_code": "baseline_unavailable",
                        "execution_id": str(claim.execution_id),
                        "job_id": str(claim.job_id),
                        "record_count": record_count,
                        "total_bytes": total_bytes,
                        "added": [],
                        "modified": [],
                        "deleted": [],
                    },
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
            remote_session = db.get(SessionRecord, task.session_id)
            task_id_value = task.id
            task_project_id = task.project_id
            task_type = task.task_type
            task_description = task.description
            task_timeout = task.timeout_seconds
            task_user_id = task.user_id
            task_status = task.status
            task_sandbox = task_execution_sandbox(task)
            task_policy = parse_policy_decision(
                task.policy_decision_json
            )
            controlled_operation_set: FileOperationSet | None = (
                load_operation_set(db, task_id_value)
            )
            controlled_file_task = (
                is_controlled_project_file_create_task(task)
            )
            file_operation_binding_present = bool(
                controlled_operation_set is not None
                or task_policy.file_operation_set_sha256 is not None
                or PROJECT_FILE_CREATE_CAPABILITY
                in task_policy.execution_capabilities
            )
            project_write_validation = (
                validate_project_write_task(
                    db,
                    self.settings,
                    task,
                    require_approval_binding=True,
                )
                if (
                    is_project_write_task(task)
                    or file_operation_binding_present
                )
                else None
            )
            session_conversation_id = (
                remote_session.conversation_id
                if remote_session is not None
                else None
            )
            session_workspace_root = (
                remote_session.workspace_root
                if remote_session is not None
                else None
            )
            session_project_id = (
                remote_session.project_id
                if remote_session is not None
                else None
            )
            session_user_id = (
                remote_session.user_id
                if remote_session is not None
                else None
            )
            session_status = (
                remote_session.status
                if remote_session is not None
                else None
            )
            project = (
                db.get(Project, task_project_id)
                if task_project_id is not None
                else None
            )
            task_project_root = (
                project.root_path if project is not None else None
            )
            project_status = project.status if project is not None else None
            project_owner_id = (
                project.owner_id if project is not None else None
            )
            conversation = None
            if task_project_id is None and session_conversation_id is not None:
                conversation = db.get(
                    Conversation,
                    session_conversation_id,
                )
            conversation_status = (
                conversation.status
                if conversation is not None
                else None
            )
            conversation_user_id = (
                conversation.user_id
                if conversation is not None
                else None
            )

        if task_status != "running":
            if task_status in TERMINAL_STATES:
                if not self._confirm_execution_stopped(claim):
                    logger.error(
                        "Could not confirm stopped execution for terminal task "
                        "worker_id=%s task_id=%s",
                        self.worker_id,
                        task_id,
                    )
                    return
                self._release_terminal_task_ownership(task_id)
            logger.warning(
                "Refusing to execute task that is no longer running "
                "worker_id=%s task_id=%s status=%s",
                self.worker_id,
                task_id,
                task_status,
            )
            return

        if (
            project_write_validation is not None
            and not project_write_validation.authorized
        ):
            if not self._confirm_execution_stopped(claim):
                return
            cancelled = (
                project_write_validation.reason_code
                == "project_write_disabled"
            )
            self._finish_with_retry(
                task_id=task_id,
                status="cancelled" if cancelled else "failed",
                event_type="task.cancelled" if cancelled else "task.failed",
                content=(
                    "Project write cancelled before process start"
                    if cancelled
                    else "Project write validation failed before process start"
                ),
                error_message=(
                    None
                    if cancelled
                    else "project_write_preflight_failed:"
                    f"{project_write_validation.reason_code}"
                ),
                claim=claim,
            )
            return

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

        def record_project_changes() -> (
            tuple[ProjectChangeReport, ProjectSnapshot] | None
        ):
            if (
                project_write_validation is None
                or project_write_validation.project is None
                or project_write_validation.snapshot is None
            ):
                return None
            after = capture_project_snapshot(
                project_write_validation.project.root_path
            )
            report = compare_project_snapshots(
                project_write_validation.snapshot,
                after,
            )
            emit(
                "task.filesystem_changes",
                (
                    "Project file-state verification complete"
                    if report.complete
                    else "Project file-state verification incomplete"
                ),
                report.metadata(),
            )
            return report, after

        try:
            workspace_root = None
            if task_project_id is None:
                if (
                    session_status != "active"
                    or session_user_id != task_user_id
                ):
                    raise DomainError(
                        409,
                        "Session is not active",
                    )
                if (
                    session_conversation_id is None
                    or not session_workspace_root
                    or session_project_id is not None
                ):
                    raise DomainError(
                        409,
                        "Projectless session context is invalid",
                    )
                if (
                    conversation_status != "active"
                    or conversation_user_id != task_user_id
                ):
                    raise DomainError(
                        409,
                        "Conversation is not active",
                    )
                workspace = ConversationWorkspaceService(
                    self.settings
                ).validate_existing_workspace(
                    session_workspace_root,
                    session_conversation_id,
                )
                workspace_root = str(workspace)
            elif (
                project_status != "active"
                or project_owner_id != task_user_id
                or session_status != "active"
                or session_user_id != task_user_id
                or session_project_id != task_project_id
            ):
                raise DomainError(
                    409,
                    "Project or session is not active",
                )
            task_input = TaskInput(
                id=task_id_value,
                project_id=task_project_id,
                task_type=task_type,
                description=task_description,
                timeout_seconds=task_timeout,
                workspace_root=workspace_root,
                sandbox_mode=task_sandbox,
                controlled_file_operations=controlled_file_task,
            )
            result = self.adapter.execute(
                task_input,
                emit=emit,
                cancellation_requested=cancellation_requested,
                process_supervisor=self.process_supervisor,
            )
        except TaskCancelled as exc:
            if not self._confirm_execution_stopped(claim):
                return
            record_project_changes()
            self._finish_with_retry(
                task_id=task_id,
                status="cancelled",
                event_type="task.cancelled",
                content=str(exc),
                claim=claim,
            )
            return
        except TaskTimedOut as exc:
            if not self._confirm_execution_stopped(claim):
                return
            record_project_changes()
            self._finish_with_retry(
                task_id=task_id,
                status="timed_out",
                event_type="task.timed_out",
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
            record_project_changes()
            logger.error(
                "Task adapter failed worker_id=%s task_id=%s error=%s",
                self.worker_id,
                task_id,
                safe_message,
            )
            self._finish_with_retry(
                task_id=task_id,
                status="failed",
                event_type="task.failed",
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
        change_evidence = record_project_changes()
        change_report = (
            change_evidence[0] if change_evidence is not None else None
        )
        final_snapshot = (
            change_evidence[1] if change_evidence is not None else None
        )
        if leftover_processes:
            self._finish_with_retry(
                task_id=task_id,
                status="failed",
                event_type="task.failed",
                content="Adapter returned before its supervised process tree stopped",
                error_message="Adapter left a supervised process running",
                exit_code=1,
                claim=claim,
            )
            return
        if result.succeeded:
            if controlled_file_task:
                directory_evidence: tuple[
                    DirectoryObservation, ...
                ] = ()
                if (
                    controlled_operation_set is not None
                    and task_project_root is not None
                ):
                    directory_evidence = capture_directory_evidence(
                        task_project_root,
                        controlled_operation_set.project_root_identity,
                        controlled_operation_set,
                    )
                self._finish_succeeded_execution(
                    task_id,
                    result,
                    claim,
                    controlled_file_task=True,
                    change_report=change_report,
                    final_snapshot=final_snapshot,
                    directory_evidence=directory_evidence,
                )
                return
            if change_report is not None and not change_report.complete:
                self._finish_with_retry(
                    task_id=task_id,
                    status="failed",
                    event_type="task.failed",
                    content="Project file-state verification incomplete",
                    error_message=(
                        "project_change_verification_incomplete:"
                        f"{change_report.reason_code or 'unknown'}"
                    ),
                    claim=claim,
                    execution_result=result,
                )
                return
            self._finish_succeeded_execution(task_id, result, claim)
            return
        self._finish_with_retry(
            task_id=task_id,
            status="failed",
            event_type="task.failed",
            content=result.summary,
            exit_code=result.exit_code,
            result_summary=result.summary,
            error_message=result.error_message,
            claim=claim,
            execution_result=result,
        )

    def _release_terminal_task_ownership(self, task_id: UUID) -> bool:
        """Release Worker ownership only when the Task is already terminal."""
        terminal_task_exists = exists(
            select(Task.id).where(
                Task.id == task_id,
                Task.status.in_(TERMINAL_STATES),
            )
        )
        now = utc_now()
        with self.session_factory() as db:
            with transaction(db):
                released = db.execute(
                    update(WorkerRecord)
                    .where(
                        WorkerRecord.worker_id == self.worker_id,
                        WorkerRecord.instance_id == self.instance_id,
                        WorkerRecord.current_task_id == task_id,
                        terminal_task_exists,
                    )
                    .values(
                        current_task_id=None,
                        status="stopping" if self._stop.is_set() else "idle",
                        last_heartbeat=now,
                        updated_at=now,
                    )
                )
        if released.rowcount == 1:
            logger.info(
                "Released ownership for already-terminal task "
                "worker_id=%s task_id=%s",
                self.worker_id,
                task_id,
            )
            return True
        return False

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

    @staticmethod
    def _finalization_plan(
        result: AdapterResult, report: ValidationReport | None
    ) -> tuple[str, str, str | None]:
        """Derive the task terminal state from an execution result and report."""
        if report is None or report.status == "not_requested":
            return "succeeded", "task.succeeded", result.error_message
        if report.status == "passed":
            return "succeeded", "task.succeeded", None
        problem_rules = [
            rule for rule in report.rule_results if rule.status in {"failed", "error"}
        ]
        error_message = report.reason
        if not error_message and problem_rules:
            error_message = problem_rules[0].reason or (
                f"validation rule {problem_rules[0].id} failed"
            )
        if not error_message:
            error_message = "Business validation failed"
        return "failed", "task.failed", error_message

    def _finish_succeeded_execution(
        self,
        task_id: UUID,
        result: AdapterResult,
        claim: ExecutionClaim,
        *,
        controlled_file_task: bool = False,
        change_report: ProjectChangeReport | None = None,
        final_snapshot: ProjectSnapshot | None = None,
        directory_evidence: tuple[DirectoryObservation, ...] = (),
    ) -> None:
        """Build a pending finalization and attempt it once.

        The Supervisor stop confirmation has already been obtained by the
        caller.  The pending object keeps the original ``AdapterResult`` so a
        transient database failure never discards a completed execution.
        """
        pending = PendingFinalization(
            claim=claim,
            result=result,
            controlled_file_task=controlled_file_task,
            change_report=change_report,
            final_snapshot=final_snapshot,
            directory_evidence=directory_evidence,
        )
        self._pending_finalization = pending
        self._attempt_pending_finalization(pending)
        self._pending_finalization = None

    def _resume_pending_finalization(self) -> bool:
        pending = self._pending_finalization
        if pending is None:
            return False
        task_id = pending.claim.task_id

        try:
            if self._has_manual_review(task_id):
                logger.warning(
                    "Task is under manual review; refusing pending finalization "
                    "worker_id=%s task_id=%s",
                    self.worker_id,
                    task_id,
                )
                return False
        except Exception:
            logger.exception(
                "Could not check manual review before pending finalization task_id=%s",
                task_id,
            )
            return False

        try:
            committed = self._finalization_already_committed(pending)
        except Exception:
            logger.exception(
                "Could not verify pending finalization state task_id=%s", task_id
            )
            return False
        if committed:
            logger.info(
                "Pending finalization already committed idempotently "
                "task_id=%s execution_id=%s",
                task_id,
                pending.claim.execution_id,
            )
            self._pending_finalization = None
            return True

        try:
            db_claim = self._owned_claim_from_db()
        except Exception:
            logger.exception(
                "Could not rebuild execution identity for pending finalization task_id=%s",
                task_id,
            )
            return False
        if db_claim is None or db_claim != pending.claim:
            logger.error(
                "Pending finalization identity mismatch worker_id=%s task_id=%s",
                self.worker_id,
                task_id,
            )
            return False

        self._attempt_pending_finalization(pending)
        self._pending_finalization = None
        return True

    def _attempt_pending_finalization(self, pending: PendingFinalization) -> None:
        """Resolve validation (if needed) and finalize one bounded batch."""
        if not pending.validation_resolved:
            try:
                spec = self._load_validation_spec(pending.claim.task_id)
            except ValidationSpecInvalid as exc:
                pending.report = ValidationReport(
                    status="error",
                    validator_version=VALIDATOR_VERSION,
                    rule_results=[],
                    reason=str(exc),
                    error_code="spec_invalid",
                )
            except ValidationSpecStorageError:
                raise
            except Exception:
                logger.exception(
                    "ResultValidator raised unexpectedly while resolving spec task_id=%s",
                    pending.claim.task_id,
                )
                pending.report = ValidationReport(
                    status="error",
                    validator_version=VALIDATOR_VERSION,
                    rule_results=[],
                    reason="business validation failed due to an internal error",
                    error_code="validator_error",
                )
            else:
                if spec is None:
                    pending.report = None
                else:
                    pending.report = self._run_validation(pending, spec)
            pending.validation_resolved = True

        status, event_type, error_message = self._finalization_plan(
            pending.result, pending.report
        )
        self._finish_with_retry(
            task_id=pending.claim.task_id,
            status=status,
            event_type=event_type,
            content=pending.result.summary,
            exit_code=pending.result.exit_code,
            result_summary=pending.result.summary,
            error_message=error_message,
            claim=pending.claim,
            execution_result=pending.result,
            validation_report=pending.report,
            controlled_file_task=pending.controlled_file_task,
            change_report=pending.change_report,
            final_snapshot=pending.final_snapshot,
            directory_evidence=pending.directory_evidence,
        )

    def _run_validation(
        self, pending: PendingFinalization, spec: dict
    ) -> ValidationReport:
        filesystem = None
        if any(
            rule.get("type") == "file_exists"
            for rule in spec.get("rules", [])
        ):
            try:
                project_root = self._load_project_root(pending.claim.task_id)
                filesystem = FileSystemContext(project_root)
            except ValidationSpecStorageError:
                raise
            except FileSystemAccessError as exc:
                return ValidationReport(
                    status="error",
                    validator_version=VALIDATOR_VERSION,
                    rule_results=[],
                    reason=str(exc),
                    error_code="file_error",
                )
        try:
            return self.result_validator.validate(
                spec,
                final_answer=pending.result.final_answer,
                final_answer_truncated=pending.result.final_answer_truncated,
                filesystem=filesystem,
            )
        except Exception:
            logger.exception(
                "ResultValidator raised unexpectedly task_id=%s",
                pending.claim.task_id,
            )
            return ValidationReport(
                status="error",
                validator_version=VALIDATOR_VERSION,
                rule_results=[],
                reason="business validation failed due to an internal error",
                error_code="validator_error",
            )

    def _finalization_already_committed(self, pending: PendingFinalization) -> bool:
        """True when the same Execution has already been finalized idempotently."""
        task_id = pending.claim.task_id
        with self.session_factory() as db:
            task = db.get(Task, task_id)
            if task is None or task.status == "running":
                return False
            result_event = db.scalar(
                select(TaskEvent)
                .where(
                    TaskEvent.task_id == task_id,
                    TaskEvent.event_type == "task.execution_result",
                )
                .order_by(TaskEvent.sequence.desc())
                .limit(1)
            )
            if result_event is None:
                return False
            metadata = result_event.metadata_json
            return isinstance(metadata, dict) and metadata.get("execution_id") == str(
                pending.claim.execution_id
            )

    def _finish_with_retry(
        self,
        *,
        task_id: UUID,
        status: str,
        event_type: str,
        content: str,
        exit_code: int | None = None,
        result_summary: str | None = None,
        error_message: str | None = None,
        claim: ExecutionClaim | None = None,
        execution_result: AdapterResult | None = None,
        validation_report: ValidationReport | None = None,
        controlled_file_task: bool = False,
        change_report: ProjectChangeReport | None = None,
        final_snapshot: ProjectSnapshot | None = None,
        directory_evidence: tuple[DirectoryObservation, ...] = (),
    ) -> None:
        """Finalize a task with bounded retries for transient database errors.

        Only SQLite busy/locked failures are retried; the already-obtained
        ``AdapterResult`` and ``ValidationReport`` are reused verbatim and the
        adapter is never re-invoked.  Safety errors such as a missing durable
        ``process.stop_confirmed`` propagate immediately.
        """
        for attempt in range(1, _FINISH_RETRY_MAX_ATTEMPTS + 1):
            try:
                self._finish(
                    task_id,
                    status,
                    event_type,
                    content=content,
                    exit_code=exit_code,
                    result_summary=result_summary,
                    error_message=error_message,
                    claim=claim,
                    execution_result=execution_result,
                    validation_report=validation_report,
                    controlled_file_task=controlled_file_task,
                    change_report=change_report,
                    final_snapshot=final_snapshot,
                    directory_evidence=directory_evidence,
                )
                return
            except DomainError as exc:
                if exc.status_code == 409 and exc.detail == "Database is busy; refresh and retry":
                    if attempt >= _FINISH_RETRY_MAX_ATTEMPTS:
                        raise
                    self._stop.wait(_FINISH_RETRY_BACKOFF_SECONDS)
                    continue
                raise
            except OperationalError:
                if attempt >= _FINISH_RETRY_MAX_ATTEMPTS:
                    raise
                self._stop.wait(_FINISH_RETRY_BACKOFF_SECONDS)
                continue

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
        execution_result: AdapterResult | None = None,
        validation_report: ValidationReport | None = None,
        controlled_file_task: bool = False,
        change_report: ProjectChangeReport | None = None,
        final_snapshot: ProjectSnapshot | None = None,
        directory_evidence: tuple[DirectoryObservation, ...] = (),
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
                persisted_final_answer: str | None = None
                persisted_final_answer_truncated = False
                effective_execution_result = execution_result
                controlled_metadata: dict[str, object] = {}
                if controlled_file_task and status == "succeeded":
                    if claim is None:
                        completion_complete = False
                        completion_reason = "execution_claim_missing"
                        operation_set_id = None
                        run_id = None
                    else:
                        verdict = verify_completed_file_operation_execution(
                            db,
                            task,
                            execution_id=claim.execution_id,
                            job_id=claim.job_id,
                            change_report=change_report,
                            final_snapshot=final_snapshot,
                            directory_observations=directory_evidence,
                        )
                        completion_complete = verdict.complete
                        completion_reason = verdict.reason_code
                        operation_set_id = verdict.operation_set_id
                        run_id = verdict.run_id
                    controlled_metadata = {
                        "controlled_file_operation_verified": (
                            completion_complete
                        ),
                        **(
                            {
                                "controlled_file_operation_reason": (
                                    completion_reason
                                )
                            }
                            if completion_reason
                            else {}
                        ),
                        **(
                            {
                                "file_operation_set_id": str(
                                    operation_set_id
                                )
                            }
                            if operation_set_id is not None
                            else {}
                        ),
                        **(
                            {"file_operation_run_id": str(run_id)}
                            if run_id is not None
                            else {}
                        ),
                    }
                    if not completion_complete:
                        reason = (
                            completion_reason or "verification_failed"
                        )
                        status = "failed"
                        event_type = "task.failed"
                        content = (
                            "Controlled file operation completion "
                            "verification failed"
                        )
                        result_summary = content
                        error_message = (
                            "controlled_file_operation_not_completed:"
                            f"{reason}"
                        )
                        if execution_result is not None:
                            effective_execution_result = AdapterResult(
                                False,
                                execution_result.summary,
                                exit_code=execution_result.exit_code,
                                error_message=error_message,
                                final_answer=execution_result.final_answer,
                                final_answer_truncated=(
                                    execution_result.final_answer_truncated
                                ),
                            )
                if effective_execution_result is not None:
                    final_answer_digest = None
                    if effective_execution_result.final_answer is not None:
                        final_answer_digest = "sha256:" + hashlib.sha256(
                            effective_execution_result.final_answer.encode(
                                "utf-8"
                            )
                        ).hexdigest()
                    append_event(
                        db,
                        task,
                        "task.execution_result",
                        effective_execution_result.summary[:2000],
                        {
                            **(
                                {
                                    "execution_id": str(claim.execution_id),
                                    "job_id": str(claim.job_id),
                                }
                                if claim is not None
                                else {}
                            ),
                            "exit_code": effective_execution_result.exit_code,
                            "succeeded": effective_execution_result.succeeded,
                            "final_answer_truncated": (
                                effective_execution_result.final_answer_truncated
                            ),
                            "final_answer_digest": final_answer_digest,
                            **controlled_metadata,
                        },
                    )
                    if effective_execution_result.final_answer is not None:
                        persisted_final_answer = (
                            effective_execution_result.final_answer
                        )
                        persisted_final_answer_truncated = bool(
                            effective_execution_result.final_answer_truncated
                        )
                        if (
                            len(persisted_final_answer)
                            > _FINAL_ANSWER_PERSISTENCE_LIMIT
                        ):
                            persisted_final_answer = persisted_final_answer[
                                :_FINAL_ANSWER_PERSISTENCE_LIMIT
                            ]
                            persisted_final_answer_truncated = True
                if validation_report is not None:
                    report_content = {
                        "passed": "Business validation passed",
                        "failed": "Business validation failed",
                        "error": "Business validation error",
                    }.get(validation_report.status, "Business validation completed")
                    append_event(
                        db,
                        task,
                        "task.validation_report",
                        report_content,
                        {
                            **(
                                {
                                    "execution_id": str(claim.execution_id),
                                    "job_id": str(claim.job_id),
                                }
                                if claim is not None
                                else {}
                            ),
                            "validator_version": validation_report.validator_version,
                            "validation_status": validation_report.status,
                            "answer_digest": validation_report.answer_digest,
                            "rule_results": [
                                rule.to_dict() for rule in validation_report.rule_results
                            ],
                            "error_code": validation_report.error_code,
                        },
                    )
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
                    if execution_result is not None:
                        persisted_final_answer = None
                        persisted_final_answer_truncated = False
                if execution_result is not None or status == "cancelled":
                    task.final_answer = persisted_final_answer
                    task.final_answer_truncated = (
                        persisted_final_answer_truncated
                    )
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
    from backend.adapters.factory import create_worker_adapter
    from backend.storage.database import SessionLocal
    from backend.settings import get_settings

    resolved_settings = settings or get_settings()
    adapter = create_worker_adapter(
        session_factory=SessionLocal, settings=resolved_settings
    )
    worker = Worker(SessionLocal, resolved_settings, adapter=adapter)
    worker.run_forever()
