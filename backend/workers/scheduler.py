"""Transactional queued-task scheduler shared by independent Worker processes."""

from dataclasses import dataclass
from uuid import UUID, uuid4

from sqlalchemy import Integer, cast, exists, func, select, update
from sqlalchemy.orm import Session, aliased

from backend.security.policy_engine import (
    PROJECT_FILE_CREATE_CAPABILITY,
    PROJECT_FILE_CREATE_RULE,
)
from backend.security.policy_runtime import (
    PolicyExecutionError,
    RuntimeExecutionProfile,
    resolve_execution_profile,
    task_requires_write_admission,
    validate_task_for_execution,
)
from backend.services.db import transaction
from backend.services.errors import DomainError
from backend.services.project_file_operation_service import (
    load_operation_set,
)
from backend.services.project_write_authorization import (
    validate_project_write_for_scheduling,
)
from backend.services.runtime_write_gate import read_runtime_write_gate
from backend.services.task_state_machine import TaskStateMachine, append_event
from backend.settings import Settings, get_settings
from backend.storage.models import Task, TaskEvent, Worker
from backend.storage.models.base import utc_now


@dataclass(frozen=True)
class ExecutionClaim:
    task_id: UUID
    execution_id: UUID
    job_id: UUID


class Scheduler:
    def __init__(
        self,
        db: Session,
        runtime_profile: RuntimeExecutionProfile | None = None,
        settings: Settings | None = None,
    ):
        self.db = db
        self.settings = settings
        self.runtime_profile = runtime_profile or resolve_execution_profile(
            get_settings()
        )

    def claim_next(self, worker_id: str, instance_id: UUID) -> ExecutionClaim | None:
        """Claim one queued task while holding SQLite's single-writer reservation."""
        with transaction(self.db):
            worker_result = self.db.execute(
                update(Worker)
                .where(
                    Worker.worker_id == worker_id,
                    Worker.instance_id == instance_id,
                    Worker.status == "idle",
                    Worker.current_task_id.is_(None),
                )
                .values(updated_at=Worker.updated_at)
            )
            if worker_result.rowcount != 1:
                raise DomainError(409, "Worker is not idle or its instance has changed")

            project_running_task = aliased(Task)
            session_running_task = aliased(Task)
            project_slot_taken = exists(
                select(project_running_task.id).where(
                    Task.project_id.is_not(None),
                    project_running_task.status == "running",
                    project_running_task.execution_backend == "local",
                    project_running_task.project_id == Task.project_id,
                )
            )
            session_slot_taken = exists(
                select(session_running_task.id).where(
                    Task.project_id.is_(None),
                    session_running_task.status == "running",
                    session_running_task.execution_backend == "local",
                    session_running_task.session_id == Task.session_id,
                )
            )
            blocked = exists(
                select(TaskEvent.id).where(
                    TaskEvent.task_id == Task.id,
                    TaskEvent.event_type == "task.policy_execution_blocked",
                )
            )
            candidates = list(
                self.db.scalars(
                    select(Task)
                    .where(
                        Task.status == "queued",
                        Task.execution_backend == "local",
                        ~project_slot_taken,
                        ~session_slot_taken,
                        ~blocked,
                    )
                    .order_by(
                        func.min(
                            9,
                            Task.priority
                            + cast(
                                (
                                    func.julianday("now")
                                    - func.julianday(Task.created_at)
                                )
                                * 24,
                                Integer,
                            ),
                        ).desc(),
                        Task.created_at.asc(),
                        Task.id.asc(),
                    )
                    .limit(100)
                )
            )
            task = None
            for candidate in candidates:
                try:
                    decision = validate_task_for_execution(
                        self.db,
                        candidate,
                        self.runtime_profile,
                    )
                except PolicyExecutionError as exc:
                    append_event(
                        self.db,
                        candidate,
                        "task.policy_execution_blocked",
                        "Task blocked by policy execution check",
                        {"reason_code": exc.code},
                    )
                    continue
                requires_file_binding_check = bool(
                    decision is not None
                    and (
                        decision.rule_id
                        == PROJECT_FILE_CREATE_RULE.rule_id
                        or decision.file_operation_set_sha256 is not None
                        or PROJECT_FILE_CREATE_CAPABILITY
                        in decision.execution_capabilities
                    )
                ) or load_operation_set(self.db, candidate.id) is not None
                if requires_file_binding_check:
                    if self.settings is None:
                        append_event(
                            self.db,
                            candidate,
                            "task.policy_execution_blocked",
                            "Task blocked by missing scheduling settings",
                            {
                                "reason_code": (
                                    "project_file_create_settings_missing"
                                )
                            },
                        )
                        continue
                    scheduling_validation = (
                        validate_project_write_for_scheduling(
                            self.db,
                            self.settings,
                            candidate,
                        )
                    )
                    if not scheduling_validation.authorized:
                        append_event(
                            self.db,
                            candidate,
                            "task.policy_execution_blocked",
                            "Task blocked by file-operation scheduling check",
                            {
                                "reason_code": (
                                    scheduling_validation.reason_code
                                    or "file_operation_not_authorized"
                                )
                            },
                        )
                        continue
                if (
                    task_requires_write_admission(candidate)
                    and not read_runtime_write_gate(self.db).is_open
                ):
                    continue
                task = candidate
                break
            if task is None:
                return None

            # State and event update use the central CAS state machine. The outer
            # transaction also binds the Worker ownership update to that change.
            execution_id = uuid4()
            job_id = uuid4()
            TaskStateMachine(self.db).transition(
                task.id,
                "running",
                "task.started",
                metadata={"worker_id": worker_id, "worker_instance_id": str(instance_id)},
            )
            append_event(
                self.db,
                task,
                "execution.created",
                metadata={
                    "execution_id": str(execution_id),
                    "job_id": str(job_id),
                    "worker_id": worker_id,
                    "worker_instance_id": str(instance_id),
                },
            )
            assignment = self.db.execute(
                update(Worker)
                .where(
                    Worker.worker_id == worker_id,
                    Worker.instance_id == instance_id,
                    Worker.status == "idle",
                    Worker.current_task_id.is_(None),
                )
                .values(current_task_id=task.id, status="running", updated_at=utc_now())
            )
            if assignment.rowcount != 1:
                raise DomainError(409, "Worker assignment changed concurrently")
            return ExecutionClaim(task.id, execution_id, job_id)
