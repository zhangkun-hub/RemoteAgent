"""Transactional queued-task scheduler shared by independent Worker processes."""

from dataclasses import dataclass
from uuid import UUID, uuid4

from sqlalchemy import Integer, cast, func, select, update
from sqlalchemy.orm import Session

from backend.services.db import transaction
from backend.services.errors import DomainError
from backend.services.task_state_machine import TaskStateMachine
from backend.services.task_state_machine import append_event
from backend.storage.models import Task, Worker
from backend.storage.models.base import utc_now


@dataclass(frozen=True)
class ExecutionClaim:
    task_id: UUID
    execution_id: UUID
    job_id: UUID


class Scheduler:
    def __init__(self, db: Session):
        self.db = db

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

            running_projects = select(Task.project_id).where(Task.status == "running")
            task = self.db.scalar(
                select(Task)
                .where(Task.status == "queued", Task.project_id.not_in(running_projects))
                .order_by(
                    func.min(
                        9,
                        Task.priority
                        + cast((func.julianday("now") - func.julianday(Task.created_at)) * 24, Integer),
                    ).desc(),
                    Task.created_at.asc(),
                    Task.id.asc(),
                )
                .limit(1)
            )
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
