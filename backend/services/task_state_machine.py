"""Centralized task state transitions and ordered event creation."""

from typing import Any
from uuid import UUID

from sqlalchemy import func, select, update
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session

from backend.services.db import transaction
from backend.services.errors import DomainError
from backend.services.conversation_projection import (
    project_task_assistant_message,
)
from backend.security.policy_runtime import (
    PolicyExecutionError,
    require_queue_transition_evidence,
)
from backend.security.redaction import redact_metadata, redact_text
from backend.storage.models import Task, TaskEvent
from backend.storage.models.base import utc_now

ALLOWED_TRANSITIONS = {
    "pending_approval": {"queued", "cancelled"},
    "queued": {"running", "cancelled"},
    "running": {"succeeded", "failed", "cancelled", "timed_out", "interrupted"},
}
TERMINAL_STATES = {"succeeded", "failed", "cancelled", "timed_out", "interrupted"}


def append_event(db: Session, task: Task, event_type: str, content: str | None = None, metadata: dict[str, Any] | None = None) -> TaskEvent:
    # SQLite allows one writer at a time. The conditional/no-op row update obtains
    # the write reservation before MAX(sequence), preventing concurrent duplicates.
    db.execute(update(Task).where(Task.id == task.id).values(updated_at=Task.updated_at))
    last_sequence = db.scalar(select(func.max(TaskEvent.sequence)).where(TaskEvent.task_id == task.id)) or 0
    event = TaskEvent(
        task_id=task.id,
        sequence=last_sequence + 1,
        event_type=event_type,
        content=redact_text(content) if content else None,
        metadata_json=redact_metadata(metadata) if metadata else None,
        created_at=utc_now(),
    )
    db.add(event)
    db.flush()
    return event


class TaskStateMachine:
    def __init__(self, db: Session):
        self.db = db

    def transition(
        self,
        task_id: UUID,
        new_status: str,
        event_type: str,
        *,
        content: str | None = None,
        metadata: dict[str, Any] | None = None,
        exit_code: int | None = None,
        result_summary: str | None = None,
        error_message: str | None = None,
    ) -> Task:
        with transaction(self.db):
            # Production sessions use autoflush=False. Flush pending task fields
            # (notably Worker-written final_answer) before the transition refresh
            # and assistant-message projection read the row back.
            self.db.flush()
            try:
                reservation = self.db.execute(
                    update(Task)
                    .where(Task.id == task_id)
                    .values(updated_at=Task.updated_at)
                )
            except OperationalError as exc:
                raise DomainError(409, "Database is busy; refresh and retry the task transition") from exc
            if reservation.rowcount != 1:
                raise DomainError(404, "Task not found")
            task = self.db.scalar(select(Task).where(Task.id == task_id).execution_options(populate_existing=True))
            if task is None:  # Guard against concurrent physical removal.
                raise DomainError(404, "Task not found")
            allowed = ALLOWED_TRANSITIONS.get(task.status, set())
            if (
                task.status == "queued"
                and new_status == "failed"
                and task.execution_backend == "hpc"
            ):
                allowed = set(allowed) | {"failed"}
            if new_status not in allowed:
                raise DomainError(409, f"Task cannot transition from {task.status} to {new_status}")
            if task.status == "pending_approval" and new_status == "queued":
                try:
                    require_queue_transition_evidence(self.db, task)
                except PolicyExecutionError as exc:
                    raise DomainError(
                        409,
                        exc.code,
                    ) from exc
            try:
                result = self.db.execute(
                    update(Task)
                    .where(Task.id == task_id, Task.status == task.status)
                    .values(
                        status=new_status,
                        updated_at=utc_now(),
                        **({"queued_at": utc_now()} if new_status == "queued" else {}),
                        **({"started_at": utc_now()} if new_status == "running" else {}),
                        **({"finished_at": utc_now()} if new_status in TERMINAL_STATES else {}),
                        **({"exit_code": exit_code} if exit_code is not None else {}),
                        **({"result_summary": redact_text(result_summary)} if result_summary is not None else {}),
                        **({"error_message": redact_text(error_message)} if error_message is not None else {}),
                    )
                )
            except OperationalError as exc:
                raise DomainError(409, "Database is busy; refresh and retry the task transition") from exc
            if result.rowcount != 1:
                raise DomainError(409, "Task state changed concurrently; refresh and retry")
            self.db.refresh(task)
            append_event(self.db, task, event_type, content, metadata)
            if new_status in TERMINAL_STATES:
                project_task_assistant_message(self.db, task)
        return task
