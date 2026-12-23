"""Human approval decisions and task-state coordination."""

from uuid import UUID

from sqlalchemy import exists, select, update
from sqlalchemy.orm import Session

from backend.security.policy_runtime import (
    PolicyExecutionError,
    validate_decision_for_owner_approval,
)
from backend.services.db import transaction
from backend.services.errors import DomainError
from backend.services.conversation_projection import (
    project_task_assistant_message,
)
from backend.services.task_state_machine import append_event
from backend.storage.models import Approval, Task, User
from backend.storage.models.base import utc_now


class ApprovalService:
    def __init__(self, db: Session):
        self.db = db

    def get(self, user: User, approval_id: UUID) -> Approval:
        item = self.db.scalar(
            select(Approval).join(Task, Approval.task_id == Task.id)
            .where(Approval.id == approval_id, Task.user_id == user.id)
        )
        if item is None:
            raise DomainError(404, "Approval not found")
        return item

    def list(self, user: User, *, offset: int, limit: int, status: str | None) -> list[Approval]:
        query = select(Approval).join(Task, Approval.task_id == Task.id).where(Task.user_id == user.id)
        if status:
            query = query.where(Approval.status == status)
        return list(self.db.scalars(query.order_by(Approval.created_at.desc()).offset(offset).limit(limit)))

    def decide(self, user: User, approval_id: UUID, *, approve: bool, reason: str | None) -> Approval:
        with transaction(self.db):
            self.db.execute(
                update(Approval)
                .where(
                    Approval.id == approval_id,
                    Approval.status == "pending",
                    exists(
                        select(Task.id).where(
                            Task.id == Approval.task_id,
                            Task.user_id == user.id,
                        )
                    ),
                )
                .values(status=Approval.status)
            )
            approval = self.get(user, approval_id)
            task = self.db.scalar(select(Task).where(Task.id == approval.task_id).execution_options(populate_existing=True))
            if approval.status != "pending" or task is None or task.status != "pending_approval":
                raise DomainError(409, "Approval has already been processed or task state no longer permits a decision")
            if approve:
                if (
                    approval.approval_type != "task_execution"
                    or approval.requested_by != task.user_id
                ):
                    raise DomainError(
                        409,
                        "Approval does not match the task execution requirement",
                    )
                try:
                    validate_decision_for_owner_approval(task)
                except PolicyExecutionError as exc:
                    raise DomainError(
                        409,
                        exc.code,
                    ) from exc
            # Acquire SQLite's single-writer reservation and conditionally claim the approval.
            claimed = self.db.execute(
                update(Approval).where(Approval.id == approval.id, Approval.status == "pending")
                .values(status="approved" if approve else "rejected", reviewed_by=user.id, reviewed_at=utc_now(), decision_details={"reason": reason} if reason else {})
            )
            if claimed.rowcount != 1:
                raise DomainError(409, "Approval was decided concurrently")
            target = "queued" if approve else "cancelled"
            updated = self.db.execute(
                update(Task).where(Task.id == task.id, Task.status == "pending_approval")
                .values(status=target, queued_at=utc_now() if approve else Task.queued_at, finished_at=None if approve else utc_now(), updated_at=utc_now())
            )
            if updated.rowcount != 1:
                raise DomainError(409, "Task changed concurrently; approval was not applied")
            self.db.refresh(task)
            self.db.refresh(approval)
            append_event(self.db, task, "task.approval_approved" if approve else "task.approval_rejected", reason)
            if approve:
                append_event(self.db, task, "task.queued", "Task queued after approval")
            else:
                project_task_assistant_message(self.db, task)
        return approval
