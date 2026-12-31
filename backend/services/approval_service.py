"""Human approval decisions and task-state coordination."""

from uuid import UUID

from sqlalchemy import exists, select, update
from sqlalchemy.orm import Session

from backend.hpc.dmrg_task_service import (
    DmrgBindingError,
    load_frozen_dmrg_artifacts,
    validate_frozen_dmrg_binding,
)
from backend.security.policy_runtime import (
    PolicyExecutionError,
    parse_policy_decision,
    validate_decision_for_owner_approval,
)
from backend.security.policy_engine import PROJECT_FILE_CREATE_CAPABILITY
from backend.services.db import transaction
from backend.services.errors import DomainError
from backend.services.conversation_projection import (
    project_task_assistant_message,
)
from backend.services.project_write_authorization import (
    is_project_write_task,
    validate_project_write_task,
)
from backend.services.project_file_operation_service import (
    verify_task_operation_set,
)
from backend.services.task_state_machine import append_event
from backend.storage.models import Approval, HpcJob, Task, User
from backend.storage.models.base import utc_now
from backend.settings import Settings, get_settings


class ApprovalRevalidationError(DomainError):
    """A durable revalidation failure with no Approval/Task state change."""


class ApprovalService:
    def __init__(
        self,
        db: Session,
        *,
        settings: Settings | None = None,
    ):
        self.db = db
        self.settings = settings or get_settings()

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
        revalidation_failure: str | None = None
        approved_write_identity: list[int] | None = None
        approved_file_operation_set_sha256: str | None = None
        approved_file_operation_bindings: dict[str, object] | None = None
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
            hpc_job = None
            if task.execution_backend == "hpc":
                hpc_job = self.db.scalar(
                    select(HpcJob).where(HpcJob.task_id == task.id)
                )
                if (
                    hpc_job is None
                    or hpc_job.state != "pending_submit"
                ):
                    raise DomainError(
                        409,
                        "HPC job is not waiting for approval",
                    )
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
                if is_project_write_task(task):
                    revalidated = validate_project_write_task(
                        self.db,
                        self.settings,
                        task,
                    )
                    if not revalidated.authorized:
                        revalidation_failure = (
                            revalidated.reason_code
                            or "project_write_not_authorized"
                        )
                        append_event(
                            self.db,
                            task,
                            "task.approval_revalidation_failed",
                            "Project write approval revalidation failed",
                            {
                                "approval_id": str(approval.id),
                                "actor_user_id": str(user.id),
                                "project_id": str(task.project_id),
                                "reason_code": revalidation_failure,
                            },
                        )
                    elif (
                        revalidated.snapshot is not None
                        and revalidated.snapshot.root_identity
                    ):
                        approved_write_identity = list(
                            revalidated.snapshot.root_identity
                        )
                        decision = parse_policy_decision(
                            task.policy_decision_json
                        )
                        if (
                            PROJECT_FILE_CREATE_CAPABILITY
                            in decision.execution_capabilities
                        ):
                            file_validation = (
                                verify_task_operation_set(
                                    self.db,
                                    self.settings,
                                    task,
                                    approval=approval,
                                    require_approved=False,
                                )
                            )
                            if (
                                not file_validation.authorized
                                or file_validation.operation_set is None
                            ):
                                revalidation_failure = (
                                    file_validation.reason_code
                                    or "file_operation_not_authorized"
                                )
                                append_event(
                                    self.db,
                                    task,
                                    "task.approval_revalidation_failed",
                                    "File operation approval revalidation failed",
                                    {
                                        "approval_id": str(approval.id),
                                        "actor_user_id": str(user.id),
                                        "project_id": str(task.project_id),
                                        "reason_code": (
                                            revalidation_failure
                                        ),
                                    },
                                )
                            else:
                                operation_set = (
                                    file_validation.operation_set
                                )
                                approved_file_operation_set_sha256 = (
                                    operation_set.operation_set_sha256
                                )
                                approved_file_operation_bindings = {
                                    "task_id": str(task.id),
                                    "project_id": str(
                                        operation_set.project_id
                                    ),
                                    "project_root_identity": list(
                                        operation_set.project_root_identity
                                    ),
                                    "file_operation_set_id": str(
                                        operation_set.operation_set_id
                                    ),
                                    "file_operation_set_sha256": (
                                        operation_set.operation_set_sha256
                                    ),
                                    "policy_rule": decision.rule_id,
                                    "execution_profile_id": (
                                        decision.execution_profile_id
                                    ),
                                }
                if (
                    task.execution_backend == "hpc"
                    and task.task_type == "hpc_dmrg"
                ):
                    assert hpc_job is not None
                    try:
                        artifacts = load_frozen_dmrg_artifacts(
                            self.db,
                            task.id,
                        )
                        validate_frozen_dmrg_binding(
                            task,
                            hpc_job,
                            artifacts,
                            approval=approval,
                            settings=self.settings,
                        )
                    except DmrgBindingError as exc:
                        raise DomainError(409, exc.code) from exc
            if revalidation_failure is None:
                # Acquire SQLite's single-writer reservation and conditionally claim the approval.
                now = utc_now()
                decision_details = (
                    {"reason": reason} if reason else {}
                )
                if approved_write_identity is not None:
                    decision_details["project_root_identity"] = (
                        approved_write_identity
                    )
                if approved_file_operation_set_sha256 is not None:
                    decision_details[
                        "file_operation_set_sha256"
                    ] = approved_file_operation_set_sha256
                if approved_file_operation_bindings is not None:
                    decision_details.update(
                        approved_file_operation_bindings
                    )
                claimed = self.db.execute(
                    update(Approval).where(Approval.id == approval.id, Approval.status == "pending")
                    .values(
                        status="approved" if approve else "rejected",
                        reviewed_by=user.id,
                        reviewed_at=now,
                        decision_details=decision_details,
                    )
                )
                if claimed.rowcount != 1:
                    raise DomainError(409, "Approval was decided concurrently")
                target = "queued" if approve else "cancelled"
                updated = self.db.execute(
                    update(Task).where(Task.id == task.id, Task.status == "pending_approval")
                    .values(status=target, queued_at=now if approve else Task.queued_at, finished_at=None if approve else now, updated_at=now)
                )
                if updated.rowcount != 1:
                    raise DomainError(409, "Task changed concurrently; approval was not applied")
                if not approve and hpc_job is not None:
                    hpc_job.state = "cancelled"
                    hpc_job.finished_at = now
                    hpc_job.updated_at = now
                    hpc_job.last_error = None
                    hpc_job.claim_owner = None
                    hpc_job.claim_token = None
                    hpc_job.lease_expires_at = None
                self.db.refresh(task)
                self.db.refresh(approval)
                append_event(self.db, task, "task.approval_approved" if approve else "task.approval_rejected", reason)
                if approve:
                    append_event(self.db, task, "task.queued", "Task queued after approval")
                else:
                    if task.execution_backend == "hpc":
                        append_event(
                            self.db,
                            task,
                            "task.cancelled",
                            "Task cancelled after approval rejection",
                        )
                    project_task_assistant_message(self.db, task)
            else:
                self.db.refresh(approval)
        if revalidation_failure is not None:
            raise ApprovalRevalidationError(
                409,
                revalidation_failure,
            )
        return approval
