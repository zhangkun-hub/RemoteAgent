"""Task creation, querying, cancellation, and event history."""

from __future__ import annotations

from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import select, update
from sqlalchemy.orm import Session

from backend.security.policy_engine import (
    GENERIC_AGENT_OPERATION,
    HPC_SLURM_ADAPTER,
    HPC_SLURM_CAPABILITIES,
    HPC_SLURM_OPERATION,
    HPC_SLURM_PROFILE,
    MOCK_OPERATION,
    PROJECT_FILE_CREATE_OPERATION,
    ApprovalScope,
    PolicyEngine,
    PolicyContext,
    PolicyEvaluationError,
    RiskLevel,
)
from backend.security.policy_runtime import (
    build_policy_context,
    policy_decision_snapshot,
)
from backend.services.db import transaction
from backend.services.errors import DomainError
from backend.security.redaction import redact_metadata, redact_text
from backend.services.result_validator import ResultValidator, ValidationError
from backend.services.project_service import ProjectService
from backend.services.project_file_operation_service import (
    FileOperationSpecError,
    FileOperationSet,
    operation_set_summary,
    persist_operation_set,
    prepare_operation_set,
)
from backend.services.task_state_machine import TaskStateMachine, append_event
from backend.settings import Settings, get_settings
from backend.storage.models import (
    Approval,
    Conversation,
    HpcJob,
    Project,
    SessionRecord,
    Task,
    TaskEvent,
    User,
)
from backend.storage.models.base import utc_now


class TaskService:
    def __init__(
        self,
        db: Session,
        settings: Settings | None = None,
        policy_engine: PolicyEngine | None = None,
    ):
        self.db = db
        self.settings = settings or get_settings()
        self.policy_engine = policy_engine or PolicyEngine()
        self.state_machine = TaskStateMachine(db)

    def create(
        self,
        user: User,
        *,
        project_id: UUID | None,
        session_id: UUID,
        agent_type: str | None,
        task_type: str,
        description: str,
        priority: int,
        timeout_seconds: int | None,
        validation: dict[str, Any] | None = None,
    ) -> Task:
        """Create a Generic Agent Prompt task through the authoritative policy."""
        return self._create(
            user,
            project_id=project_id,
            session_id=session_id,
            agent_type=agent_type,
            task_type=task_type,
            description=description,
            priority=priority,
            timeout_seconds=timeout_seconds,
            validation=validation,
            operation_type=GENERIC_AGENT_OPERATION,
            requested_sandbox="read-only",
        )

    def create_project_write_task(
        self,
        user: User,
        *,
        project_id: UUID,
        session_id: UUID,
        agent_type: str | None,
        task_type: str,
        description: str,
        priority: int,
        timeout_seconds: int | None,
        validation: dict[str, Any] | None = None,
    ) -> Task:
        """Legacy generic write entry is permanently disabled."""
        raise DomainError(
            409,
            "legacy_project_write_disabled",
        )

    def create_project_file_operation_task(
        self,
        user: User,
        *,
        project_id: UUID,
        session_id: UUID,
        agent_type: str | None,
        task_type: str,
        description: str,
        priority: int,
        timeout_seconds: int | None,
        operations: list[dict[str, Any]],
    ) -> Task:
        """Trusted internal entry for exact controlled Project file creation."""
        if (
            self.settings.worker_adapter or ""
        ).strip().lower() != "codex":
            raise DomainError(409, "Project write capability is disabled")
        if (
            self.settings.codex_sandbox or ""
        ).strip().lower() != "workspace-write":
            raise DomainError(409, "Project write capability is disabled")
        if agent_type != "codex":
            raise DomainError(
                409,
                "Controlled file creation requires the Codex adapter",
            )
        project = ProjectService(
            self.db,
            self.settings,
        ).get(user, project_id)
        if project.project_type != "managed":
            raise DomainError(
                409,
                "Project write requires a managed Project",
            )
        task_id = uuid4()
        try:
            operation_set = prepare_operation_set(
                self.db,
                self.settings,
                task_id=task_id,
                project_id=project_id,
                operations=operations,
            )
        except FileOperationSpecError as exc:
            raise DomainError(
                409,
                f"file_operation_spec_invalid:{exc}",
            ) from exc
        except Exception as exc:
            raise DomainError(
                409,
                "file_operation_spec_unavailable",
            ) from exc
        return self._create(
            user,
            task_id=task_id,
            project_id=project_id,
            session_id=session_id,
            agent_type=agent_type,
            task_type=task_type,
            description=description,
            priority=priority,
            timeout_seconds=timeout_seconds,
            validation=None,
            operation_type=PROJECT_FILE_CREATE_OPERATION,
            requested_sandbox="workspace-write",
            file_operation_set=operation_set,
        )

    def create_registered_mock_task(
        self,
        user: User,
        *,
        project_id: UUID | None,
        session_id: UUID,
        task_type: str = "mock",
        description: str,
        priority: int,
        timeout_seconds: int | None,
        validation: dict[str, Any] | None = None,
    ) -> Task:
        """Trusted internal entry for the registered mock.execute operation."""
        return self._create(
            user,
            project_id=project_id,
            session_id=session_id,
            agent_type=None,
            task_type=task_type,
            description=description,
            priority=priority,
            timeout_seconds=timeout_seconds,
            validation=validation,
            operation_type=MOCK_OPERATION,
        )

    def create_hpc_task(
        self,
        user: User,
        *,
        task_id: UUID | None = None,
        project_id: UUID | None = None,
        session_id: UUID,
        task_type: str = "hpc_slurm",
        description: str,
        priority: int,
        timeout_seconds: int | None,
    ) -> Task:
        """Trusted internal entry for the registered HPC Slurm operation."""
        if task_type not in {"hpc_slurm", "hpc_dmrg"}:
            raise DomainError(422, "Unsupported HPC task type")
        return self._create(
            user,
            task_id=task_id,
            project_id=project_id,
            session_id=session_id,
            agent_type=None,
            task_type=task_type,
            description=description,
            priority=priority,
            timeout_seconds=timeout_seconds,
            validation=None,
            operation_type=HPC_SLURM_OPERATION,
            execution_backend="hpc",
        )

    def _create(
        self,
        user: User,
        *,
        project_id: UUID | None,
        session_id: UUID,
        agent_type: str | None,
        task_type: str,
        description: str,
        priority: int,
        timeout_seconds: int | None,
        validation: dict[str, Any] | None,
        operation_type: str,
        execution_backend: str = "local",
        task_id: UUID | None = None,
        requested_sandbox: str = "read-only",
        file_operation_set: FileOperationSet | None = None,
    ) -> Task:
        if user.status != "active":
            raise DomainError(403, "User is inactive")
        if execution_backend not in {"local", "hpc"}:
            raise DomainError(422, "Unsupported execution_backend")
        if execution_backend == "hpc" and operation_type != HPC_SLURM_OPERATION:
            raise DomainError(409, "HPC task operation is invalid")
        if execution_backend == "local" and operation_type == HPC_SLURM_OPERATION:
            raise DomainError(409, "HPC task must use hpc execution_backend")
        if requested_sandbox == "workspace-write":
            if execution_backend != "local" or project_id is None:
                raise DomainError(
                    409,
                    "Project write requires a local Project task",
                )
        if file_operation_set is not None:
            if (
                requested_sandbox != "workspace-write"
                or operation_type != PROJECT_FILE_CREATE_OPERATION
                or task_id is None
                or file_operation_set.task_id != task_id
                or file_operation_set.project_id != project_id
            ):
                raise DomainError(
                    409,
                    "File operation set binding is inconsistent",
                )
        elif operation_type == PROJECT_FILE_CREATE_OPERATION:
            raise DomainError(
                409,
                "Controlled file creation requires a FileOperationSet",
            )
        if task_id is not None and not isinstance(task_id, UUID):
            raise DomainError(422, "Task ID must be a UUID")
        description = description.strip()
        if not description:
            raise DomainError(422, "Task description cannot be empty")
        if agent_type not in {None, "codex", "claude_code"}:
            raise DomainError(422, "Unsupported agent_type")
        normalized_spec: dict[str, Any] | None = None
        if validation is not None:
            try:
                normalized_spec = ResultValidator().validate_spec(validation)
            except ValidationError as exc:
                raise DomainError(422, f"Invalid validation spec: {exc}") from exc
            if redact_metadata(normalized_spec) != normalized_spec:
                raise DomainError(
                    422,
                    "validation spec contains content that would be altered by secret redaction",
                )

        try:
            if operation_type == HPC_SLURM_OPERATION:
                policy_context = PolicyContext(
                    task_type=task_type,
                    operation_type=HPC_SLURM_OPERATION,
                    adapter_type=HPC_SLURM_ADAPTER,
                    execution_profile_id=HPC_SLURM_PROFILE,
                    execution_capabilities=HPC_SLURM_CAPABILITIES,
                    app_env=self.settings.app_env,
                )
            else:
                policy_context = build_policy_context(
                    self.settings,
                    task_type=task_type,
                    operation_type=operation_type,
                    access_scope=(
                        "workspace" if project_id is None else "project"
                    ),
                    requested_sandbox=requested_sandbox,
                    file_operation_set_sha256=(
                        file_operation_set.operation_set_sha256
                        if file_operation_set is not None
                        else None
                    ),
                )
            decision = self.policy_engine.evaluate(policy_context)
        except PolicyEvaluationError:
            decision = self.policy_engine.fail_closed_decision(None)

        if (
            decision.risk is RiskLevel.CRITICAL
            or decision.approval_scope is ApprovalScope.OWNER_AND_ADMIN
        ):
            raise DomainError(
                409,
                "Policy decision requires an approval flow that is not implemented",
            )
        if decision.approval_required:
            if decision.approval_scope is not ApprovalScope.OWNER:
                raise DomainError(409, "Unsupported policy approval scope")
        elif (
            decision.risk is not RiskLevel.LOW
            or decision.approval_scope is not ApprovalScope.NONE
        ):
            raise DomainError(409, "Contradictory policy decision")

        decision_snapshot = policy_decision_snapshot(decision)
        approval_required = decision.approval_required
        with transaction(self.db):
            project: Project | None = None
            if project_id is not None:
                self.db.execute(
                    update(Project)
                    .where(
                        Project.id == project_id,
                        Project.owner_id == user.id,
                    )
                    .values(updated_at=Project.updated_at)
                )
                project = self.db.scalar(
                    select(Project).where(
                        Project.id == project_id,
                        Project.owner_id == user.id,
                    )
                )
                if project is None:
                    raise DomainError(404, "Project not found")
                session = self.db.scalar(
                    select(SessionRecord).where(
                        SessionRecord.id == session_id,
                        SessionRecord.user_id == user.id,
                    )
                )
                if session is None:
                    raise DomainError(404, "Session not found")
                if session.project_id != project.id:
                    raise DomainError(
                        409,
                        "Session does not belong to the requested project",
                    )
                if session.status != "active":
                    raise DomainError(409, "Session is closed")
                if project.status != "active":
                    raise DomainError(409, "Project is inactive")
                if (
                    requested_sandbox == "workspace-write"
                    and project.project_type != "managed"
                ):
                    raise DomainError(
                        409,
                        "Project write requires a managed Project",
                    )
                active_project = self.db.execute(
                    update(Project)
                    .where(
                        Project.id == project.id,
                        Project.status == "active",
                    )
                    .values(updated_at=Project.updated_at)
                )
                active_session = self.db.execute(
                    update(SessionRecord)
                    .where(
                        SessionRecord.id == session.id,
                        SessionRecord.status == "active",
                    )
                    .values(updated_at=SessionRecord.updated_at)
                )
                if (
                    active_project.rowcount != 1
                    or active_session.rowcount != 1
                ):
                    raise DomainError(
                        409,
                        "Project or session became inactive; retry",
                    )
            else:
                self.db.execute(
                    update(SessionRecord)
                    .where(
                        SessionRecord.id == session_id,
                        SessionRecord.user_id == user.id,
                    )
                    .values(updated_at=SessionRecord.updated_at)
                )
                session = self.db.scalar(
                    select(SessionRecord)
                    .where(
                        SessionRecord.id == session_id,
                        SessionRecord.user_id == user.id,
                    )
                    .execution_options(populate_existing=True)
                )
                if session is None:
                    raise DomainError(404, "Session not found")
                if session.project_id is not None:
                    raise DomainError(
                        409,
                        "Session requires a project for this task",
                    )
                if session.status != "active":
                    raise DomainError(409, "Session is closed")
                if (
                    session.conversation_id is None
                    or not session.workspace_root
                ):
                    raise DomainError(
                        409,
                        "Projectless session is missing its workspace",
                    )
                conversation = self.db.scalar(
                    select(Conversation).where(
                        Conversation.id == session.conversation_id,
                        Conversation.user_id == user.id,
                    )
                )
                if conversation is None:
                    raise DomainError(404, "Conversation not found")
                if conversation.status != "active":
                    raise DomainError(409, "Conversation is inactive")
                active_conversation = self.db.execute(
                    update(Conversation)
                    .where(
                        Conversation.id == conversation.id,
                        Conversation.user_id == user.id,
                        Conversation.status == "active",
                    )
                    .values(updated_at=Conversation.updated_at)
                )
                active_session = self.db.execute(
                    update(SessionRecord)
                    .where(
                        SessionRecord.id == session.id,
                        SessionRecord.user_id == user.id,
                        SessionRecord.project_id.is_(None),
                        SessionRecord.status == "active",
                        SessionRecord.workspace_root.is_not(None),
                    )
                    .values(updated_at=SessionRecord.updated_at)
                )
                if (
                    active_conversation.rowcount != 1
                    or active_session.rowcount != 1
                ):
                    raise DomainError(
                        409,
                        "Conversation or session became inactive; retry",
                    )
            task = Task(
                **({"id": task_id} if task_id is not None else {}),
                session_id=session.id,
                project_id=project.id if project is not None else None,
                user_id=user.id,
                agent_type=agent_type,
                execution_backend=execution_backend,
                task_type=task_type,
                description=description,
                status="pending_approval" if approval_required else "queued",
                priority=priority,
                timeout_seconds=timeout_seconds,
                queued_at=None if approval_required else utc_now(),
                policy_decision_json=decision_snapshot,
                policy_decision_required=True,
            )
            self.db.add(task)
            self.db.flush()
            if file_operation_set is not None:
                persist_operation_set(self.db, file_operation_set)
            session.last_activity_at = utc_now()
            append_event(self.db, task, "task.created", "Task created")
            append_event(
                self.db,
                task,
                "task.policy_decision",
                "Task policy decision recorded",
                decision_snapshot,
            )
            if approval_required:
                request_details = {
                    "task_type": task_type,
                    "description": redact_text(description),
                    "policy": {
                        "risk": decision.risk.value,
                        "approval_scope": decision.approval_scope.value,
                        "rule_id": decision.rule_id,
                        "rule_version": decision.rule_version,
                        "operation_type": decision.operation_type,
                        "adapter_type": decision.adapter_type,
                        "execution_profile_id": (
                            decision.execution_profile_id
                        ),
                    },
                }
                if project is not None:
                    request_details["project_id"] = str(project.id)
                else:
                    request_details["project_id"] = None
                    request_details["workspace_scope"] = "conversation"
                    request_details["conversation_id"] = str(
                        session.conversation_id
                    )
                if file_operation_set is not None:
                    summary = operation_set_summary(file_operation_set)
                    request_details.update(
                        {
                            "task_id": str(task.id),
                            "project_root_identity": summary[
                                "project_root_identity"
                            ],
                            "file_operation_set_id": summary[
                                "operation_set_id"
                            ],
                            "file_operation_set_sha256": summary[
                                "operation_set_sha256"
                            ],
                            "policy_rule": decision.rule_id,
                            "execution_profile_id": (
                                decision.execution_profile_id
                            ),
                            "file_operations": summary["operations"],
                        }
                    )
                approval = Approval(
                    task_id=task.id,
                    approval_type="task_execution",
                    status="pending",
                    requested_by=user.id,
                    request_details=request_details,
                )
                self.db.add(approval)
                self.db.flush()
                append_event(self.db, task, "task.approval_requested", "Task requires approval")
            else:
                append_event(self.db, task, "task.queued", "Task queued")
            if normalized_spec is not None:
                append_event(self.db, task, "task.validation_spec", metadata=normalized_spec)
        return task

    def get(self, user: User, task_id: UUID) -> Task:
        task = self.db.scalar(select(Task).where(Task.id == task_id, Task.user_id == user.id))
        if task is None:
            raise DomainError(404, "Task not found")
        return task

    def list(self, user: User, *, offset: int, limit: int, project_id: UUID | None, session_id: UUID | None, status: str | None) -> list[Task]:
        query = select(Task).where(Task.user_id == user.id)
        if project_id:
            query = query.where(Task.project_id == project_id)
        if session_id:
            query = query.where(Task.session_id == session_id)
        if status:
            query = query.where(Task.status == status)
        return list(self.db.scalars(query.order_by(Task.created_at.desc()).offset(offset).limit(limit)))

    def cancel(self, user: User, task_id: UUID) -> Task:
        with transaction(self.db):
            self.db.execute(
                update(Task)
                .where(Task.id == task_id, Task.user_id == user.id)
                .values(updated_at=Task.updated_at)
            )
            task = self.get(user, task_id)
            if task.status == "running":
                if task.execution_backend == "hpc":
                    hpc_job = self.db.scalar(
                        select(HpcJob).where(
                            HpcJob.task_id == task.id
                        )
                    )
                    if hpc_job is None:
                        raise DomainError(
                            409,
                            "HPC job record is missing",
                        )
                still_running = self.db.execute(
                    update(Task)
                    .where(Task.id == task_id, Task.status == "running")
                    .values(updated_at=Task.updated_at)
                )
                if still_running.rowcount != 1:
                    raise DomainError(409, "Task completed before cancellation could be requested")
                self.db.refresh(task)
                requested = self.db.scalar(
                    select(TaskEvent.id).where(
                        TaskEvent.task_id == task_id,
                        TaskEvent.event_type == "task.cancel_requested",
                    ).limit(1)
                )
                if requested is None:
                    append_event(
                        self.db,
                        task,
                        "task.cancel_requested",
                        (
                            "Cancellation requested; waiting for HPC "
                            "reconciliation"
                            if task.execution_backend == "hpc"
                            else "Cancellation requested; waiting for the "
                            "Worker to confirm execution has stopped"
                        ),
                        {
                            "requested_by": str(user.id),
                            "execution_backend": task.execution_backend,
                        },
                    )
                return task
            if task.status not in {"pending_approval", "queued"}:
                raise DomainError(409, "Task is already in a terminal state")
            if task.execution_backend == "hpc":
                hpc_job = self.db.scalar(
                    select(HpcJob).where(HpcJob.task_id == task.id)
                )
                if hpc_job is None:
                    raise DomainError(409, "HPC job record is missing")
                if task.status == "pending_approval" or (
                    task.status == "queued"
                    and hpc_job.state == "pending_submit"
                ):
                    now = utc_now()
                    hpc_job.state = "cancelled"
                    hpc_job.finished_at = now
                    hpc_job.updated_at = now
                    hpc_job.last_error = None
                    hpc_job.claim_owner = None
                    hpc_job.claim_token = None
                    hpc_job.lease_expires_at = None
                    if task.status == "pending_approval":
                        approvals = self.db.scalars(
                            select(Approval).where(
                                Approval.task_id == task_id,
                                Approval.status == "pending",
                            )
                        )
                        for approval in approvals:
                            approval.status = "expired"
                            approval.decision_details = {
                                "reason": "requester_cancelled"
                            }
                            approval.reviewed_at = now
                    return self.state_machine.transition(
                        task_id,
                        "cancelled",
                        "task.cancelled",
                        content="Task cancelled before remote submission",
                    )
                if task.status == "queued":
                    requested = self.db.scalar(
                        select(TaskEvent.id)
                        .where(
                            TaskEvent.task_id == task_id,
                            TaskEvent.event_type == "task.cancel_requested",
                        )
                        .limit(1)
                    )
                    if requested is None:
                        append_event(
                            self.db,
                            task,
                            "task.cancel_requested",
                            "Cancellation requested; waiting for HPC reconciliation",
                            {"requested_by": str(user.id)},
                        )
                    return task
            if task.status == "pending_approval":
                approvals = self.db.scalars(select(Approval).where(Approval.task_id == task_id, Approval.status == "pending"))
                for approval in approvals:
                    approval.status = "expired"
                    approval.decision_details = {"reason": "requester_cancelled"}
                    approval.reviewed_at = utc_now()
            return self.state_machine.transition(task_id, "cancelled", "task.cancelled", content="Task cancelled before execution")

    def events(self, user: User, task_id: UUID, *, after_sequence: int, limit: int) -> list[TaskEvent]:
        self.get(user, task_id)
        return list(self.db.scalars(select(TaskEvent).where(TaskEvent.task_id == task_id, TaskEvent.sequence > after_sequence).order_by(TaskEvent.sequence).limit(limit)))
