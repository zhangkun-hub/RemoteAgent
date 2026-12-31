"""Revalidation for trusted managed-Project write tasks."""

from __future__ import annotations

from dataclasses import dataclass
import os
from pathlib import Path
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.orm import Session

from backend.security.policy_engine import (
    GENERIC_CODEX_WORKSPACE_WRITE_PROFILE,
    PROJECT_FILE_CREATE_CAPABILITY,
    PROJECT_FILE_CREATE_CAPABILITIES,
    PROJECT_FILE_CREATE_PROFILE,
    PROJECT_FILE_CREATE_RULE,
)
from backend.security.policy_runtime import (
    PolicyExecutionError,
    parse_policy_decision,
    validate_registered_decision,
)
from backend.services.project_service import ProjectService
from backend.services.project_change_service import (
    ProjectSnapshot,
    capture_project_snapshot,
)
from backend.services.project_file_operation_service import (
    load_operation_set,
    verify_task_operation_set,
)
from backend.services.workspace_directory_guard import (
    pin_directory,
)
from backend.settings import Settings
from backend.storage.models import Approval, Project, SessionRecord, Task, User


@dataclass(frozen=True, slots=True)
class ProjectWriteRevalidation:
    authorized: bool
    reason_code: str | None = None
    project: Project | None = None
    snapshot: ProjectSnapshot | None = None


def is_project_write_task(task: Task) -> bool:
    try:
        decision = parse_policy_decision(task.policy_decision_json)
    except PolicyExecutionError:
        return False
    return (
        decision.adapter_type == "codex"
        and decision.execution_profile_id
        in {
            GENERIC_CODEX_WORKSPACE_WRITE_PROFILE,
            PROJECT_FILE_CREATE_PROFILE,
        }
        and task.project_id is not None
    )


def is_controlled_project_file_create_task(task: Task) -> bool:
    """Recognize only the dedicated controlled file-creation policy."""
    try:
        decision = parse_policy_decision(task.policy_decision_json)
        validate_registered_decision(decision)
    except PolicyExecutionError:
        return False
    return (
        decision.adapter_type == "codex"
        and decision.rule_id == PROJECT_FILE_CREATE_RULE.rule_id
        and decision.execution_profile_id
        == PROJECT_FILE_CREATE_PROFILE
        and frozenset(decision.execution_capabilities)
        == PROJECT_FILE_CREATE_CAPABILITIES
        and decision.file_operation_set_sha256 is not None
    )


def validate_project_write_for_scheduling(
    db: Session,
    settings: Settings,
    task: Task,
) -> ProjectWriteRevalidation:
    """Validate durable file-operation bindings without scanning the filesystem."""
    try:
        decision = parse_policy_decision(task.policy_decision_json)
        validate_registered_decision(decision)
    except PolicyExecutionError as exc:
        return ProjectWriteRevalidation(False, exc.code)
    controlled_file_create = (
        decision.adapter_type == "codex"
        and decision.rule_id == PROJECT_FILE_CREATE_RULE.rule_id
        and decision.execution_profile_id
        == PROJECT_FILE_CREATE_PROFILE
        and frozenset(decision.execution_capabilities)
        == PROJECT_FILE_CREATE_CAPABILITIES
        and decision.file_operation_set_sha256 is not None
    )
    if not controlled_file_create:
        if (
            load_operation_set(db, task.id) is not None
            or decision.file_operation_set_sha256 is not None
            or PROJECT_FILE_CREATE_CAPABILITY
            in decision.execution_capabilities
        ):
            return ProjectWriteRevalidation(
                False,
                "file_operation_forbidden_for_generic_profile",
            )
        return ProjectWriteRevalidation(True)
    if not settings.codex_workspace_write_capable:
        return ProjectWriteRevalidation(
            False,
            "worker_write_capability_disabled",
        )
    user = db.get(User, task.user_id)
    project = (
        db.get(Project, task.project_id)
        if task.project_id is not None
        else None
    )
    session = db.get(SessionRecord, task.session_id)
    if user is None or user.status != "active":
        return ProjectWriteRevalidation(False, "user_inactive")
    if project is None:
        return ProjectWriteRevalidation(False, "project_not_found")
    if project.owner_id != user.id:
        return ProjectWriteRevalidation(False, "project_owner_mismatch")
    if project.status != "active":
        return ProjectWriteRevalidation(False, "project_inactive")
    if project.project_type != "managed":
        return ProjectWriteRevalidation(False, "project_not_managed")
    if (
        session is None
        or session.user_id != user.id
        or session.project_id != project.id
        or session.status != "active"
        or session.workspace_root is not None
    ):
        return ProjectWriteRevalidation(False, "session_invalid")
    approvals = list(
        db.scalars(
            select(Approval).where(
                Approval.task_id == task.id,
                Approval.approval_type == "task_execution",
                Approval.status == "approved",
                Approval.requested_by == task.user_id,
                Approval.reviewed_by == task.user_id,
            )
        )
    )
    if len(approvals) != 1:
        return ProjectWriteRevalidation(
            False,
            "approval_missing_or_duplicate",
        )
    file_validation = verify_task_operation_set(
        db,
        settings,
        task,
        approval=approvals[0],
        require_approved=True,
        verify_filesystem=False,
    )
    if not file_validation.authorized:
        return ProjectWriteRevalidation(
            False,
            file_validation.reason_code
            or "file_operation_not_authorized",
            project,
        )
    return ProjectWriteRevalidation(
        True,
        project=project,
    )


def validate_project_write_task(
    db: Session,
    settings: Settings,
    task: Task,
    *,
    require_approval_binding: bool = False,
) -> ProjectWriteRevalidation:
    if not is_project_write_task(task):
        return ProjectWriteRevalidation(False, "policy_not_write")
    try:
        decision = parse_policy_decision(task.policy_decision_json)
        validate_registered_decision(decision)
    except PolicyExecutionError as exc:
        return ProjectWriteRevalidation(False, exc.code)
    controlled_file_create = (
        decision.rule_id == PROJECT_FILE_CREATE_RULE.rule_id
        and decision.execution_profile_id
        == PROJECT_FILE_CREATE_PROFILE
    )
    if not controlled_file_create and (
        load_operation_set(db, task.id) is not None
        or decision.file_operation_set_sha256 is not None
        or PROJECT_FILE_CREATE_CAPABILITY
        in decision.execution_capabilities
    ):
        return ProjectWriteRevalidation(
            False,
            "file_operation_forbidden_for_generic_profile",
        )
    if not settings.codex_workspace_write_capable:
        return ProjectWriteRevalidation(
            False,
            "worker_write_capability_disabled",
        )
    user = db.get(User, task.user_id)
    if user is None or user.status != "active":
        return ProjectWriteRevalidation(False, "user_inactive")
    if task.project_id is None:
        return ProjectWriteRevalidation(False, "project_required")
    project = db.get(Project, task.project_id)
    if project is None:
        return ProjectWriteRevalidation(False, "project_not_found")
    if project.owner_id != user.id:
        return ProjectWriteRevalidation(False, "project_owner_mismatch")
    if project.status != "active":
        return ProjectWriteRevalidation(False, "project_inactive")
    if project.project_type != "managed":
        return ProjectWriteRevalidation(False, "project_not_managed")
    session = db.get(SessionRecord, task.session_id)
    if (
        session is None
        or session.user_id != user.id
        or session.project_id != project.id
        or session.status != "active"
        or session.workspace_root is not None
    ):
        return ProjectWriteRevalidation(False, "session_invalid")
    raw_root = Path(project.root_path)
    if not raw_root.is_absolute():
        return ProjectWriteRevalidation(
            False,
            "project_path_unavailable",
            project,
        )
    try:
        with pin_directory(
            raw_root,
            expected=raw_root,
        ) as pinned:
            pinned_root = pinned.path
        root = ProjectService(db, settings).validate_usable_path(project)
        if os.path.normcase(os.path.normpath(str(root))) != os.path.normcase(
            os.path.normpath(str(pinned_root))
        ):
            raise ValueError("Project root identity changed")
    except Exception:
        return ProjectWriteRevalidation(
            False,
            "project_path_unavailable",
            project,
        )
    snapshot = capture_project_snapshot(root)
    if not snapshot.complete:
        return ProjectWriteRevalidation(
            False,
            f"project_path_unsafe:{snapshot.reason_code or 'scan_failed'}",
            project,
            snapshot,
        )
    if ".codex/config.toml" in snapshot.files:
        return ProjectWriteRevalidation(
            False,
            "project_codex_config_override",
            project,
            snapshot,
        )
    approval: Approval | None = None
    if require_approval_binding:
        approval = db.scalar(
            select(Approval).where(
                Approval.task_id == task.id,
                Approval.approval_type == "task_execution",
                Approval.status == "approved",
                Approval.requested_by == task.user_id,
                Approval.reviewed_by == task.user_id,
            )
        )
        details = (
            approval.decision_details
            if approval is not None
            and isinstance(approval.decision_details, dict)
            else {}
        )
        expected = details.get("project_root_identity")
        actual = list(snapshot.root_identity)
        if (
            not isinstance(expected, list)
            or any(type(item) is not int for item in expected)
            or expected != actual
        ):
            return ProjectWriteRevalidation(
                False,
                "project_target_changed",
                project,
                snapshot,
            )
    if controlled_file_create:
        if approval is None:
            approval = db.scalar(
                select(Approval).where(
                    Approval.task_id == task.id,
                    Approval.approval_type == "task_execution",
                    Approval.requested_by == task.user_id,
                )
            )
        file_validation = verify_task_operation_set(
            db,
            settings,
            task,
            approval=approval,
            require_approved=require_approval_binding,
        )
        if not file_validation.authorized:
            return ProjectWriteRevalidation(
                False,
                file_validation.reason_code
                or "file_operation_not_authorized",
                project,
                snapshot,
            )
    return ProjectWriteRevalidation(
        True,
        project=project,
        snapshot=snapshot,
    )


def require_project_write_task(
    db: Session,
    settings: Settings,
    task: Task,
    *,
    require_approval_binding: bool = False,
) -> Project:
    result = validate_project_write_task(
        db,
        settings,
        task,
        require_approval_binding=require_approval_binding,
    )
    if not result.authorized or result.project is None:
        raise PermissionError(
            result.reason_code or "project_write_not_authorized"
        )
    return result.project


__all__ = [
    "ProjectWriteRevalidation",
    "is_controlled_project_file_create_task",
    "is_project_write_task",
    "require_project_write_task",
    "validate_project_write_for_scheduling",
    "validate_project_write_task",
]
