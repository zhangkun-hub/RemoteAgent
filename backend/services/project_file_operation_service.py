"""Immutable controlled Project file-operation specifications."""

from __future__ import annotations

import base64
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence
from uuid import UUID, uuid4

from sqlalchemy import select
from sqlalchemy.orm import Session

from backend.security.policy_runtime import (
    PolicyExecutionError,
    parse_policy_decision,
    validate_registered_decision,
)
from backend.security.policy_engine import (
    PROJECT_FILE_CREATE_CAPABILITIES,
    PROJECT_FILE_CREATE_PROFILE,
    PROJECT_FILE_CREATE_RULE,
)
from backend.services.project_change_service import (
    ProjectChangeReport,
    ProjectSnapshot,
    capture_project_snapshot,
)
from backend.services.project_file_access import (
    FileSystemAccessError,
    FileSystemContext,
    validate_relative_path,
)
from backend.services.project_service import ProjectService
from backend.services.workspace_directory_guard import pin_directory
from backend.services.runtime_write_gate import read_runtime_write_gate
from backend.settings import Settings
from backend.storage.models import (
    Approval,
    Project,
    ProjectFileOperation,
    ProjectFileOperationJournal,
    ProjectFileOperationRun,
    ProjectFileOperationSet,
    Task,
)
from backend.services.db import transaction


CREATE_DIRECTORY = "create_directory"
CREATE_FILE = "create_file"
ALLOWED_OPERATIONS = frozenset({CREATE_DIRECTORY, CREATE_FILE})
MAX_OPERATION_COUNT = 16
MAX_OPERATION_BYTES = 1024 * 1024
MAX_TOTAL_BYTES = 4 * 1024 * 1024
MAX_PREVIEW_CHARACTERS = 500


class FileOperationSpecError(ValueError):
    """A proposed controlled file operation set is invalid."""


@dataclass(frozen=True, slots=True)
class FileOperationSpec:
    operation_id: UUID
    ordinal: int
    operation: str
    relative_path: str
    encoding: str | None
    content: bytes | None
    content_size: int
    content_sha256: str | None
    overwrite: bool
    maximum_size: int
    operation_sha256: str

    def canonical_dict(self) -> dict[str, Any]:
        return {
            "operation_id": str(self.operation_id),
            "ordinal": self.ordinal,
            "operation": self.operation,
            "relative_path": self.relative_path,
            "encoding": self.encoding,
            "content_b64": (
                base64.b64encode(self.content).decode("ascii")
                if self.content is not None
                else None
            ),
            "content_size": self.content_size,
            "content_sha256": self.content_sha256,
            "overwrite": self.overwrite,
            "maximum_size": self.maximum_size,
        }


@dataclass(frozen=True, slots=True)
class FileOperationSet:
    operation_set_id: UUID
    task_id: UUID
    project_id: UUID
    project_root_identity: tuple[int, int]
    operation_set_sha256: str
    operations: tuple[FileOperationSpec, ...]

    def canonical_dict(self) -> dict[str, Any]:
        return {
            "version": 1,
            "operation_set_id": str(self.operation_set_id),
            "task_id": str(self.task_id),
            "project_id": str(self.project_id),
            "project_root_identity": list(self.project_root_identity),
            "operations": [
                operation.canonical_dict()
                for operation in self.operations
            ],
        }


@dataclass(frozen=True, slots=True)
class FileOperationRevalidation:
    authorized: bool
    reason_code: str | None = None
    operation_set: FileOperationSet | None = None
    project: Project | None = None


@dataclass(frozen=True, slots=True)
class DirectoryObservation:
    operation_id: UUID
    relative_path: str
    identity: tuple[int, int] | None
    reason_code: str | None = None


@dataclass(frozen=True, slots=True)
class FileOperationCompletionVerdict:
    complete: bool
    reason_code: str | None = None
    operation_set_id: UUID | None = None
    run_id: UUID | None = None


def _canonical_json(value: object) -> bytes:
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")


def _sha256(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _operation_digest(payload: Mapping[str, Any]) -> str:
    return _sha256(_canonical_json(payload))


def _set_digest(
    *,
    operation_set_id: UUID,
    task_id: UUID,
    project_id: UUID,
    root_identity: tuple[int, int],
    operations: Sequence[FileOperationSpec],
) -> str:
    return _sha256(
        _canonical_json(
            {
                "version": 1,
                "operation_set_id": str(operation_set_id),
                "task_id": str(task_id),
                "project_id": str(project_id),
                "project_root_identity": list(root_identity),
                "operations": [
                    operation.canonical_dict()
                    for operation in operations
                ],
            }
        )
    )


def _normalized_relative_path(value: object) -> str:
    if not isinstance(value, str):
        raise FileOperationSpecError("invalid_relative_path")
    try:
        parts = validate_relative_path(value)
    except ValueError as exc:
        raise FileOperationSpecError("invalid_relative_path") from exc
    return "/".join(parts)


def prepare_operation_set(
    db: Session,
    settings: Settings,
    *,
    task_id: UUID,
    project_id: UUID,
    operations: Sequence[Mapping[str, Any]],
) -> FileOperationSet:
    """Canonicalize and validate a complete immutable operation set."""
    if not isinstance(task_id, UUID) or not isinstance(project_id, UUID):
        raise FileOperationSpecError("invalid_identity")
    if (
        not isinstance(operations, Sequence)
        or isinstance(operations, (str, bytes))
        or not 1 <= len(operations) <= MAX_OPERATION_COUNT
    ):
        raise FileOperationSpecError("invalid_operation_count")
    project = db.get(Project, project_id)
    if (
        project is None
        or project.status != "active"
        or project.project_type != "managed"
    ):
        raise FileOperationSpecError("project_unavailable")
    try:
        root = ProjectService(db, settings).validate_usable_path(project)
        with pin_directory(root, expected=root) as pinned:
            root_identity = tuple(pinned.identity)
    except Exception as exc:
        raise FileOperationSpecError("project_path_unavailable") from exc
    if len(root_identity) != 2 or any(
        type(item) is not int for item in root_identity
    ):
        raise FileOperationSpecError("project_root_identity_invalid")

    snapshot = capture_project_snapshot(root)
    if (
        not snapshot.complete
        or tuple(snapshot.root_identity) != root_identity
    ):
        raise FileOperationSpecError("project_snapshot_incomplete")
    if ".codex/config.toml" in snapshot.files:
        raise FileOperationSpecError("project_codex_config_override")

    specs: list[FileOperationSpec] = []
    seen_paths: set[str] = set()
    total_content = 0
    for ordinal, operation in enumerate(operations):
        if not isinstance(operation, Mapping):
            raise FileOperationSpecError("invalid_operation")
        allowed_keys = {
            "operation",
            "relative_path",
            "encoding",
            "content",
            "overwrite",
            "maximum_size",
        }
        if set(operation) - allowed_keys:
            raise FileOperationSpecError("unknown_operation_field")
        kind = operation.get("operation")
        if kind not in ALLOWED_OPERATIONS:
            raise FileOperationSpecError("unsupported_operation")
        relative_path = _normalized_relative_path(
            operation.get("relative_path")
        )
        canonical_key = relative_path.casefold()
        if canonical_key in seen_paths:
            raise FileOperationSpecError("duplicate_path")
        seen_paths.add(canonical_key)
        overwrite = operation.get("overwrite", False)
        if overwrite is not False:
            raise FileOperationSpecError("overwrite_not_allowed")
        maximum_size = operation.get(
            "maximum_size",
            MAX_OPERATION_BYTES,
        )
        if (
            type(maximum_size) is not int
            or not 1 <= maximum_size <= MAX_OPERATION_BYTES
        ):
            raise FileOperationSpecError("invalid_maximum_size")

        encoding: str | None
        content: bytes | None
        content_size: int
        content_sha256: str | None
        if kind == CREATE_DIRECTORY:
            if (
                operation.get("encoding") is not None
                or operation.get("content") is not None
            ):
                raise FileOperationSpecError(
                    "directory_cannot_contain_content"
                )
            encoding = None
            content = None
            content_size = 0
            content_sha256 = None
        else:
            encoding = operation.get("encoding")
            if encoding != "utf-8":
                raise FileOperationSpecError("unsupported_encoding")
            text = operation.get("content")
            if not isinstance(text, str):
                raise FileOperationSpecError("file_content_required")
            try:
                content = text.encode("utf-8", errors="strict")
            except UnicodeEncodeError as exc:
                raise FileOperationSpecError("invalid_utf8_content") from exc
            content_size = len(content)
            if content_size > maximum_size:
                raise FileOperationSpecError("file_too_large")
            total_content += content_size
            if total_content > MAX_TOTAL_BYTES:
                raise FileOperationSpecError("operation_set_too_large")
            content_sha256 = _sha256(content)

        operation_id = uuid4()
        payload = {
            "operation_id": str(operation_id),
            "ordinal": ordinal,
            "operation": kind,
            "relative_path": relative_path,
            "encoding": encoding,
            "content_b64": (
                base64.b64encode(content).decode("ascii")
                if content is not None
                else None
            ),
            "content_size": content_size,
            "content_sha256": content_sha256,
            "overwrite": False,
            "maximum_size": maximum_size,
        }
        specs.append(
            FileOperationSpec(
                operation_id=operation_id,
                ordinal=ordinal,
                operation=kind,
                relative_path=relative_path,
                encoding=encoding,
                content=content,
                content_size=content_size,
                content_sha256=content_sha256,
                overwrite=False,
                maximum_size=maximum_size,
                operation_sha256=_operation_digest(payload),
            )
        )

    by_path = {
        item.relative_path.casefold(): item
        for item in specs
    }
    try:
        fs = FileSystemContext(root)
        for item in specs:
            if fs.path_kind(item.relative_path) != "absent":
                raise FileOperationSpecError("target_already_exists")
            parts = item.relative_path.split("/")
            for end in range(1, len(parts)):
                parent = "/".join(parts[:end])
                declared = by_path.get(parent.casefold())
                if declared is not None:
                    if (
                        declared.operation != CREATE_DIRECTORY
                        or declared.ordinal >= item.ordinal
                    ):
                        raise FileOperationSpecError(
                            "parent_path_conflict"
                        )
                    continue
                if fs.path_kind(parent) != "directory":
                    raise FileOperationSpecError(
                        "undeclared_parent_directory"
                    )
    except (FileSystemAccessError, ValueError) as exc:
        if isinstance(exc, FileOperationSpecError):
            raise
        raise FileOperationSpecError("unsafe_project_path") from exc

    operation_set_id = uuid4()
    ordered = tuple(specs)
    digest = _set_digest(
        operation_set_id=operation_set_id,
        task_id=task_id,
        project_id=project_id,
        root_identity=(root_identity[0], root_identity[1]),
        operations=ordered,
    )
    return FileOperationSet(
        operation_set_id=operation_set_id,
        task_id=task_id,
        project_id=project_id,
        project_root_identity=(root_identity[0], root_identity[1]),
        operation_set_sha256=digest,
        operations=ordered,
    )


def persist_operation_set(
    db: Session,
    operation_set: FileOperationSet,
) -> ProjectFileOperationSet:
    row = ProjectFileOperationSet(
        id=operation_set.operation_set_id,
        task_id=operation_set.task_id,
        project_id=operation_set.project_id,
        project_root_identity=list(
            operation_set.project_root_identity
        ),
        operation_set_sha256=operation_set.operation_set_sha256,
    )
    db.add(row)
    db.flush()
    for operation in operation_set.operations:
        db.add(
            ProjectFileOperation(
                id=operation.operation_id,
                operation_set_id=operation_set.operation_set_id,
                ordinal=operation.ordinal,
                operation=operation.operation,
                relative_path=operation.relative_path,
                encoding=operation.encoding,
                content=operation.content,
                content_size=operation.content_size,
                content_sha256=operation.content_sha256,
                overwrite=False,
                maximum_size=operation.maximum_size,
                operation_sha256=operation.operation_sha256,
            )
        )
    db.flush()
    return row


def load_operation_set(
    db: Session,
    task_id: UUID,
) -> FileOperationSet | None:
    rows = list(
        db.scalars(
            select(ProjectFileOperationSet)
            .where(ProjectFileOperationSet.task_id == task_id)
            .limit(2)
        )
    )
    if len(rows) != 1:
        return None
    row = rows[0]
    root_identity = row.project_root_identity
    if (
        not isinstance(root_identity, list)
        or len(root_identity) != 2
        or any(type(item) is not int for item in root_identity)
    ):
        return None
    operations = tuple(
        FileOperationSpec(
            operation_id=item.id,
            ordinal=item.ordinal,
            operation=item.operation,
            relative_path=item.relative_path,
            encoding=item.encoding,
            content=bytes(item.content) if item.content is not None else None,
            content_size=item.content_size,
            content_sha256=item.content_sha256,
            overwrite=item.overwrite,
            maximum_size=item.maximum_size,
            operation_sha256=item.operation_sha256,
        )
        for item in sorted(
            row.operations,
            key=lambda operation: operation.ordinal,
        )
    )
    return FileOperationSet(
        operation_set_id=row.id,
        task_id=row.task_id,
        project_id=row.project_id,
        project_root_identity=(root_identity[0], root_identity[1]),
        operation_set_sha256=row.operation_set_sha256,
        operations=operations,
    )


def operation_set_summary(
    operation_set: FileOperationSet,
) -> dict[str, Any]:
    operations: list[dict[str, Any]] = []
    for item in operation_set.operations:
        preview = None
        if item.content is not None:
            preview = item.content.decode("utf-8")[
                :MAX_PREVIEW_CHARACTERS
            ]
        operations.append(
            {
                "operation_id": str(item.operation_id),
                "ordinal": item.ordinal,
                "operation": item.operation,
                "relative_path": item.relative_path,
                "encoding": item.encoding,
                "content_size": item.content_size,
                "content_sha256": item.content_sha256,
                "content_preview": preview,
                "overwrite": False,
                "maximum_size": item.maximum_size,
            }
        )
    return {
        "operation_set_id": str(operation_set.operation_set_id),
        "operation_set_sha256": operation_set.operation_set_sha256,
        "project_root_identity": list(
            operation_set.project_root_identity
        ),
        "operations": operations,
    }


def verify_task_operation_set(
    db: Session,
    settings: Settings,
    task: Task,
    *,
    approval: Approval | None = None,
    require_approved: bool = False,
    verify_filesystem: bool = True,
) -> FileOperationRevalidation:
    try:
        decision = parse_policy_decision(task.policy_decision_json)
        validate_registered_decision(decision)
    except PolicyExecutionError:
        return FileOperationRevalidation(
            False,
            "policy_decision_invalid",
        )
    if (
        decision.rule_id != PROJECT_FILE_CREATE_RULE.rule_id
        or decision.execution_profile_id
        != PROJECT_FILE_CREATE_PROFILE
        or frozenset(decision.execution_capabilities)
        != PROJECT_FILE_CREATE_CAPABILITIES
        or decision.file_operation_set_sha256 is None
    ):
        return FileOperationRevalidation(
            False,
            "policy_file_create_profile_mismatch",
        )
    operation_set = load_operation_set(db, task.id)
    if operation_set is None:
        return FileOperationRevalidation(
            False,
            "file_operation_set_missing",
        )
    if (
        operation_set.task_id != task.id
        or operation_set.project_id != task.project_id
        or len(operation_set.operations) < 1
    ):
        return FileOperationRevalidation(
            False,
            "file_operation_set_binding_mismatch",
        )
    for operation in operation_set.operations:
        payload = operation.canonical_dict()
        payload.pop("operation_sha256", None)
        if (
            operation.operation_sha256
            != _operation_digest(payload)
        ):
            return FileOperationRevalidation(
                False,
                "file_operation_digest_mismatch",
            )
    computed = _set_digest(
        operation_set_id=operation_set.operation_set_id,
        task_id=operation_set.task_id,
        project_id=operation_set.project_id,
        root_identity=operation_set.project_root_identity,
        operations=operation_set.operations,
    )
    if (
        computed != operation_set.operation_set_sha256
        or decision.file_operation_set_sha256 != computed
    ):
        return FileOperationRevalidation(
            False,
            "operation_set_digest_mismatch",
        )
    project = db.get(Project, task.project_id)
    if project is None:
        return FileOperationRevalidation(
            False,
            "project_not_found",
        )
    if verify_filesystem:
        try:
            root = ProjectService(db, settings).validate_usable_path(project)
            with pin_directory(root, expected=root) as pinned:
                current_identity = tuple(pinned.identity)
        except Exception:
            return FileOperationRevalidation(
                False,
                "project_path_unavailable",
                operation_set,
                project,
            )
        if current_identity != operation_set.project_root_identity:
            return FileOperationRevalidation(
                False,
                "project_root_identity_changed",
                operation_set,
                project,
            )
    if approval is not None:
        request = approval.request_details
        if (
            approval.task_id != task.id
            or not isinstance(request, dict)
            or request.get("task_id") != str(task.id)
            or request.get("project_id") != str(task.project_id)
            or request.get("project_root_identity")
            != list(operation_set.project_root_identity)
            or request.get("file_operation_set_id")
            != str(operation_set.operation_set_id)
            or request.get("file_operation_set_sha256")
            != operation_set.operation_set_sha256
            or request.get("policy_rule") != decision.rule_id
            or request.get("execution_profile_id")
            != decision.execution_profile_id
        ):
            return FileOperationRevalidation(
                False,
                "approval_operation_set_mismatch",
                operation_set,
                project,
            )
    if require_approved:
        details = (
            approval.decision_details
            if approval is not None
            and isinstance(approval.decision_details, dict)
            else {}
        )
        if (
            approval is None
            or approval.status != "approved"
            or approval.reviewed_by != task.user_id
            or details.get("task_id") != str(task.id)
            or details.get("project_id") != str(task.project_id)
            or details.get("project_root_identity")
            != list(operation_set.project_root_identity)
            or details.get("file_operation_set_id")
            != str(operation_set.operation_set_id)
            or details.get("file_operation_set_sha256")
            != operation_set.operation_set_sha256
            or details.get("policy_rule") != decision.rule_id
            or details.get("execution_profile_id")
            != decision.execution_profile_id
        ):
            return FileOperationRevalidation(
                False,
                "approval_binding_mismatch",
                operation_set,
                project,
            )
    return FileOperationRevalidation(
        True,
        operation_set=operation_set,
        project=project,
    )


def capture_directory_evidence(
    project_root: str | Path,
    expected_root_identity: tuple[int, int],
    operation_set: FileOperationSet | None,
) -> tuple[DirectoryObservation, ...]:
    """Capture read-only directory identities after the write process stopped."""
    if operation_set is None:
        return ()
    operations = tuple(
        operation
        for operation in operation_set.operations
        if operation.operation == CREATE_DIRECTORY
    )
    if not operations:
        return ()
    from backend.services.controlled_file_writer import ControlledFileWriter

    try:
        writer = ControlledFileWriter(
            project_root,
            expected_root_identity=expected_root_identity,
        )
    except Exception:
        return tuple(
            DirectoryObservation(
                operation_id=operation.operation_id,
                relative_path=operation.relative_path,
                identity=None,
                reason_code="directory_root_unavailable",
            )
            for operation in operations
        )
    observations: list[DirectoryObservation] = []
    with writer:
        for operation in operations:
            try:
                inspected = writer.inspect_directory(operation)
            except Exception:
                observations.append(
                    DirectoryObservation(
                        operation_id=operation.operation_id,
                        relative_path=operation.relative_path,
                        identity=None,
                        reason_code="directory_missing_or_unsafe",
                    )
                )
            else:
                observations.append(
                    DirectoryObservation(
                        operation_id=operation.operation_id,
                        relative_path=operation.relative_path,
                        identity=inspected.identity,
                    )
                )
    return tuple(observations)


def _valid_identity(value: object) -> tuple[int, int] | None:
    if (
        not isinstance(value, (list, tuple))
        or len(value) != 2
        or any(type(item) is not int for item in value)
    ):
        return None
    identity = (int(value[0]), int(value[1]))
    if identity[0] <= 0 or identity[1] <= 0:
        return None
    return identity


def verify_completed_file_operation_execution(
    db: Session,
    task: Task,
    *,
    execution_id: UUID,
    job_id: UUID,
    change_report: ProjectChangeReport | None,
    final_snapshot: ProjectSnapshot | None,
    directory_observations: Sequence[DirectoryObservation],
) -> FileOperationCompletionVerdict:
    """Verify durable business completion inside the Worker terminal transaction."""
    if not isinstance(execution_id, UUID) or not isinstance(job_id, UUID):
        return FileOperationCompletionVerdict(
            False,
            "invalid_execution_identity",
        )
    try:
        decision = parse_policy_decision(task.policy_decision_json)
        validate_registered_decision(decision)
    except PolicyExecutionError:
        return FileOperationCompletionVerdict(
            False,
            "policy_decision_invalid",
        )
    if (
        decision.rule_id != PROJECT_FILE_CREATE_RULE.rule_id
        or decision.execution_profile_id
        != PROJECT_FILE_CREATE_PROFILE
        or frozenset(decision.execution_capabilities)
        != PROJECT_FILE_CREATE_CAPABILITIES
        or decision.file_operation_set_sha256 is None
    ):
        return FileOperationCompletionVerdict(
            False,
            "policy_file_create_profile_mismatch",
        )
    operation_set = load_operation_set(db, task.id)
    if operation_set is None:
        return FileOperationCompletionVerdict(
            False,
            "file_operation_set_missing",
        )
    if (
        operation_set.task_id != task.id
        or operation_set.project_id != task.project_id
        or not operation_set.operations
    ):
        return FileOperationCompletionVerdict(
            False,
            "file_operation_set_binding_mismatch",
            operation_set.operation_set_id,
        )
    for operation in operation_set.operations:
        payload = operation.canonical_dict()
        payload.pop("operation_sha256", None)
        if operation.operation_sha256 != _operation_digest(payload):
            return FileOperationCompletionVerdict(
                False,
                "file_operation_digest_mismatch",
                operation_set.operation_set_id,
            )
    computed = _set_digest(
        operation_set_id=operation_set.operation_set_id,
        task_id=operation_set.task_id,
        project_id=operation_set.project_id,
        root_identity=operation_set.project_root_identity,
        operations=operation_set.operations,
    )
    if (
        computed != operation_set.operation_set_sha256
        or decision.file_operation_set_sha256 != computed
    ):
        return FileOperationCompletionVerdict(
            False,
            "operation_set_digest_mismatch",
            operation_set.operation_set_id,
        )
    approvals = list(
        db.scalars(
            select(Approval).where(
                Approval.task_id == task.id,
                Approval.approval_type == "task_execution",
            )
        )
    )
    if len(approvals) != 1:
        return FileOperationCompletionVerdict(
            False,
            "approval_missing_or_duplicate",
            operation_set.operation_set_id,
        )
    approval = approvals[0]
    request = approval.request_details
    details = approval.decision_details
    if (
        approval.status != "approved"
        or approval.requested_by != task.user_id
        or approval.reviewed_by != task.user_id
        or not isinstance(request, dict)
        or request.get("task_id") != str(task.id)
        or request.get("project_id") != str(task.project_id)
        or request.get("project_root_identity")
        != list(operation_set.project_root_identity)
        or request.get("file_operation_set_id")
        != str(operation_set.operation_set_id)
        or request.get("file_operation_set_sha256")
        != operation_set.operation_set_sha256
        or request.get("policy_rule") != decision.rule_id
        or request.get("execution_profile_id")
        != decision.execution_profile_id
        or not isinstance(details, dict)
        or details.get("task_id") != str(task.id)
        or details.get("project_id") != str(task.project_id)
        or details.get("project_root_identity")
        != list(operation_set.project_root_identity)
        or details.get("file_operation_set_id")
        != str(operation_set.operation_set_id)
        or details.get("file_operation_set_sha256")
        != operation_set.operation_set_sha256
        or details.get("policy_rule") != decision.rule_id
        or details.get("execution_profile_id")
        != decision.execution_profile_id
    ):
        return FileOperationCompletionVerdict(
            False,
            "approval_binding_mismatch",
            operation_set.operation_set_id,
        )
    project = (
        db.get(Project, task.project_id)
        if task.project_id is not None
        else None
    )
    if (
        project is None
        or project.id != operation_set.project_id
        or project.owner_id != task.user_id
        or project.project_type != "managed"
        or project.status != "active"
    ):
        return FileOperationCompletionVerdict(
            False,
            "project_binding_mismatch",
            operation_set.operation_set_id,
        )
    runs = list(
        db.scalars(
            select(ProjectFileOperationRun).where(
                ProjectFileOperationRun.execution_id == execution_id,
                ProjectFileOperationRun.operation_set_id
                == operation_set.operation_set_id,
            )
        )
    )
    if not runs:
        return FileOperationCompletionVerdict(
            False,
            "run_missing",
            operation_set.operation_set_id,
        )
    if len(runs) != 1:
        return FileOperationCompletionVerdict(
            False,
            "run_duplicate",
            operation_set.operation_set_id,
        )
    run = runs[0]
    if (
        run.job_id != job_id
        or run.task_id != task.id
        or run.operation_set_id != operation_set.operation_set_id
    ):
        return FileOperationCompletionVerdict(
            False,
            "run_identity_mismatch",
            operation_set.operation_set_id,
            run.id,
        )
    if run.state != "completed" or run.error_code is not None:
        return FileOperationCompletionVerdict(
            False,
            "run_not_completed",
            operation_set.operation_set_id,
            run.id,
        )
    journals = list(
        db.scalars(
            select(ProjectFileOperationJournal).where(
                ProjectFileOperationJournal.run_id == run.id,
                ProjectFileOperationJournal.execution_id == execution_id,
            )
        )
    )
    operations_by_id = {
        operation.operation_id: operation
        for operation in operation_set.operations
    }
    if (
        len(journals) != len(operation_set.operations)
        or len({journal.operation_id for journal in journals})
        != len(journals)
        or {journal.operation_id for journal in journals}
        != set(operations_by_id)
    ):
        return FileOperationCompletionVerdict(
            False,
            "journal_binding_mismatch",
            operation_set.operation_set_id,
            run.id,
        )
    journals_by_operation: dict[UUID, ProjectFileOperationJournal] = {}
    for journal in journals:
        operation = operations_by_id[journal.operation_id]
        if journal.state != "completed" or journal.error_code is not None:
            return FileOperationCompletionVerdict(
                False,
                "journal_incomplete",
                operation_set.operation_set_id,
                run.id,
            )
        if (
            journal.ordinal != operation.ordinal
            or not isinstance(journal.result_json, dict)
        ):
            return FileOperationCompletionVerdict(
                False,
                "journal_result_mismatch",
                operation_set.operation_set_id,
                run.id,
            )
        result = journal.result_json
        if (
            result.get("operation_id") != str(operation.operation_id)
            or result.get("ordinal") != operation.ordinal
            or result.get("operation") != operation.operation
            or result.get("relative_path") != operation.relative_path
            or _valid_identity(result.get("identity")) is None
        ):
            return FileOperationCompletionVerdict(
                False,
                "journal_result_mismatch",
                operation_set.operation_set_id,
                run.id,
            )
        if operation.operation == CREATE_FILE:
            if (
                result.get("size") != operation.content_size
                or result.get("sha256") != operation.content_sha256
            ):
                return FileOperationCompletionVerdict(
                    False,
                    "journal_result_mismatch",
                    operation_set.operation_set_id,
                    run.id,
                )
        elif (
            result.get("size") != 0
            or result.get("sha256") is not None
        ):
            return FileOperationCompletionVerdict(
                False,
                "journal_result_mismatch",
                operation_set.operation_set_id,
                run.id,
            )
        journals_by_operation[operation.operation_id] = journal
    journal_results = [
        journals_by_operation[operation.operation_id].result_json
        for operation in operation_set.operations
    ]
    if (
        not isinstance(run.result_json, dict)
        or run.result_json.get("operations") != journal_results
    ):
        return FileOperationCompletionVerdict(
            False,
            "run_result_mismatch",
            operation_set.operation_set_id,
            run.id,
        )
    if change_report is None:
        return FileOperationCompletionVerdict(
            False,
            "change_report_missing",
            operation_set.operation_set_id,
            run.id,
        )
    if not change_report.complete:
        return FileOperationCompletionVerdict(
            False,
            "change_report_incomplete",
            operation_set.operation_set_id,
            run.id,
        )
    if final_snapshot is None:
        return FileOperationCompletionVerdict(
            False,
            "final_snapshot_missing",
            operation_set.operation_set_id,
            run.id,
        )
    if not final_snapshot.complete:
        return FileOperationCompletionVerdict(
            False,
            "final_snapshot_incomplete",
            operation_set.operation_set_id,
            run.id,
        )
    if (
        tuple(final_snapshot.root_identity)
        != operation_set.project_root_identity
    ):
        return FileOperationCompletionVerdict(
            False,
            "project_root_identity_changed",
            operation_set.operation_set_id,
            run.id,
        )
    file_operations = tuple(
        operation
        for operation in operation_set.operations
        if operation.operation == CREATE_FILE
    )
    directory_operations = tuple(
        operation
        for operation in operation_set.operations
        if operation.operation == CREATE_DIRECTORY
    )
    expected_files = {
        operation.relative_path for operation in file_operations
    }
    if (
        change_report.modified
        or change_report.deleted
        or set(change_report.added) != expected_files
    ):
        return FileOperationCompletionVerdict(
            False,
            "change_scope_mismatch",
            operation_set.operation_set_id,
            run.id,
        )
    for operation in file_operations:
        state = final_snapshot.files.get(operation.relative_path)
        if (
            state is None
            or state.relative_path != operation.relative_path
            or state.file_type != "file"
            or state.size != operation.content_size
            or state.sha256 != operation.content_sha256
        ):
            return FileOperationCompletionVerdict(
                False,
                "file_state_mismatch",
                operation_set.operation_set_id,
                run.id,
            )
    observations_by_operation = {
        observation.operation_id: observation
        for observation in directory_observations
    }
    if (
        len(observations_by_operation) != len(directory_observations)
        or set(observations_by_operation)
        != {operation.operation_id for operation in directory_operations}
    ):
        return FileOperationCompletionVerdict(
            False,
            "directory_evidence_mismatch",
            operation_set.operation_set_id,
            run.id,
        )
    for operation in directory_operations:
        observation = observations_by_operation[operation.operation_id]
        journal_result = journals_by_operation[
            operation.operation_id
        ].result_json
        journal_identity = _valid_identity(
            journal_result.get("identity")
        )
        if (
            observation.reason_code is not None
            or observation.relative_path != operation.relative_path
            or observation.identity is None
            or journal_identity is None
            or observation.identity != journal_identity
        ):
            return FileOperationCompletionVerdict(
                False,
                "directory_state_mismatch",
                operation_set.operation_set_id,
                run.id,
            )
    return FileOperationCompletionVerdict(
        True,
        operation_set_id=operation_set.operation_set_id,
        run_id=run.id,
    )


def execute_approved_file_operations(
    db: Session,
    settings: Settings,
    *,
    task: Task,
    approval: Approval,
    execution_id: UUID,
    job_id: UUID,
    gate_epoch: int,
    operation_lease_acquire: Callable[[UUID], str] | None = None,
    operation_lease_release: Callable[[UUID, str], None] | None = None,
    operation_owner_active: Callable[[int], bool] | None = None,
    owner_pid: int | None = None,
    writer_factory=None,
) -> dict[str, Any]:
    """Execute one approved operation set at most once per execution."""
    if not isinstance(execution_id, UUID) or not isinstance(job_id, UUID):
        raise FileOperationSpecError("invalid_execution_identity")
    if task.status != "running":
        raise FileOperationSpecError("task_not_running")
    verified = verify_task_operation_set(
        db,
        settings,
        task,
        approval=approval,
        require_approved=True,
    )
    if not verified.authorized or verified.operation_set is None:
        raise FileOperationSpecError(
            verified.reason_code or "file_operation_not_authorized"
        )
    operation_set = verified.operation_set
    if verified.project is None:
        raise FileOperationSpecError("project_not_found")
    gate = read_runtime_write_gate(db)
    if (
        not gate.is_open
        or type(gate_epoch) is not int
        or gate.epoch != gate_epoch
    ):
        raise FileOperationSpecError("write_gate_closed")
    pid = os.getpid() if owner_pid is None else owner_pid
    if type(pid) is not int or pid <= 0:
        raise FileOperationSpecError("invalid_owner_pid")
    if (
        operation_lease_acquire is None
        or operation_lease_release is None
    ):
        raise FileOperationSpecError("operation_lease_required")

    with transaction(db):
        db.execute(
            Task.__table__.update()
            .where(Task.id == task.id)
            .values(updated_at=Task.updated_at)
        )
        run = db.scalar(
            select(ProjectFileOperationRun).where(
                ProjectFileOperationRun.execution_id == execution_id,
                ProjectFileOperationRun.operation_set_id
                == operation_set.operation_set_id,
            )
        )
        if run is not None:
            if run.state == "running":
                if operation_owner_active is None:
                    raise FileOperationSpecError("state_unknown")
                try:
                    owner_active = operation_owner_active(run.owner_pid)
                except Exception:
                    raise FileOperationSpecError("state_unknown") from None
                if owner_active is True:
                    raise FileOperationSpecError(
                        "operation_in_progress"
                    )
                if owner_active is not False:
                    raise FileOperationSpecError("state_unknown")
                completed_journals = list(
                    db.scalars(
                        select(ProjectFileOperationJournal).where(
                            ProjectFileOperationJournal.run_id
                            == run.id,
                            ProjectFileOperationJournal.state
                            == "completed",
                        )
                    )
                )
                run.state = "interrupted"
                run.error_code = "owner_not_active"
                run.result_json = {
                    "completed_before_interruption": [
                        item.result_json or {
                            "operation_id": str(item.operation_id),
                            "ordinal": item.ordinal,
                        }
                        for item in completed_journals
                    ],
                    "state_uncertain": True,
                }
                return {
                    "state": "interrupted",
                    "replayed": False,
                    "error_code": run.error_code,
                    "result": run.result_json,
                }
            return {
                "state": run.state,
                "replayed": False,
                "error_code": run.error_code,
                "result": run.result_json,
            }
        run = ProjectFileOperationRun(
            execution_id=execution_id,
            job_id=job_id,
            task_id=task.id,
            operation_set_id=operation_set.operation_set_id,
            state="running",
            owner_pid=pid,
        )
        db.add(run)
        db.flush()
        run_id = run.id

    if writer_factory is None:
        from backend.services.controlled_file_writer import (
            ControlledFileWriter,
        )

        def writer_factory(root, expected_root_identity):
            return ControlledFileWriter(
                root,
                expected_root_identity=expected_root_identity,
            )

    created = []
    completed: list[dict[str, Any]] = []
    writer = None
    try:
        writer = writer_factory(
            verified.project.root_path,
            operation_set.project_root_identity,
        )
        with writer:
            for operation in operation_set.operations:
                with transaction(db):
                    existing = db.scalar(
                        select(ProjectFileOperationJournal).where(
                            ProjectFileOperationJournal.execution_id
                            == execution_id,
                            ProjectFileOperationJournal.operation_id
                            == operation.operation_id,
                        )
                    )
                    if existing is not None:
                        raise FileOperationSpecError(
                            "operation_already_started"
                        )
                    journal = ProjectFileOperationJournal(
                        run_id=run_id,
                        execution_id=execution_id,
                        operation_id=operation.operation_id,
                        ordinal=operation.ordinal,
                        state="running",
                    )
                    db.add(journal)
                    db.flush()
                    journal_id = journal.id
                try:
                    lease_id = operation_lease_acquire(
                        operation.operation_id
                    )
                    if (
                        not isinstance(lease_id, str)
                        or not lease_id
                    ):
                        raise FileOperationSpecError(
                            "operation_lease_invalid"
                        )
                    try:
                        item = writer.create(operation)
                        created.append(item)
                    finally:
                        operation_lease_release(
                            operation.operation_id,
                            lease_id,
                        )
                except Exception as exc:
                    with transaction(db):
                        journal = db.get(
                            ProjectFileOperationJournal,
                            journal_id,
                        )
                        journal.state = "failed"
                        journal.error_code = str(exc)[:100]
                    raise
                else:
                    result = {
                        "operation_id": str(item.operation_id),
                        "ordinal": item.ordinal,
                        "operation": item.operation,
                        "relative_path": item.relative_path,
                        "identity": list(item.identity),
                        "size": item.size,
                        "sha256": item.sha256,
                    }
                    completed.append(result)
                    with transaction(db):
                        journal = db.get(
                            ProjectFileOperationJournal,
                            journal_id,
                        )
                        journal.state = "completed"
                        journal.result_json = result
    except Exception as exc:
        rollback = None
        creation_cleanup_failed = bool(
            getattr(writer, "creation_cleanup_failed", False)
        )
        try:
            if writer is not None and created:
                rollback = writer.rollback(created)
        except Exception:
            rollback = None
        with transaction(db):
            run = db.get(ProjectFileOperationRun, run_id)
            journals = list(
                db.scalars(
                    select(ProjectFileOperationJournal).where(
                        ProjectFileOperationJournal.run_id == run_id
                    )
                )
            )
            rolled_back = bool(
                rollback is not None
                and rollback.complete
                and not creation_cleanup_failed
            )
            for journal in journals:
                if journal.state == "completed":
                    journal.state = (
                        "rolled_back"
                        if rolled_back
                        else "rollback_incomplete"
                    )
            run.state = (
                "rolled_back"
                if rolled_back
                else (
                    "failed"
                    if not created and not creation_cleanup_failed
                    else "rollback_incomplete"
                )
            )
            run.error_code = str(exc)[:100]
            run.result_json = {
                "completed_before_failure": completed,
                "rollback": (
                    {
                        "complete": (
                            rollback.complete
                            and not creation_cleanup_failed
                        ),
                        "removed": list(rollback.removed),
                        "failed": list(rollback.failed),
                        "current_operation_cleanup_failed": (
                            creation_cleanup_failed
                        ),
                    }
                    if rollback is not None
                    else {
                        "complete": False,
                        "current_operation_cleanup_failed": (
                            creation_cleanup_failed
                        ),
                        "failed": [
                            item.relative_path for item in created
                        ],
                    }
                ),
            }
        raise
    result_payload = {"operations": completed}
    with transaction(db):
        run = db.get(ProjectFileOperationRun, run_id)
        run.state = "completed"
        run.result_json = result_payload
    return {
        "state": "completed",
        "replayed": False,
        "operations": completed,
    }


__all__ = [
    "CREATE_DIRECTORY",
    "CREATE_FILE",
    "DirectoryObservation",
    "FileOperationCompletionVerdict",
    "FileOperationRevalidation",
    "FileOperationSet",
    "FileOperationSpec",
    "FileOperationSpecError",
    "MAX_OPERATION_BYTES",
    "MAX_OPERATION_COUNT",
    "MAX_TOTAL_BYTES",
    "capture_directory_evidence",
    "execute_approved_file_operations",
    "load_operation_set",
    "operation_set_summary",
    "persist_operation_set",
    "prepare_operation_set",
    "verify_task_operation_set",
    "verify_completed_file_operation_execution",
]
