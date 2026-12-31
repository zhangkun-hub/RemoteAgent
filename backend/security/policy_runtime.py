"""Trusted runtime context, persistence, and execution checks for policy decisions."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from enum import Enum
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from backend.security.policy_engine import (
    GENERIC_AGENT_OPERATION,
    GENERIC_CODEX_READ_ONLY_PROFILE,
    GENERIC_CODEX_REQUIRED_CAPABILITIES,
    GENERIC_CODEX_RULE,
    GENERIC_CODEX_SANDBOX_CAPABILITIES,
    GENERIC_CODEX_WORKSPACE_REQUIRED_CAPABILITIES,
    GENERIC_CODEX_WORKSPACE_WRITE_PROFILE,
    HPC_SLURM_ADAPTER,
    HPC_SLURM_CAPABILITIES,
    HPC_SLURM_OPERATION,
    HPC_SLURM_PROFILE,
    HPC_SLURM_RULE,
    MOCK_CAPABILITIES,
    MOCK_OPERATION,
    MOCK_PROFILE,
    MOCK_RULE,
    POLICY_RULES_VERSION,
    PROJECT_FILE_CREATE_CAPABILITY,
    PROJECT_FILE_CREATE_CAPABILITIES,
    PROJECT_FILE_CREATE_OPERATION,
    PROJECT_FILE_CREATE_PROFILE,
    PROJECT_FILE_CREATE_RULE,
    ApprovalScope,
    PolicyContext,
    PolicyDecision,
    RiskLevel,
)
from backend.settings import Settings
from backend.storage.models import Approval, Task


class PolicyExecutionError(RuntimeError):
    """A persisted decision or execution context failed a safety check."""

    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


class PolicyRequirement(str, Enum):
    OWNER_APPROVAL = "owner_approval"
    NO_APPROVAL = "no_approval"


@dataclass(frozen=True)
class RuntimeExecutionProfile:
    app_env: str
    adapter_type: str | None
    execution_profile_id: str | None
    execution_capabilities: frozenset[str]
    allowed_sandboxes: frozenset[str] = frozenset()
    supports_project_file_create: bool = False


def resolve_execution_profile(
    settings: Settings,
    *,
    adapter: object | None = None,
    access_scope: str = "project",
    requested_sandbox: str | None = None,
) -> RuntimeExecutionProfile:
    """Resolve the actual configured or injected execution capability profile."""
    environment = (settings.app_env or "").strip().lower()
    configured_adapter = (settings.worker_adapter or "").strip().lower()
    if access_scope not in {"project", "workspace"}:
        raise ValueError("Unsupported execution access scope")

    if adapter is not None:
        adapter_type, sandbox = _actual_adapter_identity(adapter)
    else:
        adapter_type = configured_adapter or None
        sandbox = (settings.codex_sandbox or "").strip().lower()

    if adapter_type == "codex":
        if sandbox not in {"read-only", "workspace-write"}:
            return RuntimeExecutionProfile(
                app_env=environment,
                adapter_type=adapter_type,
                execution_profile_id="codex.generic.invalid",
                execution_capabilities=frozenset(),
                allowed_sandboxes=frozenset(),
            )
        allowed_sandboxes = frozenset(
            {"read-only", "workspace-write"}
            if sandbox == "workspace-write"
            else {"read-only"}
        )
        selected_sandbox = requested_sandbox or sandbox
        if selected_sandbox not in allowed_sandboxes:
            return RuntimeExecutionProfile(
                app_env=environment,
                adapter_type=adapter_type,
                execution_profile_id="codex.generic.invalid",
                execution_capabilities=frozenset(),
                allowed_sandboxes=allowed_sandboxes,
            )
        required = (
            GENERIC_CODEX_WORKSPACE_REQUIRED_CAPABILITIES
            if access_scope == "workspace"
            else GENERIC_CODEX_REQUIRED_CAPABILITIES
        )
        capabilities = set(required)
        if selected_sandbox == "read-only":
            capabilities.add("sandbox.read_only")
            profile_id = GENERIC_CODEX_READ_ONLY_PROFILE
        elif selected_sandbox == "workspace-write":
            capabilities.add("sandbox.workspace_write")
            profile_id = GENERIC_CODEX_WORKSPACE_WRITE_PROFILE
        else:
            profile_id = "codex.generic.invalid"
        return RuntimeExecutionProfile(
            app_env=environment,
            adapter_type=adapter_type,
            execution_profile_id=profile_id,
            execution_capabilities=frozenset(capabilities),
            allowed_sandboxes=allowed_sandboxes,
            supports_project_file_create=(
                settings.codex_workspace_write_capable
            ),
        )

    if adapter_type == "mock":
        return RuntimeExecutionProfile(
            app_env=environment,
            adapter_type="mock",
            execution_profile_id=MOCK_PROFILE,
            execution_capabilities=MOCK_CAPABILITIES,
        )

    if adapter_type == HPC_SLURM_ADAPTER:
        return RuntimeExecutionProfile(
            app_env=environment,
            adapter_type=HPC_SLURM_ADAPTER,
            execution_profile_id=HPC_SLURM_PROFILE,
            execution_capabilities=HPC_SLURM_CAPABILITIES,
        )

    return RuntimeExecutionProfile(
        app_env=environment,
        adapter_type=adapter_type,
        execution_profile_id=None,
        execution_capabilities=frozenset(),
    )


def resolve_project_file_create_profile(
    settings: Settings,
    *,
    adapter: object | None = None,
    access_scope: str = "project",
) -> RuntimeExecutionProfile:
    """Resolve the dedicated controlled file-creation runtime profile."""
    environment = (settings.app_env or "").strip().lower()
    configured_adapter = (settings.worker_adapter or "").strip().lower()
    if adapter is not None:
        adapter_type, _sandbox = _actual_adapter_identity(adapter)
    else:
        adapter_type = configured_adapter or None
    if (
        adapter_type != "codex"
        or configured_adapter != "codex"
        or access_scope != "project"
        or not settings.codex_workspace_write_capable
    ):
        return RuntimeExecutionProfile(
            app_env=environment,
            adapter_type=adapter_type,
            execution_profile_id=PROJECT_FILE_CREATE_PROFILE,
            execution_capabilities=frozenset(),
            allowed_sandboxes=frozenset(),
        )
    return RuntimeExecutionProfile(
        app_env=environment,
        adapter_type="codex",
        execution_profile_id=PROJECT_FILE_CREATE_PROFILE,
        execution_capabilities=PROJECT_FILE_CREATE_CAPABILITIES,
        allowed_sandboxes=frozenset({"read-only"}),
        supports_project_file_create=True,
    )


def build_policy_context(
    settings: Settings,
    *,
    task_type: str,
    operation_type: str,
    adapter: object | None = None,
    access_scope: str = "project",
    requested_sandbox: str | None = None,
    file_operation_set_sha256: str | None = None,
) -> PolicyContext:
    """Build trusted internal context without reading client-controlled fields."""
    if operation_type == PROJECT_FILE_CREATE_OPERATION:
        if file_operation_set_sha256 is None:
            raise PolicyEvaluationError(
                "project.file_create requires an operation-set digest"
            )
        profile = resolve_project_file_create_profile(
            settings,
            adapter=adapter,
            access_scope=access_scope,
        )
        return PolicyContext(
            task_type=task_type,
            operation_type=operation_type,
            adapter_type=profile.adapter_type,
            execution_profile_id=profile.execution_profile_id,
            execution_capabilities=profile.execution_capabilities,
            app_env=profile.app_env,
            file_operation_set_sha256=file_operation_set_sha256,
        )
    profile = resolve_execution_profile(
        settings,
        adapter=adapter,
        access_scope=access_scope,
        requested_sandbox=requested_sandbox,
    )
    capabilities = set(profile.execution_capabilities)
    return PolicyContext(
        task_type=task_type,
        operation_type=operation_type,
        adapter_type=profile.adapter_type,
        execution_profile_id=profile.execution_profile_id,
        execution_capabilities=frozenset(capabilities),
        app_env=profile.app_env,
        file_operation_set_sha256=file_operation_set_sha256,
    )


def policy_decision_snapshot(decision: PolicyDecision) -> dict[str, Any]:
    """Return the canonical persisted representation of a PolicyDecision."""
    return decision.to_dict()


def parse_policy_decision(snapshot: object) -> PolicyDecision:
    """Parse and strictly validate a persisted PolicyDecision JSON snapshot."""
    if not isinstance(snapshot, dict):
        raise PolicyExecutionError("policy_decision_invalid")
    try:
        required_keys = {
            "risk",
            "approval_required",
            "approval_scope",
            "reason",
            "rule_id",
            "rule_version",
            "decided_at",
            "operation_type",
            "adapter_type",
            "execution_profile_id",
            "execution_capabilities",
        }
        snapshot_keys = set(snapshot)
        digest_keys = required_keys | {"file_operation_set_sha256"}
        if snapshot_keys != required_keys and snapshot_keys != digest_keys:
            raise PolicyExecutionError("policy_decision_invalid")
        decided_at_raw = snapshot["decided_at"]
        capabilities = snapshot["execution_capabilities"]
        if not isinstance(decided_at_raw, str):
            raise PolicyExecutionError("policy_decision_invalid")
        if not isinstance(capabilities, (list, tuple)):
            raise PolicyExecutionError("policy_decision_invalid")
        decision = PolicyDecision(
            risk=RiskLevel(snapshot["risk"]),
            approval_required=snapshot["approval_required"],
            approval_scope=ApprovalScope(snapshot["approval_scope"]),
            reason=snapshot["reason"],
            rule_id=snapshot["rule_id"],
            rule_version=snapshot["rule_version"],
            decided_at=datetime.fromisoformat(decided_at_raw),
            operation_type=snapshot["operation_type"],
            adapter_type=snapshot["adapter_type"],
            execution_capabilities=tuple(capabilities),
            execution_profile_id=snapshot["execution_profile_id"],
            file_operation_set_sha256=snapshot.get(
                "file_operation_set_sha256"
            ),
        )
    except PolicyExecutionError:
        raise
    except (KeyError, TypeError, ValueError) as exc:
        raise PolicyExecutionError("policy_decision_invalid") from exc
    if decision.decided_at.tzinfo is None:
        raise PolicyExecutionError("policy_decision_invalid")
    if decision.decided_at.astimezone(UTC) != decision.decided_at:
        raise PolicyExecutionError("policy_decision_invalid")
    return decision


def validate_registered_decision(
    decision: PolicyDecision,
) -> PolicyRequirement:
    """Allow only registered, internally consistent decisions to execute."""
    if decision.rule_version != POLICY_RULES_VERSION:
        raise PolicyExecutionError("unsupported_rule_version")

    if decision.rule_id == GENERIC_CODEX_RULE.rule_id:
        expected_capabilities = _generic_expected_capabilities(decision)
        if (
            decision.operation_type != GENERIC_AGENT_OPERATION
            or decision.adapter_type != "codex"
            or decision.risk is not RiskLevel.HIGH
            or decision.approval_required is not True
            or decision.approval_scope is not ApprovalScope.OWNER
            or decision.execution_profile_id
            not in {
                GENERIC_CODEX_READ_ONLY_PROFILE,
                GENERIC_CODEX_WORKSPACE_WRITE_PROFILE,
            }
            or decision.execution_capabilities != expected_capabilities
        ):
            raise PolicyExecutionError("policy_decision_contradiction")
        return PolicyRequirement.OWNER_APPROVAL

    if decision.rule_id == PROJECT_FILE_CREATE_RULE.rule_id:
        if (
            decision.operation_type != PROJECT_FILE_CREATE_OPERATION
            or decision.adapter_type != "codex"
            or decision.risk is not RiskLevel.HIGH
            or decision.approval_required is not True
            or decision.approval_scope is not ApprovalScope.OWNER
            or decision.execution_profile_id
            != PROJECT_FILE_CREATE_PROFILE
            or frozenset(decision.execution_capabilities)
            != PROJECT_FILE_CREATE_CAPABILITIES
            or decision.file_operation_set_sha256 is None
        ):
            raise PolicyExecutionError("policy_decision_contradiction")
        return PolicyRequirement.OWNER_APPROVAL

    if decision.rule_id == MOCK_RULE.rule_id:
        if (
            decision.operation_type != MOCK_OPERATION
            or decision.adapter_type != "mock"
            or decision.risk is not RiskLevel.LOW
            or decision.approval_required is not False
            or decision.approval_scope is not ApprovalScope.NONE
            or decision.execution_profile_id != MOCK_PROFILE
            or frozenset(decision.execution_capabilities) != MOCK_CAPABILITIES
        ):
            raise PolicyExecutionError("policy_decision_contradiction")
        return PolicyRequirement.NO_APPROVAL

    if decision.rule_id == HPC_SLURM_RULE.rule_id:
        if (
            decision.operation_type != HPC_SLURM_OPERATION
            or decision.adapter_type != HPC_SLURM_ADAPTER
            or decision.risk is not RiskLevel.HIGH
            or decision.approval_required is not True
            or decision.approval_scope is not ApprovalScope.OWNER
            or decision.execution_profile_id != HPC_SLURM_PROFILE
            or frozenset(decision.execution_capabilities)
            != HPC_SLURM_CAPABILITIES
        ):
            raise PolicyExecutionError("policy_decision_contradiction")
        return PolicyRequirement.OWNER_APPROVAL

    raise PolicyExecutionError("unsupported_policy_rule")


def validate_decision_for_owner_approval(task: Task) -> None:
    """Reject approvals that the task's persisted decision does not permit."""
    _require_consistent_policy_marker(task)
    decision = parse_policy_decision(task.policy_decision_json)
    requirement = validate_registered_decision(decision)
    if requirement is not PolicyRequirement.OWNER_APPROVAL:
        raise PolicyExecutionError("approval_not_required")


def require_valid_owner_approval(db: Session, task: Task) -> None:
    """Require a matching approved task_execution approval for the task owner."""
    approval_id = db.scalar(
        select(Approval.id)
        .where(
            Approval.task_id == task.id,
            Approval.approval_type == "task_execution",
            Approval.status == "approved",
            Approval.requested_by == task.user_id,
            Approval.reviewed_by == task.user_id,
            Approval.reviewed_at.is_not(None),
        )
        .limit(1)
    )
    if approval_id is None:
        raise PolicyExecutionError("approved_owner_approval_missing")


def require_queue_transition_evidence(db: Session, task: Task) -> None:
    """Guard a generic pending_approval -> queued state transition."""
    validate_decision_for_owner_approval(task)
    require_valid_owner_approval(db, task)


def validate_task_for_execution(
    db: Session,
    task: Task,
    runtime_profile: RuntimeExecutionProfile,
) -> PolicyDecision | None:
    """Validate persisted policy evidence and actual Worker capabilities."""
    _require_consistent_policy_marker(task)
    decision = parse_policy_decision(task.policy_decision_json)
    requirement = validate_registered_decision(decision)
    runtime_profile = _runtime_profile_for_task(runtime_profile, task)
    _require_runtime_match(decision, runtime_profile)

    if requirement is PolicyRequirement.OWNER_APPROVAL:
        require_valid_owner_approval(db, task)
    elif (
        decision.rule_id == MOCK_RULE.rule_id
        and runtime_profile.app_env not in {"development", "test"}
    ):
        raise PolicyExecutionError("mock_environment_mismatch")
    return decision


def task_execution_sandbox(task: Task) -> str | None:
    """Return the exact sandbox granted by a validated Codex decision."""
    _require_consistent_policy_marker(task)
    decision = parse_policy_decision(task.policy_decision_json)
    validate_registered_decision(decision)
    if decision.adapter_type != "codex":
        return None
    if decision.execution_profile_id == GENERIC_CODEX_READ_ONLY_PROFILE:
        return "read-only"
    if (
        decision.execution_profile_id
        == GENERIC_CODEX_WORKSPACE_WRITE_PROFILE
    ):
        return "workspace-write"
    if decision.execution_profile_id == PROJECT_FILE_CREATE_PROFILE:
        return "read-only"
    raise PolicyExecutionError("policy_decision_contradiction")


def task_requires_write_admission(task: Task) -> bool:
    """Return whether a validated Task still requires the Runtime Write Gate."""
    _require_consistent_policy_marker(task)
    decision = parse_policy_decision(task.policy_decision_json)
    validate_registered_decision(decision)
    return (
        decision.rule_id == PROJECT_FILE_CREATE_RULE.rule_id
        or decision.execution_profile_id
        == GENERIC_CODEX_WORKSPACE_WRITE_PROFILE
    )


def _require_consistent_policy_marker(task: Task) -> None:
    decision_json = task.policy_decision_json
    if decision_json is None:
        if task.policy_decision_required:
            raise PolicyExecutionError("policy_decision_missing")
        raise PolicyExecutionError("legacy_policy_context_unverified")
    if not task.policy_decision_required:
        raise PolicyExecutionError("policy_decision_marker_inconsistent")


def _actual_adapter_identity(adapter: object) -> tuple[str, str]:
    from backend.adapters.codex_adapter import CodexAdapter
    from backend.adapters.mock_adapter import MockAdapter

    if isinstance(adapter, CodexAdapter):
        return "codex", (adapter.sandbox or "").strip().lower()
    if isinstance(adapter, MockAdapter):
        return "mock", ""
    raw_name = type(adapter).__name__.strip().lower()
    safe_name = "".join(
        character
        for character in raw_name
        if character.isalnum() or character in {"_", ".", "-"}
    )
    return safe_name or "unknown", ""


def _generic_expected_capabilities(
    decision: PolicyDecision,
) -> tuple[str, ...]:
    capabilities = frozenset(decision.execution_capabilities)
    if (
        decision.file_operation_set_sha256 is not None
        or PROJECT_FILE_CREATE_CAPABILITY in capabilities
    ):
        raise PolicyExecutionError(
            "generic_file_operation_forbidden"
        )
    if decision.execution_profile_id == GENERIC_CODEX_READ_ONLY_PROFILE:
        sandbox = "sandbox.read_only"
    elif (
        decision.execution_profile_id
        == GENERIC_CODEX_WORKSPACE_WRITE_PROFILE
    ):
        sandbox = "sandbox.workspace_write"
    else:
        raise PolicyExecutionError("policy_decision_contradiction")
    project_access = "project.cwd_access" in capabilities
    workspace_access = "workspace.cwd_access" in capabilities
    if project_access == workspace_access:
        raise PolicyExecutionError("policy_decision_contradiction")
    required = (
        GENERIC_CODEX_WORKSPACE_REQUIRED_CAPABILITIES
        if workspace_access
        else GENERIC_CODEX_REQUIRED_CAPABILITIES
    )
    expected = set(required | {sandbox})
    expected_capabilities = tuple(sorted(expected))
    return expected_capabilities


def _runtime_profile_for_task(
    profile: RuntimeExecutionProfile,
    task: Task,
) -> RuntimeExecutionProfile:
    """Select the task's cwd capability without trusting task claims.

    Only a complete Codex runtime profile is adapted. Malformed custom profiles
    pass through unchanged so the existing mismatch checks remain fail-closed.
    """
    if profile.adapter_type != "codex":
        return profile
    capabilities = frozenset(profile.execution_capabilities)
    sandbox_capabilities = (
        capabilities & GENERIC_CODEX_SANDBOX_CAPABILITIES
    )
    if len(sandbox_capabilities) != 1:
        return profile
    sandbox_capability = next(iter(sandbox_capabilities))
    if (
        profile.execution_profile_id == GENERIC_CODEX_READ_ONLY_PROFILE
        and sandbox_capability != "sandbox.read_only"
    ) or (
        profile.execution_profile_id
        == GENERIC_CODEX_WORKSPACE_WRITE_PROFILE
        and sandbox_capability != "sandbox.workspace_write"
    ):
        return profile
    valid_capability_sets = {
        frozenset(GENERIC_CODEX_REQUIRED_CAPABILITIES | {sandbox_capability}),
        frozenset(
            GENERIC_CODEX_WORKSPACE_REQUIRED_CAPABILITIES
            | {sandbox_capability}
        ),
    }
    if capabilities not in valid_capability_sets:
        return profile
    required = (
        GENERIC_CODEX_WORKSPACE_REQUIRED_CAPABILITIES
        if task.project_id is None
        else GENERIC_CODEX_REQUIRED_CAPABILITIES
    )
    return RuntimeExecutionProfile(
        app_env=profile.app_env,
        adapter_type=profile.adapter_type,
        execution_profile_id=profile.execution_profile_id,
        execution_capabilities=frozenset(
            required | {sandbox_capability}
        ),
        allowed_sandboxes=profile.allowed_sandboxes,
        supports_project_file_create=(
            profile.supports_project_file_create
        ),
    )


def _require_runtime_match(
    decision: PolicyDecision,
    runtime_profile: RuntimeExecutionProfile,
) -> None:
    if decision.rule_id == PROJECT_FILE_CREATE_RULE.rule_id:
        if (
            runtime_profile.adapter_type != "codex"
            or not runtime_profile.supports_project_file_create
        ):
            raise PolicyExecutionError(
                "project_file_create_runtime_unavailable"
            )
        return
    if (
        decision.rule_id == GENERIC_CODEX_RULE.rule_id
        and runtime_profile.adapter_type == "codex"
    ):
        if decision.adapter_type != "codex":
            raise PolicyExecutionError("runtime_adapter_mismatch")
        if decision.execution_profile_id == GENERIC_CODEX_READ_ONLY_PROFILE:
            sandbox = "read-only"
        elif (
            decision.execution_profile_id
            == GENERIC_CODEX_WORKSPACE_WRITE_PROFILE
        ):
            sandbox = "workspace-write"
        else:
            raise PolicyExecutionError("policy_decision_contradiction")
        allowed = runtime_profile.allowed_sandboxes
        if not allowed:
            allowed = frozenset(
                {
                    "read-only"
                    for _ in [0]
                    if "sandbox.read_only"
                    in runtime_profile.execution_capabilities
                }
                | {
                    "workspace-write"
                    for _ in [0]
                    if "sandbox.workspace_write"
                    in runtime_profile.execution_capabilities
                }
            )
        if sandbox not in allowed:
            raise PolicyExecutionError("runtime_profile_mismatch")
        return
    if decision.adapter_type != runtime_profile.adapter_type:
        raise PolicyExecutionError("runtime_adapter_mismatch")
    if (
        decision.execution_profile_id
        != runtime_profile.execution_profile_id
    ):
        raise PolicyExecutionError("runtime_profile_mismatch")
    if (
        frozenset(decision.execution_capabilities)
        != runtime_profile.execution_capabilities
    ):
        raise PolicyExecutionError("runtime_capability_mismatch")
