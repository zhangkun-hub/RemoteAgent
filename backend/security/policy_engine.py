"""Pure, deterministic risk and approval policy rules.

This module does not integrate with TaskService, persistence, settings, the
filesystem, the network, or any model provider.  Callers must provide a trusted
``PolicyContext`` constructed by server-side code.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import Enum
from typing import Any

POLICY_RULES_VERSION = "policy-rules-1"

GENERIC_AGENT_OPERATION = "agent.generic_prompt"
MOCK_OPERATION = "mock.execute"
HPC_SLURM_OPERATION = "hpc.slurm.execute"

GENERIC_CODEX_READ_ONLY_PROFILE = "codex.generic.read_only"
GENERIC_CODEX_WORKSPACE_WRITE_PROFILE = "codex.generic.workspace_write"
MOCK_PROFILE = "mock.deterministic"
HPC_SLURM_PROFILE = "hpc.sustech.slurm"
HPC_SLURM_ADAPTER = "hpc_slurm"
HPC_SLURM_CAPABILITIES = frozenset(
    {
        "hpc.ssh_control",
        "hpc.slurm_submit",
        "hpc.slurm_query",
        "hpc.remote_job",
    }
)

GENERIC_CODEX_BASE_CAPABILITIES = frozenset(
    {
        "agent.unstructured_prompt",
        "network.model_provider",
        "credential.provider_injected",
        "host.read_boundary_unverified",
    }
)
GENERIC_CODEX_REQUIRED_CAPABILITIES = frozenset(
    GENERIC_CODEX_BASE_CAPABILITIES | {"project.cwd_access"}
)
GENERIC_CODEX_WORKSPACE_REQUIRED_CAPABILITIES = frozenset(
    GENERIC_CODEX_BASE_CAPABILITIES | {"workspace.cwd_access"}
)
GENERIC_CODEX_SANDBOX_CAPABILITIES = frozenset(
    {
        "sandbox.read_only",
        "sandbox.workspace_write",
    }
)
PROJECT_FILE_CREATE_CAPABILITY = "project.file_create"
PROJECT_FILE_CREATE_OPERATION = PROJECT_FILE_CREATE_CAPABILITY
PROJECT_FILE_CREATE_PROFILE = "codex.project_file_create"
PROJECT_FILE_CREATE_CAPABILITIES = frozenset(
    {
        PROJECT_FILE_CREATE_CAPABILITY,
        "project.cwd_access",
        "network.model_provider",
        "credential.provider_injected",
        "sandbox.read_only",
    }
)
GENERIC_CODEX_OPTIONAL_CAPABILITIES = GENERIC_CODEX_SANDBOX_CAPABILITIES
MOCK_CAPABILITIES = frozenset({"mock.deterministic_no_external_io"})

KNOWN_CAPABILITIES = (
    GENERIC_CODEX_REQUIRED_CAPABILITIES
    | GENERIC_CODEX_WORKSPACE_REQUIRED_CAPABILITIES
    | GENERIC_CODEX_SANDBOX_CAPABILITIES
    | {PROJECT_FILE_CREATE_CAPABILITY}
    | MOCK_CAPABILITIES
    | HPC_SLURM_CAPABILITIES
)
KNOWN_TASK_TYPES = frozenset(
    {
        "agent_task",
        "analysis",
        "read_probe",
        "mock",
        "codex",
        "hpc_slurm",
        "hpc_dmrg",
    }
)
ALLOWED_ENVIRONMENTS = frozenset({"development", "test", "production"})
REGISTERED_ADAPTERS = frozenset({"codex", "mock", HPC_SLURM_ADAPTER})

_SAFE_IDENTIFIER = re.compile(r"^[a-z0-9][a-z0-9_.-]{0,127}$")


class RiskLevel(str, Enum):
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"


class ApprovalScope(str, Enum):
    NONE = "none"
    OWNER = "owner"
    OWNER_AND_ADMIN = "owner_and_admin"


class PolicyEvaluationError(RuntimeError):
    """Policy evaluation failed unexpectedly and must be handled fail-closed."""


@dataclass(frozen=True)
class PolicyContext:
    """Trusted, non-sensitive operation context supplied by server code."""

    task_type: str
    operation_type: str | None
    adapter_type: str | None
    execution_profile_id: str | None
    execution_capabilities: frozenset[str]
    app_env: str
    file_operation_set_sha256: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.task_type, str):
            raise PolicyEvaluationError("task_type must be a string")
        task_type = self.task_type.strip().lower()

        operation_type = _normalize_optional_text(
            self.operation_type, field_name="operation_type"
        )
        adapter_type = _normalize_optional_text(
            self.adapter_type, field_name="adapter_type"
        )
        execution_profile_id = _normalize_optional_text(
            self.execution_profile_id, field_name="execution_profile_id"
        )
        capabilities = _normalize_capabilities(self.execution_capabilities)
        file_operation_set_sha256 = self.file_operation_set_sha256
        if file_operation_set_sha256 is not None:
            if (
                not isinstance(file_operation_set_sha256, str)
                or len(file_operation_set_sha256) != 64
                or any(
                    character not in "0123456789abcdef"
                    for character in file_operation_set_sha256
                )
            ):
                raise PolicyEvaluationError(
                    "file_operation_set_sha256 must be lowercase sha256"
                )
        if (
            PROJECT_FILE_CREATE_CAPABILITY in capabilities
        ) != (file_operation_set_sha256 is not None):
            raise PolicyEvaluationError(
                "project.file_create and digest must be paired"
            )

        if not isinstance(self.app_env, str):
            raise PolicyEvaluationError("app_env must be a string")

        object.__setattr__(self, "task_type", task_type)
        object.__setattr__(self, "operation_type", operation_type)
        object.__setattr__(self, "adapter_type", adapter_type)
        object.__setattr__(
            self, "execution_profile_id", execution_profile_id
        )
        object.__setattr__(self, "execution_capabilities", capabilities)
        object.__setattr__(self, "app_env", self.app_env.strip().lower())
        object.__setattr__(
            self,
            "file_operation_set_sha256",
            file_operation_set_sha256,
        )


@dataclass(frozen=True)
class PolicyDecision:
    """Immutable, JSON-serializable policy result with no secret material."""

    risk: RiskLevel
    approval_required: bool
    approval_scope: ApprovalScope
    reason: str
    rule_id: str
    rule_version: str
    decided_at: datetime
    operation_type: str
    adapter_type: str
    execution_capabilities: tuple[str, ...]
    execution_profile_id: str | None = None
    file_operation_set_sha256: str | None = None

    def __post_init__(self) -> None:
        risk = _coerce_enum(RiskLevel, self.risk, "risk")
        approval_scope = _coerce_enum(
            ApprovalScope, self.approval_scope, "approval_scope"
        )
        if not isinstance(self.approval_required, bool):
            raise ValueError("approval_required must be a bool")
        if self.approval_required and approval_scope is ApprovalScope.NONE:
            raise ValueError(
                "approval_scope cannot be none when approval is required"
            )
        if not self.approval_required and approval_scope is not ApprovalScope.NONE:
            raise ValueError(
                "approval_scope must be none when approval is not required"
            )
        if not isinstance(self.decided_at, datetime) or self.decided_at.tzinfo is None:
            raise ValueError("decided_at must be a timezone-aware datetime")
        if not isinstance(self.reason, str) or not self.reason.strip():
            raise ValueError("reason must be a non-empty string")
        if not isinstance(self.rule_id, str) or not self.rule_id.strip():
            raise ValueError("rule_id must be a non-empty string")
        if not isinstance(self.rule_version, str) or not self.rule_version.strip():
            raise ValueError("rule_version must be a non-empty string")
        operation_type = _decision_identifier(
            self.operation_type, field_name="operation_type"
        )
        adapter_type = _decision_identifier(
            self.adapter_type, field_name="adapter_type"
        )
        profile_id = self.execution_profile_id
        if profile_id is not None:
            profile_id = _decision_identifier(
                profile_id, field_name="execution_profile_id"
            )
        capabilities = tuple(sorted(set(self.execution_capabilities)))
        for capability in capabilities:
            _decision_identifier(capability, field_name="execution_capability")
        file_operation_set_sha256 = self.file_operation_set_sha256
        if file_operation_set_sha256 is not None:
            if (
                not isinstance(file_operation_set_sha256, str)
                or len(file_operation_set_sha256) != 64
                or any(
                    character not in "0123456789abcdef"
                    for character in file_operation_set_sha256
                )
            ):
                raise ValueError(
                    "file_operation_set_sha256 must be lowercase sha256"
                )
        if (
            PROJECT_FILE_CREATE_CAPABILITY in capabilities
        ) != (file_operation_set_sha256 is not None):
            raise ValueError(
                "project.file_create and file operation digest must be paired"
            )

        object.__setattr__(self, "risk", risk)
        object.__setattr__(self, "approval_scope", approval_scope)
        object.__setattr__(self, "decided_at", self.decided_at.astimezone(UTC))
        object.__setattr__(self, "operation_type", operation_type)
        object.__setattr__(self, "adapter_type", adapter_type)
        object.__setattr__(self, "execution_profile_id", profile_id)
        object.__setattr__(self, "execution_capabilities", capabilities)
        object.__setattr__(
            self,
            "file_operation_set_sha256",
            file_operation_set_sha256,
        )

    def to_dict(self) -> dict[str, Any]:
        """Return a deterministic JSON-compatible representation."""
        result = {
            "risk": self.risk.value,
            "approval_required": self.approval_required,
            "approval_scope": self.approval_scope.value,
            "reason": self.reason,
            "rule_id": self.rule_id,
            "rule_version": self.rule_version,
            "decided_at": self.decided_at.isoformat(),
            "operation_type": self.operation_type,
            "adapter_type": self.adapter_type,
            "execution_profile_id": self.execution_profile_id,
            "execution_capabilities": list(self.execution_capabilities),
        }
        if self.file_operation_set_sha256 is not None:
            result["file_operation_set_sha256"] = (
                self.file_operation_set_sha256
            )
        return result

    def to_json(self) -> str:
        """Return stable, compact JSON suitable for persistence or auditing."""
        return json.dumps(
            self.to_dict(),
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )


@dataclass(frozen=True)
class RegisteredRule:
    rule_id: str
    operation_type: str
    adapter_type: str
    environments: frozenset[str]
    required_capabilities: frozenset[str]
    optional_capabilities: frozenset[str]
    exact_capabilities: frozenset[str] | None
    risk: RiskLevel
    approval_scope: ApprovalScope
    reason: str


GENERIC_CODEX_RULE = RegisteredRule(
    rule_id="generic_agent_prompt",
    operation_type=GENERIC_AGENT_OPERATION,
    adapter_type="codex",
    environments=ALLOWED_ENVIRONMENTS,
    required_capabilities=GENERIC_CODEX_BASE_CAPABILITIES,
    optional_capabilities=GENERIC_CODEX_OPTIONAL_CAPABILITIES,
    exact_capabilities=None,
    risk=RiskLevel.HIGH,
    approval_scope=ApprovalScope.OWNER,
    reason="Generic agent prompts cannot be proven low risk from structured context",
)

PROJECT_FILE_CREATE_RULE = RegisteredRule(
    rule_id="project_file_create",
    operation_type=PROJECT_FILE_CREATE_OPERATION,
    adapter_type="codex",
    environments=ALLOWED_ENVIRONMENTS,
    required_capabilities=PROJECT_FILE_CREATE_CAPABILITIES,
    optional_capabilities=frozenset(),
    exact_capabilities=PROJECT_FILE_CREATE_CAPABILITIES,
    risk=RiskLevel.HIGH,
    approval_scope=ApprovalScope.OWNER,
    reason=(
        "Controlled Project file creation requires owner approval and "
        "an immutable FileOperationSet"
    ),
)

MOCK_RULE = RegisteredRule(
    rule_id="registered_mock_only",
    operation_type=MOCK_OPERATION,
    adapter_type="mock",
    environments=frozenset({"development", "test"}),
    required_capabilities=MOCK_CAPABILITIES,
    optional_capabilities=frozenset(),
    exact_capabilities=MOCK_CAPABILITIES,
    risk=RiskLevel.LOW,
    approval_scope=ApprovalScope.NONE,
    reason="Registered mock execution has deterministic behavior with no external I/O",
)

HPC_SLURM_RULE = RegisteredRule(
    rule_id="hpc_slurm_execution",
    operation_type=HPC_SLURM_OPERATION,
    adapter_type=HPC_SLURM_ADAPTER,
    environments=ALLOWED_ENVIRONMENTS,
    required_capabilities=HPC_SLURM_CAPABILITIES,
    optional_capabilities=frozenset(),
    exact_capabilities=HPC_SLURM_CAPABILITIES,
    risk=RiskLevel.HIGH,
    approval_scope=ApprovalScope.OWNER,
    reason="HPC Slurm execution can submit or cancel external cluster jobs",
)

REGISTERED_RULES = (
    GENERIC_CODEX_RULE,
    PROJECT_FILE_CREATE_RULE,
    MOCK_RULE,
    HPC_SLURM_RULE,
)
_RULES_BY_OPERATION = {rule.operation_type: rule for rule in REGISTERED_RULES}

_FAIL_CLOSED_REASONS = {
    "invalid_environment": "Application environment is not recognized",
    "unknown_task_type": "Task type is not registered for policy evaluation",
    "missing_operation": "Operation type is required for policy evaluation",
    "missing_adapter": "Adapter type is required for policy evaluation",
    "unknown_adapter": "Adapter type is not registered",
    "unknown_operation": "Operation type is not registered",
    "missing_capabilities": "Execution capabilities are required for policy evaluation",
    "unknown_capability": "Execution capability contains an unknown value",
    "operation_adapter_mismatch": "Operation and adapter types do not match",
    "incomplete_capability_profile": "Execution capability profile is incomplete",
    "unknown_capability_profile_member": "Execution profile contains an unexpected capability",
    "conflicting_capabilities": "Execution capabilities contain a contradiction",
    "execution_profile_mismatch": "Execution profile does not match the declared capabilities",
    "mock_production_forbidden": "Mock execution is forbidden in production",
    "capability_profile_mismatch": "Execution capabilities do not match the registered operation",
    "generic_file_operation_forbidden": (
        "Generic agent tasks cannot carry controlled file operations"
    ),
    "project_file_create_profile_mismatch": (
        "Controlled file creation requires its dedicated execution profile"
    ),
    "project_file_create_capability_mismatch": (
        "Controlled file creation capabilities must match exactly"
    ),
    "project_file_create_digest_missing": (
        "Controlled file creation requires an immutable FileOperationSet digest"
    ),
    "policy_engine_fail_closed": "Policy evaluation failed and was closed for safety",
}


class PolicyEngine:
    """Evaluate immutable server-supplied context with static deterministic rules."""

    def __init__(
        self,
        *,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._clock = clock or _utc_now

    def evaluate(self, context: PolicyContext) -> PolicyDecision:
        """Return a deterministic decision or raise safe PolicyEvaluationError."""
        if not isinstance(context, PolicyContext):
            raise PolicyEvaluationError("context must be a PolicyContext")
        try:
            return self._evaluate_context(context)
        except PolicyEvaluationError:
            raise
        except Exception as exc:
            raise PolicyEvaluationError("Policy evaluation failed") from exc

    def fail_closed_decision(
        self,
        context: PolicyContext | None = None,
    ) -> PolicyDecision:
        """Build a static high-risk owner-approval fallback decision."""
        decided_at = self._safe_now()
        operation_type, adapter_type, profile_id, capabilities = (
            _safe_decision_context(context)
        )
        return PolicyDecision(
            risk=RiskLevel.HIGH,
            approval_required=True,
            approval_scope=ApprovalScope.OWNER,
            reason=_FAIL_CLOSED_REASONS["policy_engine_fail_closed"],
            rule_id="policy_engine_fail_closed",
            rule_version=POLICY_RULES_VERSION,
            decided_at=decided_at,
            operation_type=operation_type,
            adapter_type=adapter_type,
            execution_capabilities=capabilities,
            execution_profile_id=profile_id,
        )

    def _evaluate_context(self, context: PolicyContext) -> PolicyDecision:
        if context.app_env not in ALLOWED_ENVIRONMENTS:
            return self._fail_context(context, "invalid_environment")
        if context.task_type not in KNOWN_TASK_TYPES:
            return self._fail_context(context, "unknown_task_type")
        if context.operation_type is None:
            return self._fail_context(context, "missing_operation")
        if context.adapter_type is None:
            return self._fail_context(context, "missing_adapter")
        if context.adapter_type not in REGISTERED_ADAPTERS:
            return self._fail_context(context, "unknown_adapter")

        rule = _RULES_BY_OPERATION.get(context.operation_type)
        if rule is None:
            return self._fail_context(context, "unknown_operation")
        if not context.execution_capabilities:
            return self._fail_context(context, "missing_capabilities")
        if context.execution_capabilities - KNOWN_CAPABILITIES:
            return self._fail_context(context, "unknown_capability")
        if context.adapter_type != rule.adapter_type:
            return self._fail_context(context, "operation_adapter_mismatch")

        if rule is GENERIC_CODEX_RULE:
            return self._evaluate_generic_codex(context, rule)
        if rule is PROJECT_FILE_CREATE_RULE:
            return self._evaluate_project_file_create(context, rule)
        if rule is HPC_SLURM_RULE:
            return self._evaluate_hpc_slurm(context, rule)
        return self._evaluate_mock(context, rule)

    def _evaluate_generic_codex(
        self,
        context: PolicyContext,
        rule: RegisteredRule,
    ) -> PolicyDecision:
        capabilities = context.execution_capabilities
        if (
            context.file_operation_set_sha256 is not None
            or PROJECT_FILE_CREATE_CAPABILITY in capabilities
        ):
            return self._fail_context(
                context,
                "generic_file_operation_forbidden",
            )
        project_access = "project.cwd_access" in capabilities
        workspace_access = "workspace.cwd_access" in capabilities
        if project_access and workspace_access:
            return self._fail_context(context, "conflicting_capabilities")
        if not project_access and not workspace_access:
            return self._fail_context(
                context, "incomplete_capability_profile"
            )
        required = (
            GENERIC_CODEX_WORKSPACE_REQUIRED_CAPABILITIES
            if workspace_access
            else GENERIC_CODEX_REQUIRED_CAPABILITIES
        )
        if not required.issubset(capabilities):
            return self._fail_context(
                context, "incomplete_capability_profile"
            )
        extra = capabilities - required
        if extra - rule.optional_capabilities:
            return self._fail_context(
                context, "unknown_capability_profile_member"
            )
        if GENERIC_CODEX_SANDBOX_CAPABILITIES.issubset(capabilities):
            return self._fail_context(context, "conflicting_capabilities")
        profile = context.execution_profile_id
        if profile is not None:
            if profile == GENERIC_CODEX_READ_ONLY_PROFILE:
                if (
                    "sandbox.read_only" not in capabilities
                    or "sandbox.workspace_write" in capabilities
                ):
                    return self._fail_context(
                        context, "execution_profile_mismatch"
                    )
            elif profile == GENERIC_CODEX_WORKSPACE_WRITE_PROFILE:
                if (
                    "sandbox.workspace_write" not in capabilities
                    or "sandbox.read_only" in capabilities
                ):
                    return self._fail_context(
                        context, "execution_profile_mismatch"
                    )
            else:
                return self._fail_context(
                    context, "execution_profile_mismatch"
                )

        return self._decision(context, rule)

    def _evaluate_project_file_create(
        self,
        context: PolicyContext,
        rule: RegisteredRule,
    ) -> PolicyDecision:
        if context.execution_profile_id != PROJECT_FILE_CREATE_PROFILE:
            return self._fail_context(
                context,
                "project_file_create_profile_mismatch",
            )
        if context.execution_capabilities != rule.exact_capabilities:
            return self._fail_context(
                context,
                "project_file_create_capability_mismatch",
            )
        if context.file_operation_set_sha256 is None:
            return self._fail_context(
                context,
                "project_file_create_digest_missing",
            )
        return self._decision(context, rule)

    def _evaluate_mock(
        self,
        context: PolicyContext,
        rule: RegisteredRule,
    ) -> PolicyDecision:
        if context.app_env == "production":
            return self._fail_context(
                context, "mock_production_forbidden"
            )
        if context.execution_profile_id not in {None, MOCK_PROFILE}:
            return self._fail_context(
                context, "execution_profile_mismatch"
            )
        if context.execution_capabilities != rule.exact_capabilities:
            return self._fail_context(
                context, "capability_profile_mismatch"
            )
        return self._decision(context, rule)

    def _evaluate_hpc_slurm(
        self,
        context: PolicyContext,
        rule: RegisteredRule,
    ) -> PolicyDecision:
        if context.execution_profile_id != HPC_SLURM_PROFILE:
            return self._fail_context(
                context, "execution_profile_mismatch"
            )
        if context.execution_capabilities != rule.exact_capabilities:
            return self._fail_context(
                context, "capability_profile_mismatch"
            )
        return self._decision(context, rule)

    def _fail_context(
        self,
        context: PolicyContext,
        rule_id: str,
    ) -> PolicyDecision:
        return PolicyDecision(
            risk=RiskLevel.HIGH,
            approval_required=True,
            approval_scope=ApprovalScope.OWNER,
            reason=_FAIL_CLOSED_REASONS[rule_id],
            rule_id=rule_id,
            rule_version=POLICY_RULES_VERSION,
            decided_at=self._now(),
            operation_type=_safe_identifier(context.operation_type, "missing"),
            adapter_type=_safe_identifier(context.adapter_type, "missing"),
            execution_capabilities=_safe_known_capabilities(
                context.execution_capabilities
            ),
            execution_profile_id=_safe_optional_identifier(
                context.execution_profile_id
            ),
            file_operation_set_sha256=(
                context.file_operation_set_sha256
            ),
        )

    def _decision(
        self,
        context: PolicyContext,
        rule: RegisteredRule,
    ) -> PolicyDecision:
        approval_required = rule.risk is not RiskLevel.LOW
        return PolicyDecision(
            risk=rule.risk,
            approval_required=approval_required,
            approval_scope=rule.approval_scope,
            reason=rule.reason,
            rule_id=rule.rule_id,
            rule_version=POLICY_RULES_VERSION,
            decided_at=self._now(),
            operation_type=rule.operation_type,
            adapter_type=rule.adapter_type,
            execution_capabilities=_safe_known_capabilities(
                context.execution_capabilities
            ),
            execution_profile_id=_safe_optional_identifier(
                context.execution_profile_id
            ),
            file_operation_set_sha256=(
                context.file_operation_set_sha256
            ),
        )

    def _now(self) -> datetime:
        value = self._clock()
        if not isinstance(value, datetime) or value.tzinfo is None:
            raise PolicyEvaluationError(
                "policy clock must return a timezone-aware datetime"
            )
        return value.astimezone(UTC)

    def _safe_now(self) -> datetime:
        try:
            return self._now()
        except Exception:
            return _utc_now()


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _normalize_optional_text(
    value: str | None,
    *,
    field_name: str,
) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise PolicyEvaluationError(f"{field_name} must be a string or None")
    normalized = value.strip()
    return normalized or None


def _normalize_capabilities(
    value: Iterable[str] | None,
) -> frozenset[str]:
    if value is None:
        return frozenset()
    if isinstance(value, str):
        raise PolicyEvaluationError(
            "execution_capabilities must be a collection of strings"
        )
    try:
        capabilities = frozenset(value)
    except TypeError as exc:
        raise PolicyEvaluationError(
            "execution_capabilities must be an iterable"
        ) from exc
    if any(not isinstance(item, str) or not item for item in capabilities):
        raise PolicyEvaluationError(
            "execution_capabilities must contain non-empty strings"
        )
    return capabilities


def _coerce_enum(enum_type, value, field_name: str):
    if isinstance(value, enum_type):
        return value
    try:
        return enum_type(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Invalid {field_name}: {value!r}") from exc


def _decision_identifier(value: Any, *, field_name: str) -> str:
    if not isinstance(value, str) or not _SAFE_IDENTIFIER.fullmatch(value):
        raise ValueError(f"{field_name} must be a safe identifier")
    return value


def _safe_identifier(value: str | None, fallback: str) -> str:
    if isinstance(value, str) and _SAFE_IDENTIFIER.fullmatch(value):
        return value
    return fallback


def _safe_optional_identifier(value: str | None) -> str | None:
    if isinstance(value, str) and _SAFE_IDENTIFIER.fullmatch(value):
        return value
    return None


def _safe_known_capabilities(
    capabilities: Iterable[str],
) -> tuple[str, ...]:
    return tuple(
        sorted(
            item
            for item in capabilities
            if item in KNOWN_CAPABILITIES
        )
    )


def _safe_decision_context(
    context: PolicyContext | None,
) -> tuple[str, str, str | None, tuple[str, ...]]:
    if not isinstance(context, PolicyContext):
        return "unknown", "unknown", None, ()
    operation_type = _safe_identifier(context.operation_type, "unknown")
    adapter_type = _safe_identifier(context.adapter_type, "unknown")
    profile_id = _safe_optional_identifier(context.execution_profile_id)
    capabilities = _safe_known_capabilities(
        context.execution_capabilities
    )
    return operation_type, adapter_type, profile_id, capabilities
