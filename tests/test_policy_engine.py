import builtins
import dataclasses
import json
import os
import socket
import sqlite3
from datetime import UTC, datetime, timedelta, timezone

import pytest

from backend.security.policy_engine import (
    ALLOWED_ENVIRONMENTS,
    GENERIC_AGENT_OPERATION,
    GENERIC_CODEX_READ_ONLY_PROFILE,
    GENERIC_CODEX_REQUIRED_CAPABILITIES,
    GENERIC_CODEX_RULE,
    GENERIC_CODEX_WORKSPACE_WRITE_PROFILE,
    HPC_SLURM_ADAPTER,
    HPC_SLURM_CAPABILITIES,
    HPC_SLURM_OPERATION,
    HPC_SLURM_PROFILE,
    HPC_SLURM_RULE,
    KNOWN_TASK_TYPES,
    MOCK_CAPABILITIES,
    MOCK_OPERATION,
    MOCK_PROFILE,
    MOCK_RULE,
    POLICY_RULES_VERSION,
    PROJECT_FILE_CREATE_CAPABILITIES,
    PROJECT_FILE_CREATE_CAPABILITY,
    PROJECT_FILE_CREATE_OPERATION,
    PROJECT_FILE_CREATE_PROFILE,
    PROJECT_FILE_CREATE_RULE,
    REGISTERED_RULES,
    ApprovalScope,
    PolicyContext,
    PolicyDecision,
    PolicyEngine,
    PolicyEvaluationError,
    RiskLevel,
)

FIXED_TIME = datetime(2026, 12, 19, 1, 2, 3, tzinfo=UTC)


def fixed_clock():
    return FIXED_TIME


def make_context(
    *,
    task_type="agent_task",
    operation_type=GENERIC_AGENT_OPERATION,
    adapter_type="codex",
    execution_profile_id=None,
    execution_capabilities=None,
    app_env="development",
):
    capabilities = (
        GENERIC_CODEX_REQUIRED_CAPABILITIES | {"sandbox.read_only"}
        if execution_capabilities is None
        else execution_capabilities
    )
    return PolicyContext(
        task_type=task_type,
        operation_type=operation_type,
        adapter_type=adapter_type,
        execution_profile_id=execution_profile_id,
        execution_capabilities=frozenset(capabilities),
        app_env=app_env,
    )


def run_policy(context):
    return PolicyEngine(clock=fixed_clock).evaluate(context)


def test_risk_levels_approval_scopes_and_registered_rule_inventory():
    assert {item.value for item in RiskLevel} == {
        "low",
        "medium",
        "high",
        "critical",
    }
    assert {item.value for item in ApprovalScope} == {
        "none",
        "owner",
        "owner_and_admin",
    }
    assert ALLOWED_ENVIRONMENTS == {"development", "test", "production"}
    assert {rule.operation_type for rule in REGISTERED_RULES} == {
        GENERIC_AGENT_OPERATION,
        HPC_SLURM_OPERATION,
        MOCK_OPERATION,
        PROJECT_FILE_CREATE_OPERATION,
    }
    assert all(rule.risk is not RiskLevel.CRITICAL for rule in REGISTERED_RULES)
    assert POLICY_RULES_VERSION == "policy-rules-1"


def test_hpc_policy_is_registered_high_risk_owner_approval():
    assert HPC_SLURM_RULE.operation_type == HPC_SLURM_OPERATION
    assert HPC_SLURM_RULE.adapter_type == HPC_SLURM_ADAPTER
    assert HPC_SLURM_RULE.risk is RiskLevel.HIGH
    assert HPC_SLURM_RULE.approval_scope is ApprovalScope.OWNER

    decision = run_policy(
        PolicyContext(
            task_type="hpc_slurm",
            operation_type=HPC_SLURM_OPERATION,
            adapter_type=HPC_SLURM_ADAPTER,
            execution_profile_id=HPC_SLURM_PROFILE,
            execution_capabilities=HPC_SLURM_CAPABILITIES,
            app_env="production",
        )
    )
    assert decision.rule_id == HPC_SLURM_RULE.rule_id
    assert decision.risk is RiskLevel.HIGH
    assert decision.approval_required is True
    assert decision.approval_scope is ApprovalScope.OWNER
    assert decision.execution_profile_id == HPC_SLURM_PROFILE
    assert frozenset(decision.execution_capabilities) == HPC_SLURM_CAPABILITIES


def test_project_file_create_uses_dedicated_high_owner_profile():
    digest = "a" * 64
    decision = run_policy(
        PolicyContext(
            task_type="agent_task",
            operation_type=PROJECT_FILE_CREATE_OPERATION,
            adapter_type="codex",
            execution_profile_id=PROJECT_FILE_CREATE_PROFILE,
            execution_capabilities=PROJECT_FILE_CREATE_CAPABILITIES,
            app_env="production",
            file_operation_set_sha256=digest,
        )
    )

    assert decision.rule_id == PROJECT_FILE_CREATE_RULE.rule_id
    assert decision.execution_profile_id == PROJECT_FILE_CREATE_PROFILE
    assert decision.risk is RiskLevel.HIGH
    assert decision.approval_required is True
    assert decision.approval_scope is ApprovalScope.OWNER
    assert decision.file_operation_set_sha256 == digest
    assert frozenset(decision.execution_capabilities) == (
        PROJECT_FILE_CREATE_CAPABILITIES
    )
    assert {
        "sandbox.workspace_write",
        "agent.unstructured_prompt",
        "host.read_boundary_unverified",
    }.isdisjoint(decision.execution_capabilities)


@pytest.mark.parametrize(
    ("profile", "capabilities", "expected_rule"),
    [
        (
            PROJECT_FILE_CREATE_PROFILE,
            PROJECT_FILE_CREATE_CAPABILITIES
            | {"sandbox.workspace_write"},
            "project_file_create_capability_mismatch",
        ),
        (
            GENERIC_CODEX_WORKSPACE_WRITE_PROFILE,
            PROJECT_FILE_CREATE_CAPABILITIES,
            "project_file_create_profile_mismatch",
        ),
    ],
)
def test_project_file_create_rejects_wrong_profile_or_extra_capability(
    profile,
    capabilities,
    expected_rule,
):
    decision = run_policy(
        PolicyContext(
            task_type="agent_task",
            operation_type=PROJECT_FILE_CREATE_OPERATION,
            adapter_type="codex",
            execution_profile_id=profile,
            execution_capabilities=capabilities,
            app_env="production",
            file_operation_set_sha256="b" * 64,
        )
    )

    assert decision.rule_id == expected_rule
    assert decision.approval_required is True
    assert decision.approval_scope is ApprovalScope.OWNER


def test_generic_workspace_write_cannot_add_project_file_create_digest():
    capabilities = frozenset(
        GENERIC_CODEX_REQUIRED_CAPABILITIES
        | {
            "sandbox.workspace_write",
            PROJECT_FILE_CREATE_CAPABILITY,
        }
    )
    decision = run_policy(
        PolicyContext(
            task_type="agent_task",
            operation_type=GENERIC_AGENT_OPERATION,
            adapter_type="codex",
            execution_profile_id=GENERIC_CODEX_WORKSPACE_WRITE_PROFILE,
            execution_capabilities=capabilities,
            app_env="production",
            file_operation_set_sha256="c" * 64,
        )
    )

    assert decision.rule_id == "generic_file_operation_forbidden"
    assert decision.execution_profile_id == (
        GENERIC_CODEX_WORKSPACE_WRITE_PROFILE
    )
    assert PROJECT_FILE_CREATE_CAPABILITY in decision.execution_capabilities


def test_hpc_policy_fails_closed_when_profile_or_capabilities_mismatch():
    wrong_profile = run_policy(
        PolicyContext(
            task_type="hpc_slurm",
            operation_type=HPC_SLURM_OPERATION,
            adapter_type=HPC_SLURM_ADAPTER,
            execution_profile_id="hpc.other",
            execution_capabilities=HPC_SLURM_CAPABILITIES,
            app_env="test",
        )
    )
    assert wrong_profile.rule_id == "execution_profile_mismatch"
    assert wrong_profile.approval_required is True
    assert wrong_profile.approval_scope is ApprovalScope.OWNER

    incomplete = run_policy(
        PolicyContext(
            task_type="hpc_slurm",
            operation_type=HPC_SLURM_OPERATION,
            adapter_type=HPC_SLURM_ADAPTER,
            execution_profile_id=HPC_SLURM_PROFILE,
            execution_capabilities=("hpc.slurm_submit",),
            app_env="test",
        )
    )
    assert incomplete.rule_id == "capability_profile_mismatch"
    assert incomplete.approval_required is True


def test_policy_decision_is_validated_immutable_utc_and_json_stable():
    decision = PolicyDecision(
        risk="critical",
        approval_required=True,
        approval_scope="owner_and_admin",
        reason="Sensitive configuration operation",
        rule_id="future_critical_rule",
        rule_version=POLICY_RULES_VERSION,
        decided_at=FIXED_TIME.astimezone(timezone(timedelta(hours=8))),
        operation_type="config.modify",
        adapter_type="future_tool",
        execution_capabilities=("config.write", "config.write"),
        execution_profile_id="future.config",
    )
    assert decision.risk is RiskLevel.CRITICAL
    assert decision.approval_scope is ApprovalScope.OWNER_AND_ADMIN
    assert decision.decided_at == FIXED_TIME
    assert decision.decided_at.tzinfo is UTC
    assert decision.execution_capabilities == ("config.write",)

    with pytest.raises(dataclasses.FrozenInstanceError):
        decision.risk = RiskLevel.LOW

    payload = decision.to_dict()
    assert payload["risk"] == "critical"
    assert payload["approval_scope"] == "owner_and_admin"
    assert json.loads(decision.to_json()) == payload
    assert PolicyEngine(clock=fixed_clock).evaluate(
        make_context()
    ).to_json() == PolicyEngine(clock=fixed_clock).evaluate(
        make_context()
    ).to_json()


@pytest.mark.parametrize(
    ("approval_required", "approval_scope"),
    [
        (False, ApprovalScope.OWNER),
        (False, ApprovalScope.OWNER_AND_ADMIN),
        (True, ApprovalScope.NONE),
    ],
)
def test_policy_decision_rejects_inconsistent_approval_fields(
    approval_required, approval_scope
):
    with pytest.raises(ValueError, match="approval"):
        PolicyDecision(
            risk=RiskLevel.HIGH,
            approval_required=approval_required,
            approval_scope=approval_scope,
            reason="Fixed reason",
            rule_id="test_rule",
            rule_version=POLICY_RULES_VERSION,
            decided_at=FIXED_TIME,
            operation_type="test.operation",
            adapter_type="test",
            execution_capabilities=(),
        )


def test_policy_decision_requires_aware_time_and_valid_enums():
    with pytest.raises(ValueError, match="timezone-aware"):
        PolicyDecision(
            risk=RiskLevel.LOW,
            approval_required=False,
            approval_scope=ApprovalScope.NONE,
            reason="Fixed reason",
            rule_id="test_rule",
            rule_version=POLICY_RULES_VERSION,
            decided_at=datetime(2026, 1, 1),
            operation_type="test.operation",
            adapter_type="test",
            execution_capabilities=(),
        )
    with pytest.raises(ValueError, match="risk"):
        PolicyDecision(
            risk="unknown",
            approval_required=False,
            approval_scope=ApprovalScope.NONE,
            reason="Fixed reason",
            rule_id="test_rule",
            rule_version=POLICY_RULES_VERSION,
            decided_at=FIXED_TIME,
            operation_type="test.operation",
            adapter_type="test",
            execution_capabilities=(),
        )


@pytest.mark.parametrize(
    "task_type",
    ["agent_task", "analysis", "read_probe", "mock", "codex"],
)
@pytest.mark.parametrize(
    ("sandbox_capability", "profile_id"),
    [
        ("sandbox.read_only", GENERIC_CODEX_READ_ONLY_PROFILE),
        (
            "sandbox.workspace_write",
            GENERIC_CODEX_WORKSPACE_WRITE_PROFILE,
        ),
    ],
)
def test_generic_codex_is_always_high_owner_approval(
    task_type, sandbox_capability, profile_id
):
    context = make_context(
        task_type=task_type,
        execution_profile_id=profile_id,
        execution_capabilities=(
            GENERIC_CODEX_REQUIRED_CAPABILITIES | {sandbox_capability}
        ),
    )
    decision = run_policy(context)
    assert decision.risk is RiskLevel.HIGH
    assert decision.approval_required is True
    assert decision.approval_scope is ApprovalScope.OWNER
    assert decision.rule_id == "generic_agent_prompt"
    assert decision.rule_version == POLICY_RULES_VERSION
    assert decision.operation_type == GENERIC_AGENT_OPERATION
    assert decision.adapter_type == "codex"


def test_generic_codex_without_optional_sandbox_capability_remains_high():
    decision = run_policy(
        make_context(
            execution_capabilities=GENERIC_CODEX_REQUIRED_CAPABILITIES
        )
    )
    assert decision.risk is RiskLevel.HIGH
    assert decision.approval_required is True
    assert decision.rule_id == "generic_agent_prompt"


@pytest.mark.parametrize("app_env", ["development", "test"])
@pytest.mark.parametrize("profile_id", [None, MOCK_PROFILE])
def test_mock_low_risk_requires_exact_non_production_profile(
    app_env, profile_id
):
    decision = run_policy(
        make_context(
            task_type="mock",
            operation_type=MOCK_OPERATION,
            adapter_type="mock",
            execution_profile_id=profile_id,
            execution_capabilities=MOCK_CAPABILITIES,
            app_env=app_env,
        )
    )
    assert decision.risk is RiskLevel.LOW
    assert decision.approval_required is False
    assert decision.approval_scope is ApprovalScope.NONE
    assert decision.rule_id == "registered_mock_only"
    assert decision.execution_capabilities == (
        "mock.deterministic_no_external_io",
    )


@pytest.mark.parametrize(
    ("overrides", "expected_rule"),
    [
        ({"app_env": "production"}, "mock_production_forbidden"),
        (
            {
                "execution_capabilities": MOCK_CAPABILITIES
                | {"unknown.capability"}
            },
            "unknown_capability",
        ),
        (
            {
                "execution_capabilities": MOCK_CAPABILITIES
                | {"project.cwd_access"}
            },
            "capability_profile_mismatch",
        ),
        (
            {"execution_capabilities": frozenset()},
            "missing_capabilities",
        ),
        ({"adapter_type": "codex"}, "operation_adapter_mismatch"),
        (
            {"execution_profile_id": GENERIC_CODEX_READ_ONLY_PROFILE},
            "execution_profile_mismatch",
        ),
    ],
)
def test_mock_profile_never_auto_approves_outside_exact_rule(
    overrides, expected_rule
):
    values = {
        "task_type": "mock",
        "operation_type": MOCK_OPERATION,
        "adapter_type": "mock",
        "execution_profile_id": None,
        "execution_capabilities": MOCK_CAPABILITIES,
        "app_env": "development",
    }
    values.update(overrides)
    decision = run_policy(make_context(**values))
    assert decision.risk is RiskLevel.HIGH
    assert decision.approval_required is True
    assert decision.approval_scope is ApprovalScope.OWNER
    assert decision.rule_id == expected_rule


def test_task_type_mock_alone_or_task_type_codex_does_not_select_adapter():
    mock_label_with_codex = run_policy(
        make_context(task_type="mock")
    )
    assert mock_label_with_codex.risk is RiskLevel.HIGH
    assert mock_label_with_codex.rule_id == "generic_agent_prompt"

    codex_label_with_mock = run_policy(
        make_context(
            task_type="codex",
            operation_type=MOCK_OPERATION,
            adapter_type="mock",
            execution_capabilities=MOCK_CAPABILITIES,
            app_env="test",
        )
    )
    assert codex_label_with_mock.risk is RiskLevel.LOW
    assert codex_label_with_mock.rule_id == "registered_mock_only"
    assert codex_label_with_mock.adapter_type == "mock"


@pytest.mark.parametrize(
    ("overrides", "expected_rule"),
    [
        ({"operation_type": "unknown.operation"}, "unknown_operation"),
        ({"adapter_type": "claude_code"}, "unknown_adapter"),
        ({"operation_type": None}, "missing_operation"),
        ({"adapter_type": None}, "missing_adapter"),
        ({"execution_capabilities": frozenset()}, "missing_capabilities"),
        ({"task_type": "unregistered_task"}, "unknown_task_type"),
        ({"app_env": "staging"}, "invalid_environment"),
        (
            {
                "operation_type": MOCK_OPERATION,
                "execution_capabilities": MOCK_CAPABILITIES,
            },
            "operation_adapter_mismatch",
        ),
        (
            {"execution_capabilities": {"unknown.capability"}},
            "unknown_capability",
        ),
        (
            {
                "execution_capabilities": (
                    GENERIC_CODEX_REQUIRED_CAPABILITIES
                    - {"project.cwd_access"}
                )
            },
            "incomplete_capability_profile",
        ),
        (
            {
                "execution_capabilities": (
                    GENERIC_CODEX_REQUIRED_CAPABILITIES
                    | {"mock.deterministic_no_external_io"}
                )
            },
            "unknown_capability_profile_member",
        ),
        (
            {
                "execution_capabilities": (
                    GENERIC_CODEX_REQUIRED_CAPABILITIES
                    | {
                        "sandbox.read_only",
                        "sandbox.workspace_write",
                    }
                )
            },
            "conflicting_capabilities",
        ),
        (
            {
                "execution_profile_id": GENERIC_CODEX_WORKSPACE_WRITE_PROFILE,
                "execution_capabilities": (
                    GENERIC_CODEX_REQUIRED_CAPABILITIES
                    | {"sandbox.read_only"}
                ),
            },
            "execution_profile_mismatch",
        ),
    ],
)
def test_unknown_missing_or_conflicting_context_fails_closed(
    overrides, expected_rule
):
    values = {
        "task_type": "agent_task",
        "operation_type": GENERIC_AGENT_OPERATION,
        "adapter_type": "codex",
        "execution_profile_id": GENERIC_CODEX_READ_ONLY_PROFILE,
        "execution_capabilities": (
            GENERIC_CODEX_REQUIRED_CAPABILITIES | {"sandbox.read_only"}
        ),
        "app_env": "development",
    }
    values.update(overrides)
    decision = run_policy(make_context(**values))
    assert decision.risk is RiskLevel.HIGH
    assert decision.approval_required is True
    assert decision.approval_scope is ApprovalScope.OWNER
    assert decision.rule_id == expected_rule
    assert decision.rule_version == POLICY_RULES_VERSION


def test_unexpected_engine_error_is_typed_and_fallback_is_static_high():
    def broken_clock():
        raise RuntimeError("secret exception detail")

    engine = PolicyEngine(clock=broken_clock)
    context = make_context()
    with pytest.raises(PolicyEvaluationError) as error:
        engine.evaluate(context)
    assert str(error.value) == "Policy evaluation failed"
    assert "secret exception detail" not in str(error.value)

    fallback = engine.fail_closed_decision(context)
    assert fallback.risk is RiskLevel.HIGH
    assert fallback.approval_required is True
    assert fallback.approval_scope is ApprovalScope.OWNER
    assert fallback.rule_id == "policy_engine_fail_closed"
    assert fallback.rule_version == POLICY_RULES_VERSION
    assert "secret exception detail" not in fallback.to_json()

    empty_fallback = PolicyEngine(clock=fixed_clock).fail_closed_decision(None)
    assert empty_fallback.operation_type == "unknown"
    assert empty_fallback.adapter_type == "unknown"
    assert empty_fallback.execution_capabilities == ()


def test_policy_is_prompt_independent_and_context_has_no_prompt_field():
    field_names = {
        field.name for field in dataclasses.fields(PolicyContext)
    }
    assert {
        "prompt",
        "description",
        "approval_required",
        "policy_risk",
        "password",
        "token",
        "api_key",
        "cookie",
    }.isdisjoint(field_names)
    with pytest.raises(TypeError):
        make_context(prompt="do not modify files")

    first = run_policy(make_context(task_type="analysis"))
    second = run_policy(make_context(task_type="analysis"))
    assert first == second
    assert first.rule_id == "generic_agent_prompt"
    assert first.risk is RiskLevel.HIGH


def test_decision_contains_only_structured_non_secret_data():
    decision = run_policy(
        make_context(
            task_type="analysis",
            execution_profile_id=GENERIC_CODEX_READ_ONLY_PROFILE,
            execution_capabilities=(
                GENERIC_CODEX_REQUIRED_CAPABILITIES | {"sandbox.read_only"}
            ),
        )
    )
    payload = decision.to_dict()
    assert set(payload) == {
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
    serialized = decision.to_json().lower()
    for forbidden in (
        "password",
        "api_key",
        "session_token",
        "csrf_token",
        "cookie",
        "do not modify files",
    ):
        assert forbidden not in serialized


def test_policy_engine_has_no_io_settings_or_adapter_side_effects(monkeypatch):
    def forbidden(*_args, **_kwargs):
        raise AssertionError("side effect attempted")

    monkeypatch.setattr(sqlite3, "connect", forbidden)
    monkeypatch.setattr(socket, "create_connection", forbidden)
    monkeypatch.setattr(builtins, "open", forbidden)
    monkeypatch.setattr(os, "getenv", forbidden)
    monkeypatch.setattr("backend.settings.get_settings", forbidden)
    monkeypatch.setattr(
        "backend.adapters.codex_adapter.CodexAdapter.execute", forbidden
    )
    decision = PolicyEngine(clock=fixed_clock).evaluate(make_context())
    assert decision.risk is RiskLevel.HIGH
    assert decision.rule_id == "generic_agent_prompt"


def test_process_environment_does_not_change_decision(monkeypatch):
    engine = PolicyEngine(clock=fixed_clock)
    context = make_context(
        execution_capabilities=(
            GENERIC_CODEX_REQUIRED_CAPABILITIES | {"sandbox.read_only"}
        )
    )
    monkeypatch.setenv("REMOTE_AGENT_CODEX_SANDBOX", "read-only")
    first = engine.evaluate(context)
    monkeypatch.setenv("REMOTE_AGENT_CODEX_SANDBOX", "workspace-write")
    second = engine.evaluate(context)
    assert first == second
    assert first.risk is RiskLevel.HIGH

    monkeypatch.setenv("REMOTE_AGENT_CODEX_PROVIDER", "openai")
    mock_first = engine.evaluate(
        make_context(
            task_type="mock",
            operation_type=MOCK_OPERATION,
            adapter_type="mock",
            execution_capabilities=MOCK_CAPABILITIES,
            app_env="test",
        )
    )
    monkeypatch.setenv("REMOTE_AGENT_CODEX_PROVIDER", "deepseek")
    mock_second = engine.evaluate(
        make_context(
            task_type="mock",
            operation_type=MOCK_OPERATION,
            adapter_type="mock",
            execution_capabilities=MOCK_CAPABILITIES,
            app_env="test",
        )
    )
    assert mock_first == mock_second
    assert mock_first.risk is RiskLevel.LOW
    assert mock_first.adapter_type == "mock"


def test_context_and_decision_are_immutable():
    context = make_context()
    decision = run_policy(context)
    with pytest.raises(dataclasses.FrozenInstanceError):
        context.app_env = "production"
    with pytest.raises(dataclasses.FrozenInstanceError):
        decision.approval_required = False
    assert context.execution_capabilities == frozenset(
        GENERIC_CODEX_REQUIRED_CAPABILITIES | {"sandbox.read_only"}
    )
    assert GENERIC_CODEX_RULE.risk is RiskLevel.HIGH
    assert MOCK_RULE.risk is RiskLevel.LOW
    assert "mock" in KNOWN_TASK_TYPES
