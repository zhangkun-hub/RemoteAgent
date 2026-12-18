import asyncio
import inspect
from uuid import uuid4

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import func, select
from sqlalchemy.orm import sessionmaker

from backend.adapters.mock_adapter import MockAdapter
from backend.adapters.codex_adapter import CodexAdapter
from backend.api.dependencies import AuthContext, get_current_auth_context
from backend.api.routes import tasks as task_routes
from backend.main import app
from backend.security.policy_engine import (
    GENERIC_CODEX_READ_ONLY_PROFILE,
    GENERIC_CODEX_WORKSPACE_WRITE_PROFILE,
    POLICY_RULES_VERSION,
    ApprovalScope,
    PolicyEngine,
    PolicyEvaluationError,
    RiskLevel,
)
from backend.security.policy_runtime import (
    RuntimeExecutionProfile,
    parse_policy_decision,
    resolve_execution_profile,
)
from backend.services.approval_service import ApprovalService
from backend.services.errors import DomainError
from backend.services.task_service import TaskService
from backend.services.task_state_machine import TaskStateMachine
from backend.settings import Settings
from backend.storage.database import get_db
from backend.storage.models import (
    Approval,
    Task,
    TaskEvent,
    Worker as WorkerRecord,
)
from backend.storage.models.base import utc_now
from backend.workers.scheduler import Scheduler
from backend.workers.worker import Worker

GENERIC_SETTINGS = Settings(
    app_env="development",
    worker_adapter="codex",
    codex_sandbox="read-only",
)
MOCK_SETTINGS = Settings(
    app_env="test",
    worker_adapter="mock",
    codex_sandbox="read-only",
)


def generic_task(
    db,
    user,
    project,
    remote_session,
    *,
    task_type="agent_task",
    description="Inspect repository",
):
    return TaskService(db, GENERIC_SETTINGS).create(
        user,
        project_id=project.id,
        session_id=remote_session.id,
        agent_type="codex",
        task_type=task_type,
        description=description,
        priority=5,
        timeout_seconds=60,
    )


def mock_task(db, user, project, remote_session, *, description="mock"):
    return TaskService(db, MOCK_SETTINGS).create_registered_mock_task(
        user,
        project_id=project.id,
        session_id=remote_session.id,
        task_type="mock",
        description=description,
        priority=5,
        timeout_seconds=30,
    )


def add_worker_record(db, *, worker_id=None, instance_id=None):
    record = WorkerRecord(
        worker_id=worker_id or f"policy-{uuid4().hex}",
        instance_id=instance_id or uuid4(),
        status="idle",
        current_task_id=None,
        last_heartbeat=utc_now(),
    )
    db.add(record)
    db.commit()
    return record


def approve_task(db, user, task):
    if db.scalar(select(Task).where(Task.id == task.id)) is None:
        db.add(task)
        db.flush()
    approval = db.scalar(
        select(Approval).where(Approval.task_id == task.id)
    )
    assert approval is not None
    ApprovalService(db).decide(
        user, approval.id, approve=True, reason="reviewed"
    )
    db.commit()


def event_types(db, task):
    return [
        item.event_type
        for item in db.scalars(
            select(TaskEvent)
            .where(TaskEvent.task_id == task.id)
            .order_by(TaskEvent.sequence)
        )
    ]


def test_task_service_create_has_no_approval_boolean_parameter():
    parameters = inspect.signature(TaskService.create).parameters
    assert "approval_required" not in parameters
    assert "operation_type" not in parameters
    assert "policy_decision" not in parameters


def test_runtime_profile_uses_actual_adapter_and_its_sandbox_not_task_claims():
    configured_read_only = Settings(
        app_env="development",
        worker_adapter="codex",
        codex_sandbox="read-only",
    )
    actual_codex = CodexAdapter(
        None,
        configured_read_only,
        sandbox="workspace-write",
    )
    codex_profile = resolve_execution_profile(
        configured_read_only, adapter=actual_codex
    )
    assert codex_profile.adapter_type == "codex"
    assert (
        codex_profile.execution_profile_id
        == GENERIC_CODEX_WORKSPACE_WRITE_PROFILE
    )
    assert "sandbox.workspace_write" in codex_profile.execution_capabilities

    mock_profile = resolve_execution_profile(
        configured_read_only, adapter=MockAdapter()
    )
    assert mock_profile.adapter_type == "mock"
    assert mock_profile.execution_profile_id == "mock.deterministic"
    assert mock_profile.execution_capabilities == frozenset(
        {"mock.deterministic_no_external_io"}
    )


@pytest.mark.parametrize("task_type", ["agent_task", "analysis", "read_probe", "mock"])
def test_generic_task_creation_persists_high_owner_decision(
    db, user, project, remote_session, task_type
):
    task = generic_task(
        db,
        user,
        project,
        remote_session,
        task_type=task_type,
    )
    db.refresh(task)
    assert task.status == "pending_approval"
    decision = parse_policy_decision(task.policy_decision_json)
    assert decision.risk is RiskLevel.HIGH
    assert decision.approval_required is True
    assert decision.approval_scope is ApprovalScope.OWNER
    assert decision.rule_id == "generic_agent_prompt"
    assert decision.rule_version == POLICY_RULES_VERSION
    assert decision.operation_type == "agent.generic_prompt"
    assert decision.adapter_type == "codex"
    assert decision.execution_profile_id == GENERIC_CODEX_READ_ONLY_PROFILE

    approval = db.scalar(
        select(Approval).where(Approval.task_id == task.id)
    )
    assert approval is not None
    assert approval.status == "pending"
    assert approval.approval_type == "task_execution"
    assert approval.request_details["policy"]["risk"] == "high"
    assert approval.request_details["policy"]["rule_id"] == "generic_agent_prompt"
    assert event_types(db, task) == [
        "task.created",
        "task.policy_decision",
        "task.approval_requested",
    ]


def test_registered_mock_task_low_risk_is_queued_without_approval(
    db, user, project, remote_session
):
    task = mock_task(db, user, project, remote_session)
    db.refresh(task)
    decision = parse_policy_decision(task.policy_decision_json)
    assert task.status == "queued"
    assert task.queued_at is not None
    assert decision.risk is RiskLevel.LOW
    assert decision.approval_required is False
    assert decision.approval_scope is ApprovalScope.NONE
    assert decision.rule_id == "registered_mock_only"
    assert decision.operation_type == "mock.execute"
    assert decision.adapter_type == "mock"
    assert db.scalar(
        select(func.count())
        .select_from(Approval)
        .where(Approval.task_id == task.id)
    ) == 0
    assert event_types(db, task) == [
        "task.created",
        "task.policy_decision",
        "task.queued",
    ]


@pytest.mark.parametrize(
    "runtime_settings",
    [
        Settings(app_env="production", worker_adapter="mock"),
        Settings(app_env="test", worker_adapter="codex"),
    ],
)
def test_internal_mock_entry_fails_closed_when_profile_does_not_match(
    db, user, project, remote_session, runtime_settings
):
    task = TaskService(db, runtime_settings).create_registered_mock_task(
        user,
        project_id=project.id,
        session_id=remote_session.id,
        description="mock profile mismatch",
        priority=5,
        timeout_seconds=30,
    )
    db.refresh(task)
    decision = parse_policy_decision(task.policy_decision_json)
    assert task.status == "pending_approval"
    assert decision.risk is RiskLevel.HIGH
    assert decision.approval_required is True
    assert decision.approval_scope is ApprovalScope.OWNER
    assert decision.rule_id in {
        "mock_production_forbidden",
        "operation_adapter_mismatch",
    }
    assert db.scalar(
        select(func.count())
        .select_from(Approval)
        .where(Approval.task_id == task.id)
    ) == 1


class RaisingPolicyEngine(PolicyEngine):
    def evaluate(self, context):
        raise PolicyEvaluationError("sensitive internal detail")


def test_policy_evaluation_error_uses_and_persists_static_fallback(
    db, user, project, remote_session
):
    service = TaskService(
        db,
        GENERIC_SETTINGS,
        policy_engine=RaisingPolicyEngine(),
    )
    task = service.create(
        user,
        project_id=project.id,
        session_id=remote_session.id,
        agent_type="codex",
        task_type="agent_task",
        description="fallback test",
        priority=5,
        timeout_seconds=30,
    )
    db.refresh(task)
    decision = parse_policy_decision(task.policy_decision_json)
    assert task.status == "pending_approval"
    assert decision.risk is RiskLevel.HIGH
    assert decision.approval_required is True
    assert decision.approval_scope is ApprovalScope.OWNER
    assert decision.rule_id == "policy_engine_fail_closed"
    assert decision.operation_type == "unknown"
    assert decision.adapter_type == "unknown"
    assert "sensitive internal detail" not in str(task.policy_decision_json)
    assert "sensitive internal detail" not in str(
        [event.metadata_json for event in db.scalars(select(TaskEvent))]
    )

    approval = db.scalar(
        select(Approval).where(Approval.task_id == task.id)
    )
    assert approval is not None
    with pytest.raises(DomainError) as error:
        ApprovalService(db).decide(
            user,
            approval.id,
            approve=True,
            reason="attempt fallback approval",
        )
    assert error.value.status_code == 409
    assert error.value.detail == "unsupported_policy_rule"
    db.refresh(approval)
    db.refresh(task)
    assert approval.status == "pending"
    assert task.status == "pending_approval"
    assert task.policy_decision_json == decision.to_dict()


def test_policy_context_construction_error_uses_static_fallback(
    db, user, project, remote_session, monkeypatch
):
    def fail_context(*_args, **_kwargs):
        raise PolicyEvaluationError("secret context construction detail")

    monkeypatch.setattr(
        "backend.services.task_service.build_policy_context",
        fail_context,
    )
    task = generic_task(db, user, project, remote_session)
    db.refresh(task)
    decision = parse_policy_decision(task.policy_decision_json)
    assert decision.rule_id == "policy_engine_fail_closed"
    assert decision.risk is RiskLevel.HIGH
    assert "secret context construction detail" not in str(
        task.policy_decision_json
    )


@pytest.mark.parametrize("action", ["reject", "cancel"])
def test_fallback_task_can_still_be_rejected_or_cancelled(
    db, user, project, remote_session, action
):
    service = TaskService(
        db,
        GENERIC_SETTINGS,
        policy_engine=RaisingPolicyEngine(),
    )
    task = service.create(
        user,
        project_id=project.id,
        session_id=remote_session.id,
        agent_type="codex",
        task_type="agent_task",
        description="fallback terminal path",
        priority=5,
        timeout_seconds=30,
    )
    before = dict(task.policy_decision_json)
    approval = db.scalar(
        select(Approval).where(Approval.task_id == task.id)
    )
    if action == "reject":
        ApprovalService(db).decide(
            user,
            approval.id,
            approve=False,
            reason="cannot approve fallback",
        )
        db.commit()
        db.refresh(approval)
        assert approval.status == "rejected"
    else:
        TaskService(db, GENERIC_SETTINGS).cancel(user, task.id)
        db.commit()
        db.refresh(approval)
        assert approval.status == "expired"
    db.refresh(task)
    assert task.status == "cancelled"
    assert task.policy_decision_json == before


@pytest.mark.parametrize(
    "failed_event",
    ["task.policy_decision", "task.approval_requested"],
)
def test_policy_persistence_failure_rolls_back_task_events_and_approval(
    db, user, project, remote_session, monkeypatch, failed_event
):
    import backend.services.task_service as module

    original = module.append_event

    def fail_event(db_session, task, event_type, *args, **kwargs):
        if event_type == failed_event:
            raise RuntimeError("simulated policy persistence failure")
        return original(db_session, task, event_type, *args, **kwargs)

    monkeypatch.setattr(module, "append_event", fail_event)
    with pytest.raises(RuntimeError, match="simulated policy"):
        generic_task(db, user, project, remote_session)
    db.rollback()
    assert db.scalar(select(func.count()).select_from(Task)) == 0
    assert db.scalar(select(func.count()).select_from(Approval)) == 0
    assert db.scalar(select(func.count()).select_from(TaskEvent)) == 0


def test_owner_approval_queues_task_without_changing_decision(
    db, user, project, remote_session
):
    task = generic_task(db, user, project, remote_session)
    before = dict(task.policy_decision_json)
    approve_task(db, user, task)
    db.refresh(task)
    assert task.status == "queued"
    assert task.policy_decision_json == before


def test_pending_task_cannot_bypass_approval_via_state_machine(
    db, user, project, remote_session
):
    task = generic_task(db, user, project, remote_session)
    with pytest.raises(DomainError) as error:
        TaskStateMachine(db).transition(
            task.id, "queued", "task.queued"
        )
    assert error.value.status_code == 409
    db.refresh(task)
    assert task.status == "pending_approval"


def test_state_machine_requires_matching_approved_owner_approval(
    db, user, project, remote_session
):
    task = generic_task(db, user, project, remote_session)
    other = generic_task(
        db,
        user,
        project,
        remote_session,
        description="other task",
    )
    approval = db.scalar(
        select(Approval).where(Approval.task_id == other.id)
    )
    ApprovalService(db).decide(
        user, approval.id, approve=True, reason="other task"
    )
    db.commit()
    with pytest.raises(DomainError) as error:
        TaskStateMachine(db).transition(
            task.id, "queued", "task.queued"
        )
    assert error.value.status_code == 409
    db.refresh(task)
    assert task.status == "pending_approval"


def test_rejected_approval_cancels_and_cannot_queue(
    db, user, project, remote_session
):
    task = generic_task(db, user, project, remote_session)
    approval = db.scalar(
        select(Approval).where(Approval.task_id == task.id)
    )
    ApprovalService(db).decide(
        user, approval.id, approve=False, reason="unsafe"
    )
    db.commit()
    db.refresh(task)
    assert task.status == "cancelled"
    assert approval.status == "rejected"
    with pytest.raises(DomainError):
        TaskStateMachine(db).transition(
            task.id, "queued", "task.queued"
        )


def test_critical_or_low_decisions_cannot_be_owner_approved(
    db, user, project, remote_session
):
    task = generic_task(db, user, project, remote_session)
    critical = dict(task.policy_decision_json)
    critical.update(
        {
            "risk": "critical",
            "approval_scope": "owner_and_admin",
        }
    )
    task.policy_decision_json = critical
    db.commit()
    approval = db.scalar(
        select(Approval).where(Approval.task_id == task.id)
    )
    with pytest.raises(DomainError) as error:
        ApprovalService(db).decide(
            user, approval.id, approve=True, reason="try"
        )
    assert error.value.status_code == 409
    db.refresh(task)
    assert task.status == "pending_approval"
    assert task.policy_decision_json == critical

    mock = mock_task(db, user, project, remote_session, description="low")
    approval_row = Approval(
        task_id=mock.id,
        approval_type="task_execution",
        status="pending",
        requested_by=user.id,
        request_details={},
    )
    mock.status = "pending_approval"
    db.add(approval_row)
    db.commit()
    with pytest.raises(DomainError) as low_error:
        ApprovalService(db).decide(
            user, approval_row.id, approve=True, reason="invalid"
        )
    assert low_error.value.status_code == 409


@pytest.mark.parametrize(
    ("required", "use_valid_decision", "expected_code"),
    [
        (True, False, "policy_decision_missing"),
        (False, True, "policy_decision_marker_inconsistent"),
    ],
)
def test_approval_rejects_inconsistent_policy_marker_combinations(
    db,
    user,
    project,
    remote_session,
    required,
    use_valid_decision,
    expected_code,
):
    if use_valid_decision:
        task = generic_task(db, user, project, remote_session)
        task.policy_decision_required = False
        approval = db.scalar(
            select(Approval).where(Approval.task_id == task.id)
        )
        db.commit()
    else:
        task = Task(
            user_id=user.id,
            project_id=project.id,
            session_id=remote_session.id,
            task_type="agent_task",
            description="missing policy decision",
            status="pending_approval",
            priority=5,
            policy_decision_required=required,
        )
        db.add(task)
        db.flush()
        approval = Approval(
            task_id=task.id,
            approval_type="task_execution",
            status="pending",
            requested_by=user.id,
            request_details={},
        )
        db.add(approval)
        db.commit()

    with pytest.raises(DomainError) as error:
        ApprovalService(db).decide(
            user, approval.id, approve=True, reason="invalid marker"
        )
    assert error.value.status_code == 409
    assert error.value.detail == expected_code
    db.refresh(task)
    db.refresh(approval)
    assert task.status == "pending_approval"
    assert approval.status == "pending"


def test_scheduler_claims_approved_generic_and_low_mock_tasks(
    db, user, project, remote_session
):
    task = generic_task(db, user, project, remote_session)
    approve_task(db, user, task)
    worker = add_worker_record(db)
    profile = resolve_execution_profile(GENERIC_SETTINGS)
    claim = Scheduler(db, runtime_profile=profile).claim_next(
        worker.worker_id, worker.instance_id
    )
    assert claim is not None and claim.task_id == task.id


def test_scheduler_claims_valid_low_mock_task_and_blocks_unapproved_high_task(
    db, user, project, remote_session
):
    low = mock_task(db, user, project, remote_session)
    worker = add_worker_record(db)
    profile = resolve_execution_profile(MOCK_SETTINGS)
    claim = Scheduler(db, runtime_profile=profile).claim_next(
        worker.worker_id, worker.instance_id
    )
    assert claim is not None and claim.task_id == low.id
    low.status = "succeeded"
    low.finished_at = utc_now()
    db.commit()

    high = generic_task(
        db,
        user,
        project,
        remote_session,
        description="unapproved high",
    )
    high.status = "queued"
    high.queued_at = utc_now()
    db.commit()
    worker2 = add_worker_record(db)
    claim2 = Scheduler(
        db, runtime_profile=resolve_execution_profile(GENERIC_SETTINGS)
    ).claim_next(worker2.worker_id, worker2.instance_id)
    assert claim2 is None
    db.refresh(high)
    assert high.status == "queued"
    assert "task.policy_execution_blocked" in event_types(db, high)


def _mutate_decision(task, **values):
    snapshot = dict(task.policy_decision_json)
    snapshot.update(values)
    task.policy_decision_json = snapshot


@pytest.mark.parametrize(
    ("mutation", "reason_code"),
    [
        ({"risk": "low", "approval_required": True}, "policy_decision_invalid"),
        ({"rule_version": "policy-rules-999"}, "unsupported_rule_version"),
        ({"adapter_type": "codex"}, "policy_decision_contradiction"),
        ({"execution_profile_id": GENERIC_CODEX_WORKSPACE_WRITE_PROFILE}, "policy_decision_contradiction"),
        ({"execution_capabilities": ["sandbox.workspace_write"]}, "policy_decision_contradiction"),
    ],
)
def test_scheduler_blocks_corrupt_or_contradictory_decisions(
    db, user, project, remote_session, mutation, reason_code
):
    task = mock_task(db, user, project, remote_session)
    _mutate_decision(task, **mutation)
    db.commit()
    worker = add_worker_record(db)
    assert (
        Scheduler(
            db, runtime_profile=resolve_execution_profile(MOCK_SETTINGS)
        ).claim_next(worker.worker_id, worker.instance_id)
        is None
    )
    db.refresh(task)
    event = db.scalar(
        select(TaskEvent).where(
            TaskEvent.task_id == task.id,
            TaskEvent.event_type == "task.policy_execution_blocked",
        )
    )
    assert event is not None
    assert event.metadata_json["reason_code"] == reason_code
    assert task.status == "queued"


def test_scheduler_blocks_non_json_or_missing_policy_snapshot(
    db, user, project, remote_session
):
    task = mock_task(db, user, project, remote_session)
    task.policy_decision_json = "not-a-dict"
    db.commit()
    worker = add_worker_record(db)
    assert (
        Scheduler(
            db, runtime_profile=resolve_execution_profile(MOCK_SETTINGS)
        ).claim_next(worker.worker_id, worker.instance_id)
        is None
    )
    event = db.scalar(
        select(TaskEvent).where(
            TaskEvent.task_id == task.id,
            TaskEvent.event_type == "task.policy_execution_blocked",
        )
    )
    assert event.metadata_json["reason_code"] == "policy_decision_invalid"


def test_scheduler_blocks_new_task_missing_decision_even_with_approved_approval(
    db, user, project, remote_session
):
    task = Task(
        user_id=user.id,
        project_id=project.id,
        session_id=remote_session.id,
        task_type="agent_task",
        description="new task missing decision",
        status="queued",
        priority=5,
        queued_at=utc_now(),
    )
    db.add(task)
    db.flush()
    db.add(
        Approval(
            task_id=task.id,
            approval_type="task_execution",
            status="approved",
            requested_by=user.id,
            reviewed_by=user.id,
            reviewed_at=utc_now(),
            request_details={},
        )
    )
    db.commit()
    db.refresh(task)
    assert task.policy_decision_required is True
    assert task.policy_decision_json is None

    worker = add_worker_record(db)
    assert (
        Scheduler(
            db, runtime_profile=resolve_execution_profile(GENERIC_SETTINGS)
        ).claim_next(worker.worker_id, worker.instance_id)
        is None
    )
    event = db.scalar(
        select(TaskEvent).where(
            TaskEvent.task_id == task.id,
            TaskEvent.event_type == "task.policy_execution_blocked",
        )
    )
    assert event.metadata_json["reason_code"] == "policy_decision_missing"
    db.refresh(task)
    assert task.status == "queued"
    assert task.policy_decision_json is None


def test_scheduler_blocks_legacy_false_marker_with_non_null_decision(
    db, user, project, remote_session
):
    task = mock_task(db, user, project, remote_session)
    task.policy_decision_required = False
    db.commit()
    worker = add_worker_record(db)
    assert (
        Scheduler(
            db, runtime_profile=resolve_execution_profile(MOCK_SETTINGS)
        ).claim_next(worker.worker_id, worker.instance_id)
        is None
    )
    event = db.scalar(
        select(TaskEvent).where(
            TaskEvent.task_id == task.id,
            TaskEvent.event_type == "task.policy_execution_blocked",
        )
    )
    assert event.metadata_json["reason_code"] == (
        "policy_decision_marker_inconsistent"
    )
    db.refresh(task)
    assert task.status == "queued"


def test_scheduler_records_blocked_candidate_and_claims_next_valid_task(
    db, user, project, remote_session
):
    blocked = generic_task(
        db,
        user,
        project,
        remote_session,
        description="blocked higher priority",
    )
    blocked.status = "queued"
    blocked.priority = 9
    blocked.queued_at = utc_now()
    valid = mock_task(
        db,
        user,
        project,
        remote_session,
        description="valid lower priority",
    )
    valid.priority = 1
    db.commit()

    worker = add_worker_record(db)
    claim = Scheduler(
        db, runtime_profile=resolve_execution_profile(MOCK_SETTINGS)
    ).claim_next(worker.worker_id, worker.instance_id)
    assert claim is not None and claim.task_id == valid.id
    db.refresh(blocked)
    db.refresh(valid)
    assert blocked.status == "queued"
    assert valid.status == "running"
    assert "task.policy_execution_blocked" in event_types(db, blocked)


def test_scheduler_blocks_runtime_adapter_profile_and_capability_mismatch(
    db, user, project, remote_session
):
    task = generic_task(db, user, project, remote_session)
    approve_task(db, user, task)
    worker = add_worker_record(db)
    workspace = resolve_execution_profile(
        Settings(
            app_env="development",
            worker_adapter="codex",
            codex_sandbox="workspace-write",
        )
    )
    assert (
        Scheduler(db, runtime_profile=workspace).claim_next(
            worker.worker_id, worker.instance_id
        )
        is None
    )
    event = db.scalar(
        select(TaskEvent).where(
            TaskEvent.task_id == task.id,
            TaskEvent.event_type == "task.policy_execution_blocked",
        )
    )
    assert event.metadata_json["reason_code"] == "runtime_profile_mismatch"

    second = generic_task(
        db,
        user,
        project,
        remote_session,
        description="capability mismatch",
    )
    approve_task(db, user, second)
    worker2 = add_worker_record(db)
    bad_caps = RuntimeExecutionProfile(
        app_env="development",
        adapter_type="codex",
        execution_profile_id=GENERIC_CODEX_READ_ONLY_PROFILE,
        execution_capabilities=frozenset({"sandbox.workspace_write"}),
    )
    assert (
        Scheduler(db, runtime_profile=bad_caps).claim_next(
            worker2.worker_id, worker2.instance_id
        )
        is None
    )
    blocked = db.scalar(
        select(TaskEvent).where(
            TaskEvent.task_id == second.id,
            TaskEvent.event_type == "task.policy_execution_blocked",
        )
    )
    assert blocked.metadata_json["reason_code"] == "runtime_capability_mismatch"

    third = generic_task(
        db,
        user,
        project,
        remote_session,
        description="adapter mismatch",
    )
    approve_task(db, user, third)
    worker3 = add_worker_record(db)
    assert (
        Scheduler(
            db, runtime_profile=resolve_execution_profile(MOCK_SETTINGS)
        ).claim_next(worker3.worker_id, worker3.instance_id)
        is None
    )
    adapter_block = db.scalar(
        select(TaskEvent).where(
            TaskEvent.task_id == third.id,
            TaskEvent.event_type == "task.policy_execution_blocked",
        )
    )
    assert adapter_block.metadata_json["reason_code"] == "runtime_adapter_mismatch"


@pytest.mark.parametrize(
    "runtime_settings",
    [
        Settings(
            app_env="development",
            worker_adapter="codex",
            codex_sandbox="read-only",
        ),
        Settings(
            app_env="development",
            worker_adapter="codex",
            codex_sandbox="workspace-write",
        ),
    ],
    ids=["read-only", "workspace-write"],
)
def test_scheduler_blocks_legacy_null_policy_even_with_approved_approval(
    db, user, project, remote_session, runtime_settings
):
    legacy = Task(
        user_id=user.id,
        project_id=project.id,
        session_id=remote_session.id,
        task_type="agent_task",
        description="legacy approved",
        status="queued",
        priority=5,
        queued_at=utc_now(),
        policy_decision_json=None,
        policy_decision_required=False,
    )
    db.add(legacy)
    db.flush()
    db.add(
        Approval(
            task_id=legacy.id,
            approval_type="task_execution",
            status="approved",
            requested_by=user.id,
            reviewed_by=user.id,
            reviewed_at=utc_now(),
            request_details={},
        )
    )
    db.commit()
    worker = add_worker_record(db)
    assert (
        Scheduler(
            db,
            runtime_profile=resolve_execution_profile(runtime_settings),
        ).claim_next(worker.worker_id, worker.instance_id)
        is None
    )
    db.refresh(legacy)
    assert legacy.status == "queued"
    assert legacy.policy_decision_json is None
    assert "task.policy_decision" not in event_types(db, legacy)
    event = db.scalar(
        select(TaskEvent).where(
            TaskEvent.task_id == legacy.id,
            TaskEvent.event_type == "task.policy_execution_blocked",
        )
    )
    assert event.metadata_json["reason_code"] == (
        "legacy_policy_context_unverified"
    )


@pytest.mark.parametrize("status", ["missing", "rejected"])
def test_scheduler_blocks_legacy_null_policy_without_valid_approval(
    db, user, project, remote_session, status
):
    task = Task(
        user_id=user.id,
        project_id=project.id,
        session_id=remote_session.id,
        task_type="agent_task",
        description="legacy blocked",
        status="queued",
        priority=5,
        queued_at=utc_now(),
        policy_decision_required=False,
    )
    db.add(task)
    db.flush()
    if status == "rejected":
        db.add(
            Approval(
                task_id=task.id,
                approval_type="task_execution",
                status="rejected",
                requested_by=user.id,
                reviewed_by=user.id,
                reviewed_at=utc_now(),
                request_details={},
            )
        )
    db.commit()
    worker = add_worker_record(db)
    assert (
        Scheduler(
            db, runtime_profile=resolve_execution_profile(GENERIC_SETTINGS)
        ).claim_next(worker.worker_id, worker.instance_id)
        is None
    )
    db.refresh(task)
    assert task.policy_decision_json is None
    assert task.status == "queued"
    event = db.scalar(
        select(TaskEvent).where(
            TaskEvent.task_id == task.id,
            TaskEvent.event_type == "task.policy_execution_blocked",
        )
    )
    assert event.metadata_json["reason_code"] == (
        "legacy_policy_context_unverified"
    )


def test_historical_pending_cannot_be_approved_but_can_reject_or_cancel(
    db, user, project, remote_session
):
    task = Task(
        user_id=user.id,
        project_id=project.id,
        session_id=remote_session.id,
        task_type="agent_task",
        description="legacy pending",
        status="pending_approval",
        priority=5,
        policy_decision_required=False,
    )
    db.add(task)
    db.flush()
    approval = Approval(
        task_id=task.id,
        approval_type="task_execution",
        status="pending",
        requested_by=user.id,
        request_details={},
    )
    db.add(approval)
    db.commit()
    with pytest.raises(DomainError) as error:
        ApprovalService(db).decide(
            user, approval.id, approve=True, reason="legacy approved"
        )
    assert error.value.status_code == 409
    assert error.value.detail == "legacy_policy_context_unverified"
    db.refresh(task)
    db.refresh(approval)
    assert task.status == "pending_approval"
    assert approval.status == "pending"
    assert task.policy_decision_json is None

    ApprovalService(db).decide(
        user, approval.id, approve=False, reason="legacy rejected"
    )
    db.commit()
    db.refresh(task)
    db.refresh(approval)
    assert task.status == "cancelled"
    assert approval.status == "rejected"
    assert task.policy_decision_json is None

    second = Task(
        user_id=user.id,
        project_id=project.id,
        session_id=remote_session.id,
        task_type="agent_task",
        description="legacy pending cancel",
        status="pending_approval",
        priority=5,
        policy_decision_required=False,
    )
    db.add(second)
    db.flush()
    second_approval = Approval(
        task_id=second.id,
        approval_type="task_execution",
        status="pending",
        requested_by=user.id,
        request_details={},
    )
    db.add(second_approval)
    db.commit()
    TaskService(db).cancel(user, second.id)
    db.commit()
    db.refresh(second)
    db.refresh(second_approval)
    assert second.status == "cancelled"
    assert second_approval.status == "expired"
    assert second.policy_decision_json is None


def test_state_machine_rejects_legacy_task_even_with_approved_approval(
    db, user, project, remote_session
):
    task = Task(
        user_id=user.id,
        project_id=project.id,
        session_id=remote_session.id,
        task_type="agent_task",
        description="legacy approved bypass attempt",
        status="pending_approval",
        priority=5,
        policy_decision_required=False,
    )
    db.add(task)
    db.flush()
    db.add(
        Approval(
            task_id=task.id,
            approval_type="task_execution",
            status="approved",
            requested_by=user.id,
            reviewed_by=user.id,
            reviewed_at=utc_now(),
            request_details={},
        )
    )
    db.commit()
    with pytest.raises(DomainError) as error:
        TaskStateMachine(db).transition(
            task.id, "queued", "task.queued"
        )
    assert error.value.status_code == 409
    assert error.value.detail == "legacy_policy_context_unverified"
    db.refresh(task)
    assert task.status == "pending_approval"
    assert task.policy_decision_json is None


class CountingMockAdapter(MockAdapter):
    def __init__(self):
        super().__init__(progress_interval=0.01, poll_interval=0.001)
        self.execute_calls = 0

    def execute(self, *args, **kwargs):
        self.execute_calls += 1
        return super().execute(*args, **kwargs)


class CountingCodexAdapter(CodexAdapter):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.execute_calls = 0

    def execute(self, *args, **kwargs):
        self.execute_calls += 1
        return super().execute(*args, **kwargs)


class NoopSupervisor:
    def assert_ready(self):
        return None


def test_scheduler_blocks_fallback_task_without_adapter_execution_and_continues(
    db, user, project, remote_session
):
    service = TaskService(
        db,
        GENERIC_SETTINGS,
        policy_engine=RaisingPolicyEngine(),
    )
    fallback = service.create(
        user,
        project_id=project.id,
        session_id=remote_session.id,
        agent_type="codex",
        task_type="agent_task",
        description="fallback queued manually",
        priority=5,
        timeout_seconds=30,
    )
    fallback.status = "queued"
    fallback.queued_at = utc_now()
    db.commit()
    decision_before = dict(fallback.policy_decision_json)

    factory = sessionmaker(bind=db.get_bind(), expire_on_commit=False)
    adapter = CountingMockAdapter()
    worker = Worker(
        factory,
        MOCK_SETTINGS,
        adapter=adapter,
        process_supervisor=NoopSupervisor(),
        worker_id=f"fallback-{uuid4().hex}",
    )
    db.add(
        WorkerRecord(
            worker_id=worker.worker_id,
            instance_id=worker.instance_id,
            status="idle",
            current_task_id=None,
            last_heartbeat=utc_now(),
        )
    )
    db.commit()
    worker._started = True

    assert worker.run_once() is False
    assert worker.run_once() is False
    assert adapter.execute_calls == 0
    db.refresh(fallback)
    assert fallback.status == "queued"
    assert fallback.policy_decision_json == decision_before
    events = list(
        db.scalars(
            select(TaskEvent).where(
                TaskEvent.task_id == fallback.id,
                TaskEvent.event_type == "task.policy_execution_blocked",
            )
        )
    )
    assert len(events) == 1
    assert events[0].metadata_json["reason_code"] == "unsupported_policy_rule"
    assert "execution.created" not in event_types(db, fallback)
    record = db.scalar(
        select(WorkerRecord).where(
            WorkerRecord.worker_id == worker.worker_id
        )
    )
    assert record.current_task_id is None
    assert record.status == "idle"

    valid = mock_task(
        db, user, project, remote_session, description="valid after fallback"
    )
    claim = Scheduler(
        db, runtime_profile=resolve_execution_profile(MOCK_SETTINGS)
    ).claim_next(worker.worker_id, worker.instance_id)
    assert claim is not None and claim.task_id == valid.id
    assert fallback.status == "queued"


@pytest.mark.parametrize("sandbox", ["read-only", "workspace-write"])
def test_worker_blocks_legacy_task_in_any_current_codex_sandbox(
    db, user, project, remote_session, sandbox
):
    legacy = Task(
        user_id=user.id,
        project_id=project.id,
        session_id=remote_session.id,
        task_type="agent_task",
        description="legacy worker path",
        status="queued",
        priority=5,
        queued_at=utc_now(),
        policy_decision_required=False,
    )
    db.add(legacy)
    db.flush()
    db.add(
        Approval(
            task_id=legacy.id,
            approval_type="task_execution",
            status="approved",
            requested_by=user.id,
            reviewed_by=user.id,
            reviewed_at=utc_now(),
            request_details={},
        )
    )
    db.commit()

    settings = Settings(
        app_env="development",
        worker_adapter="codex",
        codex_sandbox=sandbox,
    )
    factory = sessionmaker(bind=db.get_bind(), expire_on_commit=False)
    adapter = CountingCodexAdapter(
        factory,
        settings,
        sandbox=sandbox,
    )
    worker = Worker(
        factory,
        settings,
        adapter=adapter,
        process_supervisor=NoopSupervisor(),
        worker_id=f"legacy-{sandbox}-{uuid4().hex}",
    )
    db.add(
        WorkerRecord(
            worker_id=worker.worker_id,
            instance_id=worker.instance_id,
            status="idle",
            current_task_id=None,
            last_heartbeat=utc_now(),
        )
    )
    db.commit()
    worker._started = True
    assert worker.run_once() is False
    assert worker.run_once() is False
    assert adapter.execute_calls == 0
    db.refresh(legacy)
    assert legacy.status == "queued"
    assert legacy.policy_decision_json is None
    assert "execution.created" not in event_types(db, legacy)
    blocked = list(
        db.scalars(
            select(TaskEvent).where(
                TaskEvent.task_id == legacy.id,
                TaskEvent.event_type == "task.policy_execution_blocked",
            )
        )
    )
    assert len(blocked) == 1
    assert blocked[0].metadata_json["reason_code"] == (
        "legacy_policy_context_unverified"
    )
    record = db.scalar(
        select(WorkerRecord).where(
            WorkerRecord.worker_id == worker.worker_id
        )
    )
    assert record.current_task_id is None
    assert record.status == "idle"
    assert db.scalar(
        select(func.count())
        .select_from(Task)
        .where(Task.project_id == project.id, Task.status == "running")
    ) == 0


def test_worker_blocks_invalid_policy_before_adapter_execute_and_audits_once(
    db, user, project, remote_session
):
    task = mock_task(db, user, project, remote_session)
    _mutate_decision(task, rule_version="policy-rules-999")
    db.commit()
    adapter = CountingMockAdapter()
    factory = sessionmaker(
        bind=db.get_bind(), expire_on_commit=False
    )
    worker = Worker(
        factory,
        MOCK_SETTINGS,
        adapter=adapter,
        process_supervisor=NoopSupervisor(),
        worker_id=f"blocked-{uuid4().hex}",
    )
    db.add(
        WorkerRecord(
            worker_id=worker.worker_id,
            instance_id=worker.instance_id,
            status="idle",
            current_task_id=None,
            last_heartbeat=utc_now(),
        )
    )
    db.commit()
    worker._started = True
    assert worker.run_once() is False
    assert adapter.execute_calls == 0
    assert worker.run_once() is False
    events = list(
        db.scalars(
            select(TaskEvent).where(
                TaskEvent.task_id == task.id,
                TaskEvent.event_type == "task.policy_execution_blocked",
            )
        )
    )
    assert len(events) == 1
    assert events[0].metadata_json["reason_code"] == "unsupported_rule_version"


@pytest.mark.parametrize(
    "field,value",
    [
        ("approval_required", False),
        ("policy_risk", "low"),
        ("policy_decision", {}),
        ("policy_decision_json", {}),
        ("approval_scope", "none"),
        ("operation_type", "mock.execute"),
        ("adapter_type", "mock"),
        ("execution_capabilities", ["mock.deterministic_no_external_io"]),
        ("execution_profile_id", "mock.deterministic"),
        ("app_env", "test"),
    ],
)
def test_task_api_rejects_client_policy_control_fields(
    db, user, project, remote_session, monkeypatch, field, value
):
    monkeypatch.setattr(task_routes, "get_settings", lambda: GENERIC_SETTINGS)

    def override_db():
        try:
            yield db
            db.commit()
        except Exception:
            db.rollback()
            raise

    app.dependency_overrides[get_db] = override_db
    app.dependency_overrides[get_current_auth_context] = lambda: AuthContext(
        user=user,
        auth_session=None,
        mode="development",
        csrf_token="test-csrf",
    )
    try:
        payload = {
            "project_id": str(project.id),
            "session_id": str(remote_session.id),
            "agent_type": "codex",
            "task_type": "analysis",
            "description": "client tries to control policy",
            field: value,
        }

        async def request():
            async with AsyncClient(
                transport=ASGITransport(app=app), base_url="http://test"
            ) as client:
                return await client.post(
                    "/api/tasks",
                    json=payload,
                    headers={"X-CSRF-Token": "test-csrf"},
                )

        assert asyncio.run(request()).status_code == 422
    finally:
        app.dependency_overrides.clear()


def test_task_api_preserves_normal_creation_and_returns_policy_snapshot(
    db, user, project, remote_session, monkeypatch
):
    monkeypatch.setattr(task_routes, "get_settings", lambda: GENERIC_SETTINGS)

    def override_db():
        try:
            yield db
            db.commit()
        except Exception:
            db.rollback()
            raise

    app.dependency_overrides[get_db] = override_db
    app.dependency_overrides[get_current_auth_context] = lambda: AuthContext(
        user=user,
        auth_session=None,
        mode="development",
        csrf_token="test-csrf",
    )
    try:
        async def request():
            async with AsyncClient(
                transport=ASGITransport(app=app), base_url="http://test"
            ) as client:
                return await client.post(
                    "/api/tasks",
                    json={
                        "project_id": str(project.id),
                        "session_id": str(remote_session.id),
                        "agent_type": "codex",
                        "task_type": "analysis",
                        "description": "normal task",
                    },
                    headers={"X-CSRF-Token": "test-csrf"},
                )

        response = asyncio.run(request())
        assert response.status_code == 201
        payload = response.json()
        assert payload["status"] == "pending_approval"
        assert payload["policy_decision_json"]["risk"] == "high"
        assert payload["policy_decision_json"]["approval_scope"] == "owner"
        assert payload["policy_decision_json"]["rule_id"] == "generic_agent_prompt"
    finally:
        app.dependency_overrides.clear()
