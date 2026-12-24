from uuid import uuid4

import pytest
from sqlalchemy import event, func, select

from backend.hpc.hpc_task_service import HpcTaskService
from backend.security.policy_engine import (
    HPC_SLURM_ADAPTER,
    HPC_SLURM_CAPABILITIES,
    HPC_SLURM_OPERATION,
    HPC_SLURM_PROFILE,
    HPC_SLURM_RULE,
    ApprovalScope,
    RiskLevel,
)
from backend.security.policy_runtime import (
    PolicyExecutionError,
    RuntimeExecutionProfile,
    parse_policy_decision,
    resolve_execution_profile,
    validate_task_for_execution,
)
from backend.services.approval_service import ApprovalService
from backend.services.conversation_service import ConversationService
from backend.services.conversation_message_service import (
    ConversationMessageService,
)
from backend.services.errors import DomainError
from backend.services.task_service import TaskService
from backend.services.task_state_machine import TaskStateMachine
from backend.settings import Settings
from backend.storage.models import (
    Approval,
    ConversationMessage,
    HpcJob,
    HpcJobSpec,
    SessionRecord,
    Task,
    TaskEvent,
    Worker,
)
from backend.storage.models.base import utc_now
from backend.workers.scheduler import Scheduler


REMOTE_ROOT = "/share/home/zhangkun/RemoteAgent"


def _settings(
    tmp_path,
    *,
    remote_root=REMOTE_ROOT,
    runtime_mode="disabled",
):
    return Settings(
        _env_file=None,
        app_env="test",
        worker_adapter="mock",
        conversation_workspace_root=str(tmp_path / "workspaces"),
        hpc_remote_root=remote_root,
        hpc_runtime_mode=runtime_mode,
    )


def _job_spec(suffix: str = "job") -> HpcJobSpec:
    directory = f"{REMOTE_ROOT}/runs/{suffix}"
    return HpcJobSpec(
        remote_workdir=directory,
        script_path=f"{directory}/run.sbatch",
        stdout_path=f"{directory}/stdout.log",
        stderr_path=f"{directory}/stderr.log",
    )


def _conversation(db, user):
    return ConversationService(db).create(user, title="HPC Test")


def _create_hpc_turn(db, user, settings, conversation, **overrides):
    payload = {
        "content": "Submit the registered HPC validation script",
        "client_message_id": f"hpc-{uuid4()}",
        "hpc_job_spec": _job_spec(),
    }
    payload.update(overrides)
    return HpcTaskService(db, settings=settings).create_for_conversation(
        user,
        conversation.id,
        **payload,
    )


def _hpc_profile():
    return RuntimeExecutionProfile(
        app_env="test",
        adapter_type=HPC_SLURM_ADAPTER,
        execution_profile_id=HPC_SLURM_PROFILE,
        execution_capabilities=HPC_SLURM_CAPABILITIES,
    )


def test_hpc_task_creation_is_atomic_and_requires_owner_approval(
    db,
    user,
    tmp_path,
):
    settings = _settings(tmp_path)
    conversation = _conversation(db, user)

    turn = _create_hpc_turn(db, user, settings, conversation)
    task = db.get(Task, turn.task_id)
    approval = db.get(Approval, turn.approval_id)
    job = db.scalar(select(HpcJob).where(HpcJob.task_id == task.id))
    session = db.get(SessionRecord, task.session_id)
    messages = list(
        db.scalars(
            select(ConversationMessage)
            .where(
                ConversationMessage.conversation_id == conversation.id
            )
            .order_by(ConversationMessage.sequence)
        )
    )

    assert turn.created is True
    assert task.execution_backend == "hpc"
    assert task.task_type == "hpc_slurm"
    assert task.agent_type is None
    assert task.project_id is None
    assert task.status == "pending_approval"
    assert session is not None
    assert session.conversation_id == conversation.id
    assert session.project_id is None
    assert approval is not None
    assert approval.status == "pending"
    assert approval.requested_by == user.id
    assert approval.request_details["conversation_id"] == str(
        conversation.id
    )
    assert job is not None
    assert job.state == "pending_submit"
    assert job.slurm_job_id is None
    assert job.job_name == f"ra-{task.id.hex[:24]}"
    assert job.remote_workdir == _job_spec().remote_workdir
    assert [message.sequence for message in messages] == [1, 2]
    assert [(message.role, message.status) for message in messages] == [
        ("user", "completed"),
        ("assistant", "pending"),
    ]
    assert messages[0].task_id == task.id
    assert messages[1].task_id == task.id

    decision = parse_policy_decision(task.policy_decision_json)
    assert decision.rule_id == HPC_SLURM_RULE.rule_id
    assert decision.operation_type == HPC_SLURM_OPERATION
    assert decision.adapter_type == HPC_SLURM_ADAPTER
    assert decision.execution_profile_id == HPC_SLURM_PROFILE
    assert frozenset(decision.execution_capabilities) == HPC_SLURM_CAPABILITIES
    assert decision.risk is RiskLevel.HIGH
    assert decision.approval_required is True
    assert decision.approval_scope is ApprovalScope.OWNER

    with pytest.raises(PolicyExecutionError) as error:
        validate_task_for_execution(db, task, _hpc_profile())
    assert error.value.code == "approved_owner_approval_missing"

    ApprovalService(db).decide(
        user,
        approval.id,
        approve=True,
        reason="Reviewed HPC execution",
    )
    db.refresh(task)
    assert task.status == "queued"
    assert validate_task_for_execution(
        db,
        task,
        _hpc_profile(),
    ).rule_id == HPC_SLURM_RULE.rule_id

    event_types = [
        item.event_type
        for item in db.scalars(
            select(TaskEvent)
            .where(TaskEvent.task_id == task.id)
            .order_by(TaskEvent.sequence)
        )
    ]
    assert event_types == [
        "task.created",
        "task.policy_decision",
        "task.approval_requested",
        "task.approval_approved",
        "task.queued",
    ]


def test_hpc_task_creation_rolls_back_on_hpc_job_insert_failure(
    db,
    engine,
    user,
    tmp_path,
):
    settings = _settings(tmp_path)
    conversation = _conversation(db, user)
    db.commit()

    def fail_insert(_mapper, _connection, target):
        raise RuntimeError("injected hpc job failure")

    event.listen(HpcJob, "before_insert", fail_insert)
    try:
        with pytest.raises(RuntimeError, match="injected"):
            _create_hpc_turn(
                db,
                user,
                settings,
                conversation,
            )
    finally:
        event.remove(HpcJob, "before_insert", fail_insert)

    for model in (
        Task,
        Approval,
        HpcJob,
        ConversationMessage,
        SessionRecord,
    ):
        assert db.scalar(select(func.count()).select_from(model)) == 0


def test_hpc_task_creation_rejects_remote_paths_outside_root(
    db,
    user,
    tmp_path,
):
    settings = _settings(tmp_path)
    conversation = _conversation(db, user)
    invalid = HpcJobSpec(
        remote_workdir="/share/home/zhangkun/other/job",
        script_path="/share/home/zhangkun/other/job/run.sbatch",
        stdout_path="/share/home/zhangkun/other/job/stdout.log",
        stderr_path="/share/home/zhangkun/other/job/stderr.log",
    )

    with pytest.raises(DomainError) as error:
        _create_hpc_turn(
            db,
            user,
            settings,
            conversation,
            hpc_job_spec=invalid,
        )
    assert error.value.status_code == 422
    assert db.scalar(select(func.count()).select_from(Task)) == 0
    assert db.scalar(select(func.count()).select_from(Approval)) == 0
    assert db.scalar(select(func.count()).select_from(HpcJob)) == 0
    assert (
        db.scalar(select(func.count()).select_from(ConversationMessage))
        == 0
    )


def test_hpc_idempotent_replay_requires_matching_backend_and_job_spec(
    db,
    user,
    tmp_path,
):
    settings = _settings(tmp_path)
    conversation = _conversation(db, user)
    client_message_id = f"hpc-replay-{uuid4()}"
    first = _create_hpc_turn(
        db,
        user,
        settings,
        conversation,
        client_message_id=client_message_id,
    )
    replay = _create_hpc_turn(
        db,
        user,
        settings,
        conversation,
        client_message_id=client_message_id,
    )
    assert replay.created is False
    assert replay.task_id == first.task_id

    with pytest.raises(DomainError) as spec_error:
        _create_hpc_turn(
            db,
            user,
            settings,
            conversation,
            client_message_id=client_message_id,
            hpc_job_spec=_job_spec("other"),
        )
    assert spec_error.value.detail == "idempotency_conflict"

    with pytest.raises(DomainError) as backend_error:
        ConversationMessageService(db, settings=settings).append_user_message(
            user,
            conversation.id,
            content="Submit the registered HPC validation script",
            client_message_id=client_message_id,
        )
    assert backend_error.value.detail == "idempotency_conflict"
    assert db.scalar(select(func.count()).select_from(Task)) == 1
    assert db.scalar(select(func.count()).select_from(HpcJob)) == 1


def test_hpc_task_creation_fails_closed_without_remote_root(
    db,
    user,
    tmp_path,
):
    settings = _settings(tmp_path, remote_root=None)
    conversation = _conversation(db, user)
    with pytest.raises(DomainError) as error:
        _create_hpc_turn(db, user, settings, conversation)
    assert error.value.status_code == 503
    assert db.scalar(select(func.count()).select_from(Task)) == 0


def test_approval_rejection_cancels_hpc_job_and_projects_terminal_message(
    db,
    user,
    tmp_path,
):
    settings = _settings(tmp_path)
    conversation = _conversation(db, user)
    turn = _create_hpc_turn(db, user, settings, conversation)

    ApprovalService(db).decide(
        user,
        turn.approval_id,
        approve=False,
        reason="Rejected for test",
    )
    db.refresh(turn.task)
    db.refresh(turn.assistant_message)
    job = db.scalar(select(HpcJob).where(HpcJob.task_id == turn.task_id))

    assert turn.task.status == "cancelled"
    assert job is not None
    assert job.state == "cancelled"
    assert job.finished_at is not None
    assert turn.assistant_message.status == "cancelled"
    assert turn.assistant_message.content == "任务已取消。"
    event_types = [
        item.event_type
        for item in db.scalars(
            select(TaskEvent)
            .where(TaskEvent.task_id == turn.task_id)
            .order_by(TaskEvent.sequence)
        )
    ]
    assert event_types[-2:] == [
        "task.approval_rejected",
        "task.cancelled",
    ]


@pytest.mark.parametrize("approve_first", [False, True])
def test_hpc_cancel_before_remote_submission_is_local_and_consistent(
    db,
    user,
    tmp_path,
    approve_first,
):
    settings = _settings(tmp_path)
    conversation = _conversation(db, user)
    turn = _create_hpc_turn(db, user, settings, conversation)
    if approve_first:
        ApprovalService(db).decide(
            user,
            turn.approval_id,
            approve=True,
            reason="Approved",
        )

    TaskService(db, settings).cancel(user, turn.task_id)
    db.refresh(turn.task)
    db.refresh(turn.approval)
    db.refresh(turn.assistant_message)
    job = db.scalar(select(HpcJob).where(HpcJob.task_id == turn.task_id))

    assert turn.task.status == "cancelled"
    assert job is not None
    assert job.state == "cancelled"
    assert job.claim_owner is None
    assert job.claim_token is None
    assert job.lease_expires_at is None
    assert turn.assistant_message.status == "cancelled"
    if approve_first:
        assert turn.approval.status == "approved"
    else:
        assert turn.approval.status == "expired"


def _idle_worker(db):
    worker = Worker(
        worker_id=f"local-worker-{uuid4().hex}",
        instance_id=uuid4(),
        status="idle",
        last_heartbeat=utc_now(),
    )
    db.add(worker)
    db.commit()
    return worker


@pytest.mark.parametrize(
    "runtime_mode",
    ["disabled", "staging_only", "submit"],
)
def test_scheduler_skips_hpc_task_and_claims_local_task(
    db,
    user,
    tmp_path,
    runtime_mode,
):
    settings = _settings(
        tmp_path,
        runtime_mode=runtime_mode,
    )
    conversation = _conversation(db, user)
    turn = _create_hpc_turn(db, user, settings, conversation)
    ApprovalService(db).decide(
        user,
        turn.approval_id,
        approve=True,
        reason="Approved",
    )
    local_settings = Settings(
        _env_file=None,
        app_env="test",
        worker_adapter="mock",
    )
    local = TaskService(db, local_settings).create_registered_mock_task(
        user,
        project_id=None,
        session_id=turn.task.session_id,
        task_type="mock",
        description="Local task must remain schedulable",
        priority=5,
        timeout_seconds=30,
    )
    worker = _idle_worker(db)

    claim = Scheduler(
        db,
        resolve_execution_profile(
            local_settings,
            access_scope="workspace",
        ),
    ).claim_next(worker.worker_id, worker.instance_id)

    assert claim is not None
    assert claim.task_id == local.id
    db.refresh(turn.task)
    assert turn.task.status == "queued"
    assert db.get(Task, local.id).status == "running"

    second_worker = _idle_worker(db)
    assert Scheduler(
        db,
        resolve_execution_profile(
            local_settings,
            access_scope="workspace",
        ),
    ).claim_next(
        second_worker.worker_id,
        second_worker.instance_id,
    ) is None


def test_running_hpc_task_does_not_occupy_local_scheduler_slot(
    db,
    user,
    tmp_path,
):
    settings = _settings(tmp_path)
    conversation = _conversation(db, user)
    turn = _create_hpc_turn(db, user, settings, conversation)
    ApprovalService(db).decide(
        user,
        turn.approval_id,
        approve=True,
        reason="Approved",
    )
    TaskStateMachine(db).transition(
        turn.task_id,
        "running",
        "task.started",
    )
    local_settings = Settings(
        _env_file=None,
        app_env="test",
        worker_adapter="mock",
    )
    local = TaskService(db, local_settings).create_registered_mock_task(
        user,
        project_id=None,
        session_id=turn.task.session_id,
        task_type="mock",
        description="Local task after HPC running",
        priority=5,
        timeout_seconds=30,
    )
    worker = _idle_worker(db)

    claim = Scheduler(
        db,
        resolve_execution_profile(
            local_settings,
            access_scope="workspace",
        ),
    ).claim_next(worker.worker_id, worker.instance_id)

    assert claim is not None
    assert claim.task_id == local.id


def test_queued_failure_transition_remains_forbidden_for_local_tasks(
    db,
    user,
    tmp_path,
):
    settings = _settings(tmp_path)
    conversation = _conversation(db, user)
    hpc_turn = _create_hpc_turn(db, user, settings, conversation)
    local_settings = Settings(
        _env_file=None,
        app_env="test",
        worker_adapter="mock",
    )
    local = TaskService(db, local_settings).create_registered_mock_task(
        user,
        project_id=None,
        session_id=hpc_turn.task.session_id,
        task_type="mock",
        description="Local queued task",
        priority=5,
        timeout_seconds=30,
    )

    with pytest.raises(DomainError) as error:
        TaskStateMachine(db).transition(
            local.id,
            "failed",
            "task.failed",
        )
    assert error.value.status_code == 409
