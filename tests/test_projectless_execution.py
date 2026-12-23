from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import func, select

from backend.adapters.base import AdapterResult
from backend.adapters.mock_adapter import MockAdapter
from backend.process.supervisor import ProcessSupervisor
from backend.security.policy_engine import (
    GENERIC_AGENT_OPERATION,
    PolicyContext,
    PolicyEngine,
)
from backend.security.policy_runtime import (
    parse_policy_decision,
    resolve_execution_profile,
)
from backend.services.approval_service import ApprovalService
from backend.services.conversation_message_service import (
    ConversationMessageService,
)
from backend.services.conversation_service import ConversationService
from backend.services.conversation_workspace_service import (
    ConversationWorkspaceService,
)
from backend.services.errors import DomainError
from backend.services.session_service import SessionService
from backend.services.task_service import TaskService
from backend.services.task_state_machine import TaskStateMachine
from backend.settings import Settings
from backend.storage.models import (
    AgentSession,
    Approval,
    Conversation,
    ConversationMessage,
    SessionRecord,
    Task,
    User,
    Worker as WorkerRecord,
)
from backend.storage.models.base import utc_now
from backend.workers.scheduler import ExecutionClaim, Scheduler
from backend.workers.worker import Worker


def _settings(tmp_path):
    return Settings(
        app_env="development",
        worker_adapter="codex",
        codex_sandbox="read-only",
        conversation_workspace_root=str(tmp_path / "workspaces"),
        worker_poll_interval=0.01,
        worker_heartbeat_interval=0.02,
        worker_stale_after=0.5,
    )


def _worker_file_store(tmp_path, settings):
    from sqlalchemy import create_engine, event
    from sqlalchemy.orm import sessionmaker

    from backend.storage.models import Base

    engine = create_engine(
        f"sqlite:///{(tmp_path / f'worker-{uuid4()}.db').as_posix()}",
        connect_args={"check_same_thread": False},
    )

    @event.listens_for(engine, "connect")
    def configure(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("PRAGMA busy_timeout=5000")

    Base.metadata.create_all(engine)
    factory = sessionmaker(
        bind=engine,
        expire_on_commit=False,
        autoflush=False,
    )
    with factory() as db:
        user = User(
            username=f"worker-boundary-{uuid4().hex}",
            display_name="Worker Boundary",
            status="active",
        )
        db.add(user)
        db.commit()
        conversation = ConversationService(db).create(
            user,
            title="Worker Boundary",
        )
        workspace = str(
            ConversationWorkspaceService(settings).ensure_workspace(
                conversation.id
            )
        )
        session = SessionService(db, settings).create_projectless(
            user,
            conversation_id=conversation.id,
            workspace_root=workspace,
        )
        task = TaskService(
            db,
            Settings(app_env="test", worker_adapter="mock"),
        ).create_registered_mock_task(
            user,
            project_id=None,
            session_id=session.id,
            task_type="mock",
            description="worker boundary task",
            priority=5,
            timeout_seconds=30,
        )
        ids = {
            "task_id": task.id,
            "conversation_id": conversation.id,
            "session_id": session.id,
        }
    return engine, factory, ids


def _append(db, user, conversation, settings, **overrides):
    payload = {
        "content": "Inspect this workspace read-only",
        "client_message_id": str(uuid4()),
    }
    payload.update(overrides)
    return ConversationMessageService(
        db,
        settings=settings,
    ).append_user_message(
        user,
        conversation.id,
        **payload,
    )


def _approve_and_finish(db, user, turn):
    ApprovalService(db).decide(
        user,
        turn.approval_id,
        approve=True,
        reason="Reviewed",
    )
    machine = TaskStateMachine(db)
    machine.transition(turn.task_id, "running", "task.started")
    task = db.get(Task, turn.task_id)
    task.final_answer = "completed"
    machine.transition(
        turn.task_id,
        "succeeded",
        "task.succeeded",
    )
    db.commit()


def test_projectless_workspace_uses_explicit_capability_and_fails_closed_on_conflict(
    tmp_path,
):
    settings = _settings(tmp_path)
    profile = resolve_execution_profile(
        settings,
        adapter=None,
        access_scope="workspace",
    )
    decision = PolicyEngine().evaluate(
        PolicyContext(
            task_type="agent_task",
            operation_type=GENERIC_AGENT_OPERATION,
            adapter_type=profile.adapter_type,
            execution_profile_id=profile.execution_profile_id,
            execution_capabilities=profile.execution_capabilities,
            app_env="development",
        )
    )
    assert decision.rule_id == "generic_agent_prompt"
    assert decision.approval_required is True
    assert decision.approval_scope.value == "owner"
    assert "workspace.cwd_access" in decision.execution_capabilities
    assert "project.cwd_access" not in decision.execution_capabilities

    conflicting = PolicyEngine().evaluate(
        PolicyContext(
            task_type="agent_task",
            operation_type=GENERIC_AGENT_OPERATION,
            adapter_type=profile.adapter_type,
            execution_profile_id=profile.execution_profile_id,
            execution_capabilities=(
                profile.execution_capabilities | {"project.cwd_access"}
            ),
            app_env="development",
        )
    )
    assert conflicting.rule_id == "conflicting_capabilities"
    assert conflicting.risk.value == "high"
    assert conflicting.approval_required is True


def test_first_projectless_turn_creates_workspace_session_task_and_approval(
    db,
    user,
    tmp_path,
):
    settings = _settings(tmp_path)
    conversation = ConversationService(db).create(user, title="Projectless")

    turn = _append(db, user, conversation, settings)

    session = db.scalar(
        select(SessionRecord).where(
            SessionRecord.conversation_id == conversation.id
        )
    )
    expected_workspace = (
        tmp_path / "workspaces" / str(conversation.id)
    ).resolve()
    assert session is not None
    assert session.project_id is None
    assert session.conversation_id == conversation.id
    assert session.workspace_root == str(expected_workspace)
    assert (expected_workspace / ".git").is_dir()
    assert db.scalar(select(func.count()).select_from(SessionRecord)) == 1
    task = db.get(Task, turn.task_id)
    assert task.project_id is None
    assert task.session_id == session.id
    assert task.status == "pending_approval"
    assert task.timeout_seconds == 300
    assert turn.user_message.task_id == task.id
    assert turn.assistant_message.task_id == task.id
    assert turn.user_message.status == "completed"
    assert turn.assistant_message.status == "pending"

    approval = db.get(Approval, turn.approval_id)
    assert approval.status == "pending"
    assert approval.request_details["project_id"] is None
    assert approval.request_details["workspace_scope"] == "conversation"
    assert approval.request_details["conversation_id"] == str(
        conversation.id
    )
    decision = parse_policy_decision(task.policy_decision_json)
    assert decision.rule_id == "generic_agent_prompt"
    assert decision.risk.value == "high"
    assert decision.approval_scope.value == "owner"
    assert "workspace.cwd_access" in decision.execution_capabilities
    assert "project.cwd_access" not in decision.execution_capabilities


def test_projectless_followup_reuses_single_session_and_workspace(
    db,
    user,
    tmp_path,
):
    settings = _settings(tmp_path)
    conversation = ConversationService(db).create(user)
    first = _append(
        db,
        user,
        conversation,
        settings,
        content="first turn",
        client_message_id="first-projectless",
    )
    _approve_and_finish(db, user, first)
    session_id = db.get(Task, first.task_id).session_id

    second = _append(
        db,
        user,
        conversation,
        settings,
        content="second turn",
        client_message_id="second-projectless",
    )

    first_task = db.get(Task, first.task_id)
    second_task = db.get(Task, second.task_id)
    assert first_task.project_id is None
    assert second_task.project_id is None
    assert second_task.session_id == session_id
    assert db.scalar(select(func.count()).select_from(SessionRecord)) == 1
    assert db.scalar(select(func.count()).select_from(Task)) == 2
    assert db.scalar(select(func.count()).select_from(Approval)) == 2
    session = db.get(SessionRecord, session_id)
    workspace = Path(session.workspace_root)
    assert workspace == (
        tmp_path / "workspaces" / str(conversation.id)
    ).resolve()
    assert (workspace / ".git").is_dir()


def test_projectless_workspace_creation_happens_outside_db_transaction(
    db,
    user,
    tmp_path,
):
    settings = _settings(tmp_path)
    conversation = ConversationService(db).create(user)
    real_workspace = ConversationWorkspaceService(settings)

    class InspectingWorkspace:
        def ensure_workspace(self, conversation_id):
            assert db.in_transaction() is False
            return real_workspace.ensure_workspace(conversation_id)

        def validate_existing_workspace(
            self,
            workspace_root,
            conversation_id,
        ):
            return real_workspace.validate_existing_workspace(
                workspace_root,
                conversation_id,
            )

    turn = ConversationMessageService(
        db,
        settings=settings,
        workspace_service=InspectingWorkspace(),
    ).append_user_message(
        user,
        conversation.id,
        content="outside transaction",
        client_message_id="outside-transaction",
    )
    assert db.get(Task, turn.task_id).project_id is None


def test_workspace_failure_leaves_no_projectless_session_or_turn(
    db,
    user,
    tmp_path,
):
    settings = _settings(tmp_path)
    conversation = ConversationService(db).create(user)

    class FailingWorkspace:
        def ensure_workspace(self, _conversation_id):
            raise DomainError(503, "workspace_unavailable")

        def validate_existing_workspace(
            self,
            _workspace_root,
            _conversation_id,
        ):
            raise AssertionError("validation should not be called")

    with pytest.raises(DomainError) as error:
        ConversationMessageService(
            db,
            settings=settings,
            workspace_service=FailingWorkspace(),
        ).append_user_message(
            user,
            conversation.id,
            content="will fail",
            client_message_id="workspace-failure",
        )
    assert error.value.status_code == 503
    assert error.value.detail == "workspace_unavailable"
    assert db.scalar(select(func.count()).select_from(SessionRecord)) == 0
    assert db.scalar(select(func.count()).select_from(Task)) == 0
    assert db.scalar(select(func.count()).select_from(Approval)) == 0
    assert db.scalar(
        select(func.count()).select_from(ConversationMessage)
    ) == 0
    assert db.get(type(conversation), conversation.id).last_message_at is None


def test_real_workspace_preparation_failure_keeps_database_clean(
    db,
    user,
    tmp_path,
):
    settings = _settings(tmp_path)
    conversation = ConversationService(db).create(user)
    target = tmp_path / "workspaces" / str(conversation.id)
    target.mkdir(parents=True)
    marker = target / "user-data.txt"
    marker.write_text("preserve me", encoding="utf-8")

    with pytest.raises(DomainError) as error:
        _append(
            db,
            user,
            conversation,
            settings,
            content="cannot prepare",
            client_message_id="real-prepare-failure",
        )
    assert error.value.status_code == 503
    assert marker.read_text(encoding="utf-8") == "preserve me"
    assert not (target / ".git").exists()
    assert db.scalar(select(func.count()).select_from(SessionRecord)) == 0
    assert db.scalar(select(func.count()).select_from(Task)) == 0
    assert db.scalar(select(func.count()).select_from(Approval)) == 0
    assert db.scalar(
        select(func.count()).select_from(ConversationMessage)
    ) == 0


def test_failed_turn_keeps_created_workspace_for_safe_retry(
    db,
    user,
    tmp_path,
):
    settings = _settings(tmp_path)
    conversation = ConversationService(db).create(user)

    class FailingTaskService:
        def create(self, *_args, **_kwargs):
            raise DomainError(409, "task creation failed")

    with pytest.raises(DomainError) as error:
        ConversationMessageService(
            db,
            settings=settings,
            task_service=FailingTaskService(),
        ).append_user_message(
            user,
            conversation.id,
            content="retry after rollback",
            client_message_id="retry-after-rollback",
        )
    assert error.value.status_code == 409
    workspace = (
        tmp_path / "workspaces" / str(conversation.id)
    ).resolve()
    assert (workspace / ".git").is_dir()
    assert db.scalar(select(func.count()).select_from(SessionRecord)) == 0
    assert db.scalar(select(func.count()).select_from(Task)) == 0
    assert db.scalar(
        select(func.count()).select_from(ConversationMessage)
    ) == 0

    retried = _append(
        db,
        user,
        conversation,
        settings,
        content="retry after rollback",
        client_message_id="retry-after-rollback",
    )
    session = db.scalar(
        select(SessionRecord).where(
            SessionRecord.conversation_id == conversation.id
        )
    )
    assert retried.created is True
    assert session is not None
    assert session.workspace_root == str(workspace)


def test_missing_existing_workspace_is_not_recreated_or_duplicated(
    db,
    user,
    tmp_path,
):
    settings = _settings(tmp_path)
    conversation = ConversationService(db).create(user)
    first = _append(
        db,
        user,
        conversation,
        settings,
        content="first turn",
        client_message_id="existing-workspace-first",
    )
    _approve_and_finish(db, user, first)
    session = db.scalar(
        select(SessionRecord).where(
            SessionRecord.conversation_id == conversation.id
        )
    )
    workspace = Path(session.workspace_root)
    moved = tmp_path / "moved-workspace"
    workspace.rename(moved)
    task_count = db.scalar(select(func.count()).select_from(Task))

    with pytest.raises(DomainError) as error:
        _append(
            db,
            user,
            conversation,
            settings,
            content="second turn",
            client_message_id="existing-workspace-second",
        )
    assert error.value.status_code == 503
    assert error.value.detail == "workspace_unavailable"
    assert not workspace.exists()
    assert db.scalar(select(func.count()).select_from(SessionRecord)) == 1
    assert db.scalar(select(func.count()).select_from(Task)) == task_count


def test_projectless_session_creation_is_idempotent_and_rejects_mismatch(
    db,
    user,
    tmp_path,
):
    settings = _settings(tmp_path)
    conversation = ConversationService(db).create(user)
    workspace = str(
        ConversationWorkspaceService(settings).ensure_workspace(
            conversation.id
        )
    )
    service = SessionService(db, settings)

    first = service.create_projectless(
        user,
        conversation_id=conversation.id,
        workspace_root=workspace,
    )
    second = service.create_projectless(
        user,
        conversation_id=conversation.id,
        workspace_root=workspace,
    )
    assert second.id == first.id
    assert db.scalar(select(func.count()).select_from(SessionRecord)) == 1

    with pytest.raises(DomainError) as error:
        service.create_projectless(
            user,
            conversation_id=conversation.id,
            workspace_root=str(tmp_path / "different"),
        )
    assert error.value.status_code == 503

    other_conversation = ConversationService(db).create(
        user,
        title="Other Conversation",
    )
    other_workspace = ConversationWorkspaceService(
        settings
    ).ensure_workspace(other_conversation.id)
    with pytest.raises(DomainError) as error:
        service.create_projectless(
            user,
            conversation_id=conversation.id,
            workspace_root=str(other_workspace),
        )
    assert error.value.status_code == 503
    assert db.scalar(
        select(func.count())
        .select_from(SessionRecord)
        .where(SessionRecord.conversation_id == other_conversation.id)
    ) == 0

    unmarked_conversation = ConversationService(db).create(
        user,
        title="Unmarked Conversation",
    )
    unmarked_workspace = ConversationWorkspaceService(
        settings
    ).ensure_workspace(unmarked_conversation.id)
    marker = (
        tmp_path
        / "workspaces"
        / ".remoteagent-workspace-markers"
        / f"{unmarked_conversation.id}.json"
    )
    marker.unlink()
    with pytest.raises(DomainError) as error:
        service.create_projectless(
            user,
            conversation_id=unmarked_conversation.id,
            workspace_root=str(unmarked_workspace),
        )
    assert error.value.status_code == 503
    assert db.scalar(
        select(func.count())
        .select_from(SessionRecord)
        .where(
            SessionRecord.conversation_id
            == unmarked_conversation.id
        )
    ) == 0

    with pytest.raises(DomainError) as error:
        service.create_agent_session(
            user,
            first.id,
            agent_type="codex",
            working_directory=str(tmp_path / "different"),
            native_session_id=None,
        )
    assert error.value.status_code == 503
    assert db.scalar(select(func.count()).select_from(AgentSession)) == 0

    agent = service.create_agent_session(
        user,
        first.id,
        agent_type="codex",
        working_directory=workspace,
        native_session_id=None,
    )
    assert agent.working_directory == workspace


def test_task_service_requires_projectless_or_project_session_consistency(
    db,
    user,
    project,
    remote_session,
    tmp_path,
):
    settings = _settings(tmp_path)
    with pytest.raises(DomainError) as error:
        TaskService(db, settings).create(
            user,
            project_id=None,
            session_id=remote_session.id,
            agent_type="codex",
            task_type="agent_task",
            description="wrong session type",
            priority=5,
            timeout_seconds=300,
        )
    assert error.value.status_code == 409
    assert db.scalar(select(func.count()).select_from(Task)) == 0

    conversation = ConversationService(db).create(user)
    workspace = str(
        ConversationWorkspaceService(settings).ensure_workspace(
            conversation.id
        )
    )
    projectless_session = SessionService(
        db,
        settings,
    ).create_projectless(
        user,
        conversation_id=conversation.id,
        workspace_root=workspace,
    )
    task = TaskService(db, settings).create(
        user,
        project_id=None,
        session_id=projectless_session.id,
        agent_type="codex",
        task_type="agent_task",
        description="valid projectless task",
        priority=5,
        timeout_seconds=300,
    )
    assert task.project_id is None
    assert task.session_id == projectless_session.id
    assert task.status == "pending_approval"


def _add_idle_worker(db, worker_id):
    now = utc_now()
    worker = WorkerRecord(
        worker_id=worker_id,
        instance_id=uuid4(),
        status="idle",
        current_task_id=None,
        started_at=now,
        last_heartbeat=now,
    )
    db.add(worker)
    db.commit()
    return worker


def test_scheduler_claims_projectless_task_and_serializes_by_session(
    db,
    user,
    tmp_path,
):
    settings = _settings(tmp_path)
    conversation = ConversationService(db).create(user)
    workspace = str(
        ConversationWorkspaceService(settings).ensure_workspace(
            conversation.id
        )
    )
    session = SessionService(db, settings).create_projectless(
        user,
        conversation_id=conversation.id,
        workspace_root=workspace,
    )
    task_service = TaskService(db, settings)
    first = task_service.create(
        user,
        project_id=None,
        session_id=session.id,
        agent_type="codex",
        task_type="agent_task",
        description="first",
        priority=5,
        timeout_seconds=300,
    )
    second = task_service.create(
        user,
        project_id=None,
        session_id=session.id,
        agent_type="codex",
        task_type="agent_task",
        description="second",
        priority=4,
        timeout_seconds=300,
    )
    for task in (first, second):
        approval = db.scalar(
            select(Approval).where(Approval.task_id == task.id)
        )
        ApprovalService(db).decide(
            user,
            approval.id,
            approve=True,
            reason="approved",
        )
    worker1 = _add_idle_worker(db, f"projectless-{uuid4().hex}")
    worker2 = _add_idle_worker(db, f"projectless-{uuid4().hex}")
    profile = resolve_execution_profile(settings)

    claim1 = Scheduler(db, runtime_profile=profile).claim_next(
        worker1.worker_id,
        worker1.instance_id,
    )
    assert claim1 is not None
    assert db.get(Task, claim1.task_id).project_id is None
    assert Scheduler(db, runtime_profile=profile).claim_next(
        worker2.worker_id,
        worker2.instance_id,
    ) is None

    TaskStateMachine(db).transition(
        claim1.task_id,
        "succeeded",
        "task.succeeded",
    )
    claim2 = Scheduler(db, runtime_profile=profile).claim_next(
        worker2.worker_id,
        worker2.instance_id,
    )
    assert claim2 is not None
    assert claim2.task_id != claim1.task_id


def test_scheduler_allows_independent_projectless_conversations(
    db,
    user,
    tmp_path,
):
    settings = _settings(tmp_path)
    task_service = TaskService(db, settings)
    task_ids = []
    for index in range(2):
        conversation = ConversationService(db).create(
            user,
            title=f"Independent {index}",
        )
        workspace = str(
            ConversationWorkspaceService(settings).ensure_workspace(
                conversation.id
            )
        )
        session = SessionService(db, settings).create_projectless(
            user,
            conversation_id=conversation.id,
            workspace_root=workspace,
        )
        task = task_service.create(
            user,
            project_id=None,
            session_id=session.id,
            agent_type="codex",
            task_type="agent_task",
            description=f"task {index}",
            priority=5,
            timeout_seconds=300,
        )
        approval = db.scalar(
            select(Approval).where(Approval.task_id == task.id)
        )
        ApprovalService(db).decide(
            user,
            approval.id,
            approve=True,
            reason="approved",
        )
        task_ids.append(task.id)
    worker1 = _add_idle_worker(db, f"independent-{uuid4().hex}")
    worker2 = _add_idle_worker(db, f"independent-{uuid4().hex}")
    profile = resolve_execution_profile(settings)

    claim1 = Scheduler(db, runtime_profile=profile).claim_next(
        worker1.worker_id,
        worker1.instance_id,
    )
    claim2 = Scheduler(db, runtime_profile=profile).claim_next(
        worker2.worker_id,
        worker2.instance_id,
    )

    assert claim1 is not None and claim2 is not None
    assert {claim1.task_id, claim2.task_id} == set(task_ids)


def test_worker_passes_projectless_session_workspace_to_adapter(
    tmp_path,
):
    from sqlalchemy import create_engine, event
    from sqlalchemy.orm import sessionmaker

    from backend.storage.models import Base, User

    settings = _settings(tmp_path)
    settings.app_env = "test"
    settings.worker_adapter = "mock"
    engine = create_engine(
        f"sqlite:///{(tmp_path / 'projectless-worker.db').as_posix()}",
        connect_args={"check_same_thread": False},
    )

    @event.listens_for(engine, "connect")
    def configure(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("PRAGMA busy_timeout=5000")

    Base.metadata.create_all(engine)
    factory = sessionmaker(
        bind=engine,
        expire_on_commit=False,
        autoflush=False,
    )
    captured = []

    class CapturingAdapter(MockAdapter):
        def execute(
            self,
            task,
            *,
            emit,
            cancellation_requested,
            process_supervisor,
        ):
            captured.append(task)
            return AdapterResult(True, "projectless mock completed")

    try:
        with factory() as db:
            user = User(
                username=f"projectless-{uuid4().hex}",
                display_name="Projectless Worker",
                status="active",
            )
            db.add(user)
            db.commit()
            conversation = ConversationService(db).create(user)
            workspace = str(
                ConversationWorkspaceService(settings).ensure_workspace(
                    conversation.id
                )
            )
            session = SessionService(db, settings).create_projectless(
                user,
                conversation_id=conversation.id,
                workspace_root=workspace,
            )
            task = TaskService(
                db,
                Settings(app_env="test", worker_adapter="mock"),
            ).create_registered_mock_task(
                user,
                project_id=None,
                session_id=session.id,
                task_type="mock",
                description="projectless mock task",
                priority=5,
                timeout_seconds=30,
            )
            task_id = task.id

        worker = Worker(
            factory,
            settings,
            adapter=CapturingAdapter(progress_interval=0.01),
            process_supervisor=ProcessSupervisor(),
            worker_id=f"projectless-worker-{uuid4().hex}",
        )
        worker.start()
        try:
            assert worker.run_once() is True
            with factory() as db:
                existing_user = db.get(
                    User,
                    db.scalar(
                        select(Task.user_id).where(Task.id == task_id)
                    ),
                )
                invalid_conversation = ConversationService(db).create(
                    existing_user,
                    title="Invalid workspace",
                )
                invalid_session = SessionRecord(
                    user_id=existing_user.id,
                    project_id=None,
                    conversation_id=invalid_conversation.id,
                    workspace_root=str(
                        tmp_path / "missing-workspace"
                    ),
                    title="Invalid workspace",
                    status="active",
                )
                db.add(invalid_session)
                db.commit()
                invalid_task = TaskService(
                    db,
                    Settings(app_env="test", worker_adapter="mock"),
                ).create_registered_mock_task(
                    existing_user,
                    project_id=None,
                    session_id=invalid_session.id,
                    task_type="mock",
                    description="must not reach adapter",
                    priority=5,
                    timeout_seconds=30,
                )
                invalid_task_id = invalid_task.id
            assert worker.run_once() is True
        finally:
            worker.stop()
            worker._shutdown()

        assert len(captured) == 1
        assert captured[0].project_id is None
        assert captured[0].workspace_root == workspace
        with factory() as db:
            completed = db.get(Task, task_id)
            assert completed.status == "succeeded"
            invalid = db.get(Task, invalid_task_id)
            assert invalid.status == "failed"
    finally:
        engine.dispose()


@pytest.mark.parametrize("invalid_state", ["conversation", "session"])
def test_worker_rejects_inactive_projectless_scope_before_adapter(
    tmp_path,
    invalid_state,
):
    settings = _settings(tmp_path).model_copy(
        update={
            "app_env": "test",
            "worker_adapter": "mock",
        }
    )
    engine, factory, ids = _worker_file_store(tmp_path, settings)
    with factory() as db:
        if invalid_state == "conversation":
            conversation = db.get(
                Conversation,
                ids["conversation_id"],
            )
            conversation.status = "archived"
        else:
            session = db.get(SessionRecord, ids["session_id"])
            session.status = "closed"
        db.commit()
    calls = []

    class CapturingMockAdapter(MockAdapter):
        def execute(
            self,
            task,
            *,
            emit,
            cancellation_requested,
            process_supervisor,
        ):
            calls.append(task.id)
            return AdapterResult(True, "must not execute")

    worker_id = f"state-boundary-{uuid4().hex}"
    worker = Worker(
        factory,
        settings,
        adapter=CapturingMockAdapter(progress_interval=0.01),
        process_supervisor=ProcessSupervisor(),
        worker_id=worker_id,
    )
    try:
        worker.start()
        try:
            assert worker.run_once() is True
            with factory() as db:
                task = db.get(Task, ids["task_id"])
                assert task.status == "failed"
                record = db.scalar(
                    select(WorkerRecord).where(
                        WorkerRecord.worker_id == worker_id
                    )
                )
                assert record.current_task_id is None
                assert record.status == "idle"
        finally:
            worker.stop()
            worker._shutdown()

        assert calls == []
    finally:
        engine.dispose()


def test_worker_does_not_run_terminal_task_and_releases_ownership(
    tmp_path,
):
    settings = _settings(tmp_path).model_copy(
        update={
            "app_env": "test",
            "worker_adapter": "mock",
        }
    )
    engine, factory, ids = _worker_file_store(tmp_path, settings)
    calls = []

    class CapturingMockAdapter(MockAdapter):
        def execute(self, *args, **kwargs):
            calls.append(True)
            return AdapterResult(True, "must not execute")

    worker_id = f"terminal-boundary-{uuid4().hex}"
    worker = Worker(
        factory,
        settings,
        adapter=CapturingMockAdapter(progress_interval=0.01),
        process_supervisor=ProcessSupervisor(),
        worker_id=worker_id,
    )
    try:
        with factory() as db:
            task = db.get(Task, ids["task_id"])
            task.status = "succeeded"
            task.finished_at = utc_now()
            db.add(
                WorkerRecord(
                    worker_id=worker_id,
                    instance_id=worker.instance_id,
                    status="running",
                    current_task_id=task.id,
                    started_at=utc_now(),
                    last_heartbeat=utc_now(),
                )
            )
            db.commit()

        worker._execute(
            ExecutionClaim(
                ids["task_id"],
                uuid4(),
                uuid4(),
            )
        )

        assert calls == []
        with factory() as db:
            task = db.get(Task, ids["task_id"])
            assert task.status == "succeeded"
            record = db.scalar(
                select(WorkerRecord).where(
                    WorkerRecord.worker_id == worker_id
                )
            )
            assert record.current_task_id is None
            assert record.status == "idle"
    finally:
        engine.dispose()


def test_worker_rejects_inactive_project_before_mock_adapter(
    engine,
    db,
    user,
    project,
    remote_session,
):
    from sqlalchemy.orm import sessionmaker

    settings = Settings(
        app_env="test",
        worker_adapter="mock",
        worker_poll_interval=0.01,
        worker_heartbeat_interval=0.02,
        worker_stale_after=0.5,
    )
    task = TaskService(
        db,
        Settings(app_env="test", worker_adapter="mock"),
    ).create_registered_mock_task(
        user,
        project_id=project.id,
        session_id=remote_session.id,
        task_type="mock",
        description="inactive project task",
        priority=5,
        timeout_seconds=30,
    )
    project.status = "archived"
    task.status = "running"
    db.commit()
    calls = []

    class CapturingMockAdapter(MockAdapter):
        def execute(self, *args, **kwargs):
            calls.append(True)
            return AdapterResult(True, "must not execute")

    worker_id = f"project-boundary-{uuid4().hex}"
    worker = Worker(
        sessionmaker(
            bind=engine,
            expire_on_commit=False,
            autoflush=False,
        ),
        settings,
        adapter=CapturingMockAdapter(progress_interval=0.01),
        process_supervisor=ProcessSupervisor(),
        worker_id=worker_id,
    )
    db.add(
        WorkerRecord(
            worker_id=worker_id,
            instance_id=worker.instance_id,
            status="running",
            current_task_id=task.id,
            started_at=utc_now(),
            last_heartbeat=utc_now(),
        )
    )
    db.commit()

    worker._execute(ExecutionClaim(task.id, uuid4(), uuid4()))

    assert calls == []
    db.expire_all()
    assert db.get(Task, task.id).status == "failed"
    record = db.scalar(
        select(WorkerRecord).where(
            WorkerRecord.worker_id == worker_id
        )
    )
    assert record.current_task_id is None
    assert record.status == "idle"
