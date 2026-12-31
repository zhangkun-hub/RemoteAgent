from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from backend.services.channel_inbox_service import (
    ChannelInboxService,
    ChannelTaskTemplate,
)
from backend.services.errors import DomainError
from backend.services.task_service import TaskService
from backend.settings import Settings
from backend.storage.models import (
    Approval,
    ChannelConnector,
    ChannelIdentity,
    ChannelInboundMessage,
    ChannelOutboxMessage,
    ChannelTaskLink,
    Conversation,
    Project,
    SessionRecord,
    Task,
    TaskEvent,
)


GENERIC_SETTINGS = Settings(
    app_env="development",
    worker_adapter="codex",
    codex_sandbox="read-only",
)
TEMPLATES = {
    "fixed-template": ChannelTaskTemplate(
        template_id="fixed-template",
        agent_type="codex",
        task_type="agent_task",
        description="Inspect the project using the fixed test template.",
        priority=5,
        timeout_seconds=60,
    )
}


def _command(project_id, session_id, template_id="fixed-template"):
    return {
        "name": "run",
        "version": 1,
        "project_id": str(project_id),
        "session_id": str(session_id),
        "template_id": template_id,
    }


def _status_command(task_id):
    return {
        "name": "status",
        "version": 1,
        "task_id": str(task_id),
    }


def _approval_command(approval_id, *, approve):
    return {
        "name": "approval_decide",
        "version": 1,
        "approval_id": str(approval_id),
        "approve": approve,
    }


def _add_pending_approval(
    db,
    user,
    project,
    remote_session,
    *,
    description="pending approval task",
    created_at=None,
    risk="high",
    agent_type="codex",
):
    task = Task(
        user=user,
        project=project,
        session=remote_session,
        agent_type=agent_type,
        task_type="agent_task",
        description=description,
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
        request_details={
            "task_type": task.task_type,
            "description": description,
            "policy": {"risk": risk},
        },
        created_at=created_at or datetime.now(UTC),
    )
    db.add(approval)
    db.commit()
    return task, approval


def _create_pending_task(
    db,
    service,
    connector,
    identity,
    project,
    remote_session,
    *,
    message_id="pending-task",
):
    inbound = service.record_inbound(
        connector.id,
        identity.platform_user_id,
        message_id,
        _command(project.id, remote_session.id),
    )
    result = service.process_task_creation(
        connector.id,
        inbound.inbound_id,
    )
    assert result.outcome == "completed"
    assert result.task_id is not None
    task = db.get(Task, result.task_id)
    approval = db.scalar(
        select(Approval).where(Approval.task_id == task.id)
    )
    assert approval is not None
    return task, approval


def _connector_and_identity(db, user, *, bot_id="inbox-bot", platform="inbox-user"):
    connector = ChannelConnector(
        channel_type="wecom",
        enabled=True,
        bot_id=bot_id,
        secret_target=f"RemoteAgent/Channels/WeCom/{uuid4()}",
    )
    db.add(connector)
    db.flush()
    identity = ChannelIdentity(
        connector_id=connector.id,
        platform_user_id=platform,
        user_id=user.id,
    )
    db.add(identity)
    db.commit()
    return connector, identity


def _service(db, templates=TEMPLATES):
    return ChannelInboxService(
        db,
        task_service=TaskService(db, GENERIC_SETTINGS),
        templates=templates,
    )


def _count(db, model):
    return db.scalar(select(func.count()).select_from(model))


def test_record_inbound_persists_canonical_command_and_deduplicates(db, user, project, remote_session):
    connector, identity = _connector_and_identity(db, user)
    service = _service(db)
    command = _command(project.id, remote_session.id)

    first = service.record_inbound(
        connector.id,
        identity.platform_user_id,
        "platform-message-1",
        command,
    )
    assert first.outcome == "created"
    assert first.command_status == "received"
    assert first.result_code is None

    inbound = db.get(ChannelInboundMessage, first.inbound_id)
    assert inbound.platform_message_id == "platform-message-1"
    assert inbound.normalized_command == command
    assert set(inbound.normalized_command) == {
        "name",
        "version",
        "project_id",
        "session_id",
        "template_id",
    }

    duplicate = service.record_inbound(
        connector.id,
        identity.platform_user_id,
        "platform-message-1",
        command,
    )
    assert duplicate == type(first)(
        outcome="duplicate",
        inbound_id=first.inbound_id,
        command_status="received",
        result_code=None,
    )
    assert _count(db, ChannelInboundMessage) == 1

    different_command = dict(command, template_id="different-template")
    with pytest.raises(DomainError) as conflict:
        service.record_inbound(
            connector.id,
            identity.platform_user_id,
            "platform-message-1",
            different_command,
        )
    assert conflict.value.status_code == 409
    assert conflict.value.detail == "message_identifier_conflict"

    # The duplicate SAVEPOINT rollback leaves the same Session usable.
    next_result = service.record_inbound(
        connector.id,
        identity.platform_user_id,
        "platform-message-2",
        command,
    )
    assert next_result.outcome == "created"
    assert _count(db, ChannelInboundMessage) == 2


def test_status_command_returns_only_the_bound_users_task(
    db,
    user,
    project,
    remote_session,
):
    connector, identity = _connector_and_identity(db, user)
    task = Task(
        user=user,
        project=project,
        session=remote_session,
        task_type="agent_task",
        description="status task",
        status="pending_approval",
        priority=5,
        policy_decision_required=False,
    )
    db.add(task)
    db.commit()
    service = _service(db)
    before_tasks = _count(db, Task)
    inbound = service.record_inbound(
        connector.id,
        identity.platform_user_id,
        "status-message",
        _status_command(task.id),
    )

    result = service.process_task_creation(connector.id, inbound.inbound_id)

    assert result.outcome == "completed"
    assert result.task_id == task.id
    assert result.result_code == "status_returned"
    assert _count(db, Task) == before_tasks
    assert _count(db, Approval) == 0
    assert _count(db, ChannelTaskLink) == 0
    stored = db.get(ChannelInboundMessage, inbound.inbound_id)
    assert stored.command_status == "completed"
    assert stored.normalized_command == _status_command(task.id)
    response = db.scalar(
        select(ChannelOutboxMessage).where(
            ChannelOutboxMessage.source_inbound_message_id == inbound.inbound_id
        )
    )
    assert response is not None
    assert response.message_kind == "inbound_status_response"
    assert response.task_id == task.id
    assert response.payload_summary is None


def test_status_command_hides_foreign_and_missing_tasks_without_side_effects(
    db,
    user,
    other_user,
    project,
    remote_session,
):
    connector, identity = _connector_and_identity(db, user)
    foreign_task = Task(
        user=other_user,
        project=project,
        session=remote_session,
        task_type="agent_task",
        description="foreign task",
        status="succeeded",
        priority=5,
        final_answer="foreign private answer",
        policy_decision_required=False,
    )
    db.add(foreign_task)
    db.commit()
    service = _service(db)
    before_tasks = _count(db, Task)

    for message_id, task_id in (
        ("foreign-status", foreign_task.id),
        ("missing-status", uuid4()),
    ):
        inbound = service.record_inbound(
            connector.id,
            identity.platform_user_id,
            message_id,
            _status_command(task_id),
        )
        result = service.process_task_creation(
            connector.id,
            inbound.inbound_id,
        )
        assert result.outcome == "completed"
        assert result.task_id is None
        assert result.result_code == "task_unavailable"
        response = db.scalar(
            select(ChannelOutboxMessage).where(
                ChannelOutboxMessage.source_inbound_message_id
                == inbound.inbound_id
            )
        )
        assert response is not None
        assert response.message_kind == "inbound_task_unavailable"
        assert response.task_id is None
        assert response.payload_summary is None

    assert _count(db, Task) == before_tasks
    assert _count(db, Approval) == 0
    assert _count(db, ChannelTaskLink) == 0


def test_same_message_id_with_different_identity_conflicts_without_returning_data(
    db, user, other_user, project, remote_session
):
    connector, first_identity = _connector_and_identity(db, user)
    second_identity = ChannelIdentity(
        connector_id=connector.id,
        platform_user_id="other-platform-user",
        user_id=other_user.id,
    )
    db.add(second_identity)
    db.commit()
    service = _service(db)
    command = _command(project.id, remote_session.id)
    original = service.record_inbound(
        connector.id,
        first_identity.platform_user_id,
        "same-message-id",
        command,
    )

    with pytest.raises(DomainError) as conflict:
        service.record_inbound(
            connector.id,
            second_identity.platform_user_id,
            "same-message-id",
            command,
        )
    assert conflict.value.status_code == 409
    assert conflict.value.detail == "message_identifier_conflict"
    assert str(original.inbound_id) not in str(conflict.value)
    assert _count(db, ChannelInboundMessage) == 1


def test_same_message_id_is_scoped_by_connector(db, user, project, remote_session):
    first_connector, first_identity = _connector_and_identity(db, user)
    second_connector = ChannelConnector(
        channel_type="wecom",
        enabled=True,
        bot_id="second-inbox-bot",
        secret_target=f"RemoteAgent/Channels/WeCom/{uuid4()}",
    )
    db.add(second_connector)
    db.flush()
    second_identity = ChannelIdentity(
        connector_id=second_connector.id,
        platform_user_id=first_identity.platform_user_id,
        user_id=user.id,
    )
    db.add(second_identity)
    db.commit()
    service = _service(db)

    first = service.record_inbound(
        first_connector.id,
        first_identity.platform_user_id,
        "shared-message-id",
        _command(project.id, remote_session.id),
    )
    second = service.record_inbound(
        second_connector.id,
        second_identity.platform_user_id,
        "shared-message-id",
        _command(project.id, remote_session.id),
    )
    assert first.outcome == second.outcome == "created"
    assert first.inbound_id != second.inbound_id
    assert _count(db, ChannelInboundMessage) == 2


@pytest.mark.parametrize(
    "case",
    ["connector_disabled", "identity_disabled", "identity_revoked", "user_inactive"],
)
def test_record_inbound_rejects_inactive_or_revoked_identity(
    db,
    user,
    project,
    remote_session,
    case,
):
    connector, identity = _connector_and_identity(db, user)
    if case == "connector_disabled":
        connector.enabled = False
    elif case == "identity_disabled":
        identity.enabled = False
    elif case == "identity_revoked":
        identity.enabled = False
    elif case == "user_inactive":
        user.status = "disabled"
    if case == "identity_revoked":
        from backend.storage.models.base import utc_now

        identity.revoked_at = utc_now()
    db.commit()

    with pytest.raises(DomainError) as error:
        _service(db).record_inbound(
            connector.id,
            identity.platform_user_id,
            "rejected-message",
            _command(project.id, remote_session.id),
        )
    assert error.value.status_code == 403
    assert _count(db, ChannelInboundMessage) == 0


@pytest.mark.parametrize(
    "bad_command",
    [
        [],
        {"name": "run", "version": 1},
        {"name": "shell", "version": 1, "project_id": "x", "session_id": "x", "template_id": "x"},
        {"name": "run", "version": True, "project_id": "x", "session_id": "x", "template_id": "x"},
        {"name": "run", "version": 1, "project_id": "bad", "session_id": str(uuid4()), "template_id": "fixed-template"},
        {"name": "run", "version": 1, "project_id": str(uuid4()), "session_id": str(uuid4()), "template_id": "Bad/Template"},
        {
            "name": "run",
            "version": 1,
            "project_id": str(uuid4()),
            "session_id": str(uuid4()),
            "template_id": "fixed-template",
            "description": "client supplied prompt",
        },
        {"name": "status", "version": 1},
        {"name": "status", "version": 1, "task_id": "not-a-uuid"},
        {
            "name": "status",
            "version": 1,
            "task_id": str(uuid4()),
            "description": "client supplied prompt",
        },
    ],
)
def test_record_inbound_rejects_non_whitelisted_command_shape(
    db, user, project, remote_session, bad_command
):
    connector, identity = _connector_and_identity(db, user)
    with pytest.raises(DomainError) as error:
        _service(db).record_inbound(
            connector.id,
            identity.platform_user_id,
            "invalid-command",
            bad_command,
        )
    assert error.value.status_code == 422
    assert _count(db, ChannelInboundMessage) == 0


def test_unrelated_integrity_error_is_not_misclassified_as_duplicate(
    db, user, project, remote_session, monkeypatch
):
    connector, identity = _connector_and_identity(db, user)
    original_flush = db.flush

    def fail_flush(*_args, **_kwargs):
        raise IntegrityError("INSERT inbound", {}, Exception("simulated constraint failure"))

    monkeypatch.setattr(db, "flush", fail_flush)
    with pytest.raises(IntegrityError):
        _service(db).record_inbound(
            connector.id,
            identity.platform_user_id,
            "integrity-failure",
            _command(project.id, remote_session.id),
        )
    monkeypatch.setattr(db, "flush", original_flush)
    assert _count(db, ChannelInboundMessage) == 0


def test_process_task_creation_commits_task_events_approval_and_link(
    db, user, project, remote_session
):
    connector, identity = _connector_and_identity(db, user)
    service = _service(db)
    inbound = service.record_inbound(
        connector.id,
        identity.platform_user_id,
        "task-message",
        _command(project.id, remote_session.id),
    )

    result = service.process_task_creation(connector.id, inbound.inbound_id)
    assert result.outcome == "completed"
    assert result.result_code == "task_created"
    assert result.task_id is not None

    stored_inbound = db.get(ChannelInboundMessage, inbound.inbound_id)
    task = db.get(Task, result.task_id)
    link = db.scalar(
        select(ChannelTaskLink).where(
            ChannelTaskLink.origin_inbound_message_id == inbound.inbound_id
        )
    )
    approval = db.scalar(select(Approval).where(Approval.task_id == task.id))
    events = list(
        db.scalars(
            select(TaskEvent)
            .where(TaskEvent.task_id == task.id)
            .order_by(TaskEvent.sequence)
        )
    )
    assert stored_inbound.command_status == "completed"
    assert stored_inbound.result_code == "task_created"
    assert stored_inbound.processing_started_at is not None
    assert stored_inbound.completed_at is not None
    assert task.user_id == identity.user_id
    assert task.status == "pending_approval"
    assert approval is not None and approval.status == "pending"
    assert link is not None and link.task_id == task.id
    assert link.connector_id == connector.id and link.identity_id == identity.id
    assert [event.event_type for event in events] == [
        "task.created",
        "task.policy_decision",
        "task.approval_requested",
    ]

    again = service.process_task_creation(connector.id, inbound.inbound_id)
    assert again.outcome == "not_claimed"
    assert _count(db, Task) == 1
    assert _count(db, ChannelTaskLink) == 1


def test_received_recovery_with_existing_task_and_link_reconciles_once(
    db,
    user,
    project,
    remote_session,
):
    connector, identity = _connector_and_identity(db, user)
    service = _service(db)
    inbound = service.record_inbound(
        connector.id,
        identity.platform_user_id,
        "existing-linked-task",
        _command(project.id, remote_session.id),
    )
    first = service.process_task_creation(connector.id, inbound.inbound_id)
    assert first.outcome == "completed"
    assert first.task_id is not None

    stored = db.get(ChannelInboundMessage, inbound.inbound_id)
    stored.command_status = "received"
    stored.result_code = None
    stored.completed_at = None
    db.commit()

    recovered = _service(db).process_task_creation(
        connector.id,
        inbound.inbound_id,
    )
    assert recovered.outcome == "completed"
    assert recovered.task_id == first.task_id
    assert recovered.result_code == "already_linked"
    assert _count(db, Task) == 1
    assert _count(db, ChannelTaskLink) == 1
    assert _count(db, ChannelOutboxMessage) == 1
    stored = db.get(ChannelInboundMessage, inbound.inbound_id)
    assert stored.command_status == "completed"
    assert stored.result_code == "already_linked"


def test_default_template_is_server_owned_and_still_requires_approval(
    db, user, project, remote_session
):
    connector, identity = _connector_and_identity(db, user)
    service = ChannelInboxService(
        db,
        task_service=TaskService(db, GENERIC_SETTINGS),
    )
    inbound = service.record_inbound(
        connector.id,
        identity.platform_user_id,
        "default-template-message",
        _command(project.id, remote_session.id, "inspect_project"),
    )
    result = service.process_task_creation(connector.id, inbound.inbound_id)
    assert result.outcome == "completed"
    task = db.get(Task, result.task_id)
    assert task.agent_type == "codex"
    assert task.task_type == "agent_task"
    assert task.status == "pending_approval"


def test_unknown_template_is_rejected_during_processing(
    db, user, project, remote_session
):
    connector, identity = _connector_and_identity(db, user)
    service = _service(db)
    inbound = service.record_inbound(
        connector.id,
        identity.platform_user_id,
        "unknown-template",
        _command(project.id, remote_session.id, "unknown-template"),
    )
    result = service.process_task_creation(connector.id, inbound.inbound_id)
    assert result.outcome == "rejected"
    assert result.result_code == "unknown_template"
    assert db.get(ChannelInboundMessage, inbound.inbound_id).command_status == "rejected"
    assert _count(db, Task) == 0
    assert _count(db, ChannelTaskLink) == 0


def test_task_service_owner_and_resource_checks_are_not_bypassed(
    db, user, other_user, project, remote_session
):
    connector, identity = _connector_and_identity(db, user)
    other_project = Project(
        owner_id=other_user.id,
        name="other-inbox-project",
        root_path=f"D:/RemoteAgent/tests/other-inbox-project-{uuid4()}",
        project_type="managed",
        status="active",
    )
    db.add(other_project)
    db.flush()
    other_session = SessionRecord(
        user_id=other_user.id,
        project_id=other_project.id,
        title="other",
        status="active",
    )
    db.add(other_session)
    db.commit()
    service = _service(db)
    inbound = service.record_inbound(
        connector.id,
        identity.platform_user_id,
        "other-owner-message",
        _command(other_project.id, other_session.id),
    )
    result = service.process_task_creation(connector.id, inbound.inbound_id)
    assert result.outcome == "rejected"
    assert result.result_code == "resource_unavailable"
    assert _count(db, Task) == 0


def test_closed_session_domain_error_is_recorded_as_fixed_failure_code(
    db, user, project, remote_session
):
    connector, identity = _connector_and_identity(db, user)
    service = _service(db)
    inbound = service.record_inbound(
        connector.id,
        identity.platform_user_id,
        "closed-session-message",
        _command(project.id, remote_session.id),
    )
    remote_session.status = "closed"
    db.commit()
    result = service.process_task_creation(connector.id, inbound.inbound_id)
    assert result.outcome == "failed"
    assert result.result_code == "task_conflict_or_policy"
    stored = db.get(ChannelInboundMessage, inbound.inbound_id)
    assert stored.command_status == "failed"
    assert stored.result_code == "task_conflict_or_policy"
    assert _count(db, Task) == 0


@pytest.mark.parametrize(
    ("case", "expected_code"),
    [
        ("connector_disabled", "connector_disabled"),
        ("identity_disabled", "identity_disabled"),
        ("identity_revoked", "identity_disabled"),
        ("user_inactive", "user_inactive"),
    ],
)
def test_processing_revalidates_connector_identity_and_user(
    db,
    user,
    project,
    remote_session,
    case,
    expected_code,
):
    connector, identity = _connector_and_identity(db, user)
    service = _service(db)
    inbound = service.record_inbound(
        connector.id,
        identity.platform_user_id,
        "revalidate-message",
        _command(project.id, remote_session.id),
    )
    connector = db.get(ChannelConnector, connector.id)
    identity = db.get(ChannelIdentity, identity.id)
    user = db.get(type(user), user.id)
    if case == "connector_disabled":
        connector.enabled = False
    elif case == "identity_disabled":
        identity.enabled = False
    elif case == "identity_revoked":
        from backend.storage.models.base import utc_now

        identity.enabled = False
        identity.revoked_at = utc_now()
    else:
        user.status = "disabled"
    db.commit()

    result = service.process_task_creation(connector.id, inbound.inbound_id)
    assert result.outcome == "rejected"
    assert result.result_code == expected_code
    assert _count(db, Task) == 0
    assert _count(db, ChannelTaskLink) == 0


def test_task_service_must_share_the_exact_session(db, engine):
    from sqlalchemy.orm import sessionmaker

    other = sessionmaker(bind=engine, expire_on_commit=False)()
    try:
        with pytest.raises(ValueError, match="share"):
            ChannelInboxService(
                db,
                task_service=TaskService(other, GENERIC_SETTINGS),
                templates=TEMPLATES,
            )
    finally:
        other.close()


def test_approval_list_is_owner_scoped_bounded_and_redacted(
    db,
    user,
    other_user,
    project,
    remote_session,
):
    connector, identity = _connector_and_identity(db, user)
    foreign_identity = ChannelIdentity(
        connector_id=connector.id,
        platform_user_id="foreign-approval-user",
        user_id=other_user.id,
    )
    db.add(foreign_identity)
    db.commit()
    base = datetime(2026, 12, 1, tzinfo=UTC)
    approvals = []
    for index in range(6):
        _task, approval = _add_pending_approval(
            db,
            user,
            project,
            remote_session,
            description=(
                "latest api_key=SECRET_APPROVAL_VALUE"
                if index == 5
                else f"approval task {index}"
            ),
            created_at=base + timedelta(minutes=index),
        )
        approvals.append(approval)

    other_project = Project(
        owner_id=other_user.id,
        name=f"other-project-{uuid4().hex}",
        root_path=f"D:/RemoteAgent/tests/other-project-{uuid4().hex}",
        project_type="managed",
        status="active",
    )
    db.add(other_project)
    db.flush()
    other_session = SessionRecord(
        user_id=other_user.id,
        project_id=other_project.id,
        title="other-session",
        status="active",
    )
    db.add(other_session)
    db.commit()
    _foreign_task, foreign_approval = _add_pending_approval(
        db,
        other_user,
        other_project,
        other_session,
        description="FOREIGN_APPROVAL_MUST_NOT_LEAK",
        created_at=base + timedelta(hours=1),
    )
    service = _service(db)
    inbound = service.record_inbound(
        connector.id,
        identity.platform_user_id,
        "approval-list",
        {"name": "approval_list", "version": 1},
    )

    result = service.process_task_creation(
        connector.id,
        inbound.inbound_id,
    )

    assert result.outcome == "completed"
    assert result.result_code == "approvals_listed"
    response = db.scalar(
        select(ChannelOutboxMessage).where(
            ChannelOutboxMessage.source_inbound_message_id
            == inbound.inbound_id
        )
    )
    assert response is not None
    assert response.message_kind == "inbound_task_command_response"
    text = response.payload_summary or ""
    assert str(approvals[-1].id) in text
    assert str(approvals[-1].task_id) in text
    assert "Agent：codex" in text
    assert "执行目标：Project：Research" in text
    assert "风险：high" in text
    assert "审批状态：pending" in text
    assert "SECRET_APPROVAL_VALUE" not in text
    assert "[REDACTED]" in text
    assert str(approvals[0].id) not in text
    assert str(foreign_approval.id) not in text
    assert "FOREIGN_APPROVAL_MUST_NOT_LEAK" not in text
    assert "仅显示最近 5 条" in text
    assert len(text) <= 4000
    assert all(item.status == "pending" for item in approvals)

    foreign_inbound = service.record_inbound(
        connector.id,
        foreign_identity.platform_user_id,
        "foreign-approval-list",
        {"name": "approval_list", "version": 1},
    )
    foreign_result = service.process_task_creation(
        connector.id,
        foreign_inbound.inbound_id,
    )
    assert foreign_result.outcome == "completed"
    foreign_response = db.scalar(
        select(ChannelOutboxMessage).where(
            ChannelOutboxMessage.source_inbound_message_id
            == foreign_inbound.inbound_id
        )
    )
    assert foreign_response is not None
    foreign_text = foreign_response.payload_summary or ""
    assert str(foreign_approval.id) in foreign_text
    assert str(approvals[-1].id) not in foreign_text
    assert "latest api_key=" not in foreign_text


def test_empty_approval_and_task_lists_reply_explicitly(db, user):
    connector, identity = _connector_and_identity(db, user)
    service = _service(db)
    for index, (command, expected) in enumerate(
        (
            (
                {"name": "approval_list", "version": 1},
                "当前没有待审批任务。",
            ),
            (
                {"name": "task_list", "version": 1},
                "当前没有任务。",
            ),
        )
    ):
        inbound = service.record_inbound(
            connector.id,
            identity.platform_user_id,
            f"empty-list-{index}",
            command,
        )
        result = service.process_task_creation(
            connector.id,
            inbound.inbound_id,
        )
        assert result.outcome == "completed"
        response = db.scalar(
            select(ChannelOutboxMessage).where(
                ChannelOutboxMessage.source_inbound_message_id
                == inbound.inbound_id
            )
        )
        assert response is not None
        assert response.payload_summary == expected


def test_recent_task_list_is_owner_scoped_bounded_and_includes_scope(
    db,
    user,
    other_user,
    project,
    remote_session,
):
    connector, identity = _connector_and_identity(db, user)
    conversation = Conversation(
        user_id=user.id,
        title="个人对话",
        status="active",
    )
    db.add(conversation)
    db.flush()
    conversation_session = SessionRecord(
        user_id=user.id,
        project_id=None,
        conversation_id=conversation.id,
        workspace_root=f"D:/RemoteAgent/tests/conversation-{uuid4().hex}",
        title="conversation-session",
        status="active",
    )
    db.add(conversation_session)
    db.commit()
    base = datetime(2026, 12, 2, tzinfo=UTC)
    tasks = []
    for index in range(6):
        is_latest = index == 5
        task = Task(
            user=user,
            project=None if is_latest else project,
            session=conversation_session if is_latest else remote_session,
            agent_type="codex",
            task_type="agent_task",
            description=(
                "latest task api_key=SECRET_TASK_VALUE"
                if is_latest
                else f"recent task {index}"
            ),
            status="queued" if is_latest else "pending_approval",
            priority=5,
            policy_decision_required=False,
            created_at=base + timedelta(minutes=index),
        )
        db.add(task)
        tasks.append(task)
    db.commit()

    other_project = Project(
        owner_id=other_user.id,
        name=f"other-task-project-{uuid4().hex}",
        root_path=f"D:/RemoteAgent/tests/other-task-project-{uuid4().hex}",
        project_type="managed",
        status="active",
    )
    db.add(other_project)
    db.flush()
    other_session = SessionRecord(
        user_id=other_user.id,
        project_id=other_project.id,
        title="other-task-session",
        status="active",
    )
    foreign_identity = ChannelIdentity(
        connector_id=connector.id,
        platform_user_id="foreign-task-user",
        user_id=other_user.id,
    )
    db.add_all([other_session, foreign_identity])
    db.flush()
    foreign_task = Task(
        user=other_user,
        project=other_project,
        session=other_session,
        agent_type="codex",
        task_type="agent_task",
        description="FOREIGN_TASK_MUST_NOT_LEAK",
        status="queued",
        priority=5,
        policy_decision_required=False,
        created_at=base + timedelta(hours=1),
    )
    db.add(foreign_task)
    db.commit()
    service = _service(db)
    inbound = service.record_inbound(
        connector.id,
        identity.platform_user_id,
        "task-list",
        {"name": "task_list", "version": 1},
    )

    result = service.process_task_creation(
        connector.id,
        inbound.inbound_id,
    )

    assert result.outcome == "completed"
    assert result.result_code == "tasks_listed"
    response = db.scalar(
        select(ChannelOutboxMessage).where(
            ChannelOutboxMessage.source_inbound_message_id
            == inbound.inbound_id
        )
    )
    assert response is not None
    assert response.message_kind == "inbound_task_command_response"
    text = response.payload_summary or ""
    assert str(tasks[-1].id) in text
    assert "对话：个人对话" in text
    assert "状态：queued" in text
    assert "Project：Research" in text
    assert "SECRET_TASK_VALUE" not in text
    assert "[REDACTED]" in text
    assert str(tasks[0].id) not in text
    assert str(foreign_task.id) not in text
    assert "FOREIGN_TASK_MUST_NOT_LEAK" not in text
    assert "仅显示最近 5 条任务" in text
    assert len(text) <= 4000

    foreign_inbound = service.record_inbound(
        connector.id,
        foreign_identity.platform_user_id,
        "foreign-task-list",
        {"name": "task_list", "version": 1},
    )
    foreign_result = service.process_task_creation(
        connector.id,
        foreign_inbound.inbound_id,
    )
    assert foreign_result.outcome == "completed"
    foreign_response = db.scalar(
        select(ChannelOutboxMessage).where(
            ChannelOutboxMessage.source_inbound_message_id
            == foreign_inbound.inbound_id
        )
    )
    assert foreign_response is not None
    foreign_text = foreign_response.payload_summary or ""
    assert str(foreign_task.id) in foreign_text
    assert str(tasks[-1].id) not in foreign_text


def test_owner_can_approve_pending_approval_and_repeat_is_rejected(
    db,
    user,
    project,
    remote_session,
):
    connector, identity = _connector_and_identity(db, user)
    service = _service(db)
    task, approval = _create_pending_task(
        db,
        service,
        connector,
        identity,
        project,
        remote_session,
    )
    inbound = service.record_inbound(
        connector.id,
        identity.platform_user_id,
        "approve-pending",
        _approval_command(approval.id, approve=True),
    )

    result = service.process_task_creation(
        connector.id,
        inbound.inbound_id,
    )

    assert result.outcome == "completed"
    assert result.result_code == "approval_approved"
    db.expire_all()
    approval = db.get(Approval, approval.id)
    task = db.get(Task, task.id)
    assert approval.status == "approved"
    assert approval.reviewed_by == user.id
    assert approval.reviewed_at is not None
    assert task.status == "queued"
    assert task.queued_at is not None
    event_types = list(
        db.scalars(
            select(TaskEvent.event_type).where(TaskEvent.task_id == task.id)
        )
    )
    assert event_types.count("task.approval_approved") == 1
    assert event_types.count("task.queued") == 1
    response = db.scalar(
        select(ChannelOutboxMessage).where(
            ChannelOutboxMessage.source_inbound_message_id
            == inbound.inbound_id
        )
    )
    assert response is not None
    assert response.message_kind == "inbound_task_command_response"
    assert "已批准审批" in response.payload_summary
    assert "任务状态：queued" in response.payload_summary

    event_count = len(event_types)
    repeated = service.record_inbound(
        connector.id,
        identity.platform_user_id,
        "approve-pending-again",
        _approval_command(approval.id, approve=True),
    )
    repeated_result = service.process_task_creation(
        connector.id,
        repeated.inbound_id,
    )
    assert repeated_result.outcome == "completed"
    assert repeated_result.result_code == "approval_conflict"
    db.expire_all()
    assert db.get(Approval, approval.id).status == "approved"
    assert db.get(Task, task.id).status == "queued"
    assert (
        db.scalar(
            select(func.count())
            .select_from(TaskEvent)
            .where(TaskEvent.task_id == task.id)
        )
        == event_count
    )
    repeated_response = db.scalar(
        select(ChannelOutboxMessage).where(
            ChannelOutboxMessage.source_inbound_message_id
            == repeated.inbound_id
        )
    )
    assert repeated_response is not None
    assert "审批未生效" in repeated_response.payload_summary


def test_owner_can_reject_and_rejected_approval_cannot_be_approved(
    db,
    user,
    project,
    remote_session,
):
    connector, identity = _connector_and_identity(db, user)
    service = _service(db)
    task, approval = _create_pending_task(
        db,
        service,
        connector,
        identity,
        project,
        remote_session,
        message_id="reject-pending-task",
    )
    inbound = service.record_inbound(
        connector.id,
        identity.platform_user_id,
        "reject-pending",
        _approval_command(approval.id, approve=False),
    )

    result = service.process_task_creation(
        connector.id,
        inbound.inbound_id,
    )

    assert result.outcome == "completed"
    assert result.result_code == "approval_rejected"
    db.expire_all()
    approval = db.get(Approval, approval.id)
    task = db.get(Task, task.id)
    assert approval.status == "rejected"
    assert task.status == "cancelled"
    assert task.finished_at is not None
    assert task.queued_at is None
    event_types = list(
        db.scalars(
            select(TaskEvent.event_type).where(TaskEvent.task_id == task.id)
        )
    )
    assert "task.approval_rejected" in event_types
    assert "task.queued" not in event_types
    response = db.scalar(
        select(ChannelOutboxMessage).where(
            ChannelOutboxMessage.source_inbound_message_id
            == inbound.inbound_id
        )
    )
    assert response is not None
    assert "已拒绝审批" in response.payload_summary
    assert "任务状态：cancelled" in response.payload_summary

    approve_after_reject = service.record_inbound(
        connector.id,
        identity.platform_user_id,
        "approve-after-reject",
        _approval_command(approval.id, approve=True),
    )
    repeated = service.process_task_creation(
        connector.id,
        approve_after_reject.inbound_id,
    )
    assert repeated.result_code == "approval_conflict"
    db.expire_all()
    assert db.get(Approval, approval.id).status == "rejected"
    assert db.get(Task, task.id).status == "cancelled"
    assert (
        list(
            db.scalars(
                select(TaskEvent.event_type).where(
                    TaskEvent.task_id == task.id
                )
            )
        ).count("task.queued")
        == 0
    )


@pytest.mark.parametrize("approve", [True, False])
def test_foreign_owner_cannot_decide_another_owners_approval(
    db,
    user,
    other_user,
    project,
    remote_session,
    approve,
):
    connector, identity = _connector_and_identity(db, user)
    foreign_identity = ChannelIdentity(
        connector_id=connector.id,
        platform_user_id=f"foreign-{uuid4().hex[:8]}",
        user_id=other_user.id,
    )
    db.add(foreign_identity)
    db.commit()
    service = _service(db)
    task, approval = _create_pending_task(
        db,
        service,
        connector,
        identity,
        project,
        remote_session,
        message_id=f"foreign-decision-task-{approve}",
    )
    inbound = service.record_inbound(
        connector.id,
        foreign_identity.platform_user_id,
        f"foreign-decision-{approve}",
        _approval_command(approval.id, approve=approve),
    )

    result = service.process_task_creation(
        connector.id,
        inbound.inbound_id,
    )

    assert result.outcome == "completed"
    assert result.result_code == "approval_unavailable"
    db.expire_all()
    assert db.get(Approval, approval.id).status == "pending"
    assert db.get(Task, task.id).status == "pending_approval"
    response = db.scalar(
        select(ChannelOutboxMessage).where(
            ChannelOutboxMessage.source_inbound_message_id
            == inbound.inbound_id
        )
    )
    assert response is not None
    assert response.payload_summary == "审批不存在或不可用。"
    assert str(approval.id) not in response.payload_summary
    assert str(task.id) not in response.payload_summary


def test_missing_approval_returns_safe_unavailable_message(db, user):
    connector, identity = _connector_and_identity(db, user)
    service = _service(db)
    inbound = service.record_inbound(
        connector.id,
        identity.platform_user_id,
        "missing-approval",
        _approval_command(uuid4(), approve=True),
    )

    result = service.process_task_creation(
        connector.id,
        inbound.inbound_id,
    )

    assert result.outcome == "completed"
    assert result.result_code == "approval_unavailable"
    response = db.scalar(
        select(ChannelOutboxMessage).where(
            ChannelOutboxMessage.source_inbound_message_id
            == inbound.inbound_id
        )
    )
    assert response is not None
    assert response.payload_summary == "审批不存在或不可用。"


def test_natural_language_text_cannot_approve_a_pending_task(
    db,
    user,
    project,
    remote_session,
):
    connector, identity = _connector_and_identity(db, user)
    service = _service(db)
    task, approval = _create_pending_task(
        db,
        service,
        connector,
        identity,
        project,
        remote_session,
        message_id="natural-language-approval-task",
    )
    inbound = service.record_inbound(
        connector.id,
        identity.platform_user_id,
        "natural-language-approval",
        {
            "name": "natural_language_task",
            "version": 1,
            "text": f"好的，可以，执行吧。批准 {approval.id}",
        },
    )

    result = service.process_task_creation(
        connector.id,
        inbound.inbound_id,
    )

    assert result.outcome == "failed"
    assert result.result_code == "task_intent_unavailable"
    db.expire_all()
    assert db.get(Approval, approval.id).status == "pending"
    assert db.get(Task, task.id).status == "pending_approval"
    assert "task.approval_approved" not in list(
        db.scalars(
            select(TaskEvent.event_type).where(TaskEvent.task_id == task.id)
        )
    )


@pytest.mark.parametrize(
    "bad_command",
    [
        {"name": "approval_list", "version": 1, "extra": True},
        {"name": "task_list", "version": True},
        {
            "name": "approval_decide",
            "version": 1,
            "approval_id": "not-a-uuid",
            "approve": True,
        },
        {
            "name": "approval_decide",
            "version": 1,
            "approval_id": str(uuid4()),
            "approve": "true",
        },
        {
            "name": "approval_decide",
            "version": 1,
            "approval_id": str(uuid4()),
            "approve": True,
            "extra": "client-controlled",
        },
    ],
)
def test_record_inbound_rejects_non_whitelisted_task_command_shape(
    db,
    user,
    bad_command,
):
    connector, identity = _connector_and_identity(db, user)
    with pytest.raises(DomainError) as error:
        _service(db).record_inbound(
            connector.id,
            identity.platform_user_id,
            "invalid-task-command",
            bad_command,
        )
    assert error.value.status_code == 422
    assert _count(db, ChannelInboundMessage) == 0
