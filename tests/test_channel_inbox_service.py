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
