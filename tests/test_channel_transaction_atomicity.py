from uuid import uuid4

import pytest
from sqlalchemy import event, func, select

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
    Task,
    TaskEvent,
)


SETTINGS = Settings(
    app_env="development",
    worker_adapter="codex",
    codex_sandbox="read-only",
)
TEMPLATES = {
    "fixed-template": ChannelTaskTemplate(
        template_id="fixed-template",
        agent_type="codex",
        task_type="agent_task",
        description="Inspect the project using the fixed atomicity template.",
        priority=5,
        timeout_seconds=60,
    )
}


class InjectedFailure(RuntimeError):
    pass


def _setup(db, user, project, remote_session):
    connector = ChannelConnector(
        channel_type="wecom",
        enabled=True,
        bot_id=f"atomicity-bot-{uuid4()}",
        secret_target=f"RemoteAgent/Channels/WeCom/{uuid4()}",
    )
    db.add(connector)
    db.flush()
    identity = ChannelIdentity(
        connector_id=connector.id,
        platform_user_id=f"atomicity-user-{uuid4().hex[:8]}",
        user_id=user.id,
    )
    db.add(identity)
    db.commit()
    service = ChannelInboxService(
        db,
        task_service=TaskService(db, SETTINGS),
        templates=TEMPLATES,
    )
    recorded = service.record_inbound(
        connector.id,
        identity.platform_user_id,
        "atomic-message",
        {
            "name": "run",
            "version": 1,
            "project_id": str(project.id),
            "session_id": str(remote_session.id),
            "template_id": "fixed-template",
        },
    )
    return connector, identity, service, recorded


def _arm_failure(db, stage: str):
    armed = False

    def target_added(session) -> bool:
        if stage == "after_task_flush":
            return any(isinstance(item, Task) for item in session.new)
        if stage == "after_approval_flush":
            return any(isinstance(item, Approval) for item in session.new)
        if stage == "after_task_event_flush":
            return any(isinstance(item, TaskEvent) for item in session.new)
        if stage == "after_task_link_flush":
            return any(isinstance(item, ChannelTaskLink) for item in session.new)
        if stage == "after_inbound_completed":
            return any(
                isinstance(item, ChannelInboundMessage)
                and item.command_status == "completed"
                for item in session.dirty
            )
        return False

    def before_flush(session, _flush_context, _instances):
        nonlocal armed
        if target_added(session):
            armed = True

    def after_flush(session, _flush_context):
        if armed:
            raise InjectedFailure(stage)

    def before_commit(session):
        if stage == "before_outer_commit" and not session.in_nested_transaction():
            raise InjectedFailure(stage)

    listeners = [
        (before_flush, "before_flush"),
        (after_flush, "after_flush"),
        (before_commit, "before_commit"),
    ]
    for callback, event_name in listeners:
        event.listen(db, event_name, callback)
    return listeners


def _remove_listeners(db, listeners):
    for callback, event_name in listeners:
        event.remove(db, event_name, callback)


def _counts(db):
    db.expire_all()
    return {
        "Task": db.scalar(select(func.count()).select_from(Task)),
        "Approval": db.scalar(select(func.count()).select_from(Approval)),
        "TaskEvent": db.scalar(select(func.count()).select_from(TaskEvent)),
        "TaskLink": db.scalar(select(func.count()).select_from(ChannelTaskLink)),
        "Outbox": db.scalar(select(func.count()).select_from(ChannelOutboxMessage)),
    }


@pytest.mark.parametrize(
    "stage",
    [
        "after_task_flush",
        "after_approval_flush",
        "after_task_event_flush",
        "after_task_link_flush",
        "after_inbound_completed",
        "before_outer_commit",
    ],
)
def test_outer_failure_rolls_back_everything_and_retry_creates_one_task(
    db, user, project, remote_session, stage
):
    connector, _identity, service, recorded = _setup(
        db,
        user,
        project,
        remote_session,
    )
    listeners = _arm_failure(db, stage)
    try:
        with pytest.raises(InjectedFailure):
            service.process_task_creation(connector.id, recorded.inbound_id)
    finally:
        _remove_listeners(db, listeners)

    db.rollback()
    inbound = db.get(ChannelInboundMessage, recorded.inbound_id)
    assert inbound.command_status == "received"
    assert inbound.processing_started_at is None
    assert inbound.completed_at is None
    assert inbound.result_code is None
    assert _counts(db) == {
        "Task": 0,
        "Approval": 0,
        "TaskEvent": 0,
        "TaskLink": 0,
        "Outbox": 0,
    }

    retried = service.process_task_creation(connector.id, recorded.inbound_id)
    assert retried.outcome == "completed"
    assert retried.task_id is not None
    assert _counts(db) == {
        "Task": 1,
        "Approval": 1,
        "TaskEvent": 3,
        "TaskLink": 1,
        "Outbox": 1,
    }
    again = service.process_task_creation(connector.id, recorded.inbound_id)
    assert again.outcome == "not_claimed"
    assert _counts(db)["Task"] == 1


def test_db_busy_is_retryable_and_not_committed_as_business_failure(
    db, user, project, remote_session, monkeypatch
):
    import sqlite3

    from sqlalchemy.exc import OperationalError

    connector, _identity, service, recorded = _setup(
        db,
        user,
        project,
        remote_session,
    )
    original_create = service.task_service.create

    def busy_create(*args, **kwargs):
        original = sqlite3.OperationalError("database is locked")
        original.sqlite_errorcode = sqlite3.SQLITE_BUSY
        raise OperationalError("INSERT task", {}, original)

    monkeypatch.setattr(service.task_service, "create", busy_create)
    with pytest.raises(DomainError) as error:
        service.process_task_creation(connector.id, recorded.inbound_id)
    assert error.value.status_code == 409
    assert isinstance(error.value.__cause__, OperationalError)

    db.rollback()
    inbound = db.get(ChannelInboundMessage, recorded.inbound_id)
    assert inbound.command_status == "received"
    assert inbound.result_code is None
    assert _counts(db)["Task"] == 0

    monkeypatch.setattr(service.task_service, "create", original_create)
    retried = service.process_task_creation(connector.id, recorded.inbound_id)
    assert retried.outcome == "completed"
