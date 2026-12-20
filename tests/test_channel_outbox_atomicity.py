from uuid import uuid4

import pytest
from sqlalchemy import func, select
from sqlalchemy.orm import sessionmaker

from backend.services.channel_inbox_service import (
    ChannelInboxService,
    ChannelTaskTemplate,
)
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
        description="Inspect the project using the fixed atomic response template.",
        priority=5,
        timeout_seconds=60,
    )
}


def _setup(db, user, project, remote_session):
    connector = ChannelConnector(
        channel_type="wecom",
        enabled=True,
        bot_id=f"response-atomic-bot-{uuid4()}",
        secret_target=f"RemoteAgent/Channels/WeCom/{uuid4()}",
    )
    db.add(connector)
    db.flush()
    identity = ChannelIdentity(
        connector_id=connector.id,
        platform_user_id=f"response-atomic-user-{uuid4().hex[:8]}",
        user_id=user.id,
    )
    db.add(identity)
    db.commit()
    service = ChannelInboxService(
        db,
        task_service=TaskService(db, SETTINGS),
        templates=TEMPLATES,
    )
    inbound = service.record_inbound(
        connector.id,
        identity.platform_user_id,
        "response-atomic-message",
        {
            "name": "run",
            "version": 1,
            "project_id": str(project.id),
            "session_id": str(remote_session.id),
            "template_id": "fixed-template",
        },
    )
    return connector, identity, service, inbound


def _counts(db):
    db.expire_all()
    return {
        "Task": db.scalar(select(func.count()).select_from(Task)),
        "Approval": db.scalar(select(func.count()).select_from(Approval)),
        "TaskEvent": db.scalar(select(func.count()).select_from(TaskEvent)),
        "TaskLink": db.scalar(select(func.count()).select_from(ChannelTaskLink)),
        "Outbox": db.scalar(select(func.count()).select_from(ChannelOutboxMessage)),
    }


def test_response_enqueue_failure_rolls_back_completed_inbound_task_and_link(
    db, user, project, remote_session, monkeypatch
):
    connector, _identity, service, recorded = _setup(
        db,
        user,
        project,
        remote_session,
    )

    def fail_enqueue(*args, **kwargs):
        raise RuntimeError("simulated response enqueue failure")

    monkeypatch.setattr(
        service.outbox_service,
        "enqueue_inbound_response",
        fail_enqueue,
    )
    with pytest.raises(RuntimeError, match="enqueue failure"):
        service.process_task_creation(connector.id, recorded.inbound_id)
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

    monkeypatch.undo()
    retried = service.process_task_creation(connector.id, recorded.inbound_id)
    assert retried.outcome == "completed"
    assert _counts(db) == {
        "Task": 1,
        "Approval": 1,
        "TaskEvent": 3,
        "TaskLink": 1,
        "Outbox": 1,
    }


def test_business_failure_and_fixed_error_response_commit_together(
    db, user, project, remote_session
):
    connector, _identity, service, recorded = _setup(
        db,
        user,
        project,
        remote_session,
    )
    remote_session.status = "closed"
    db.commit()
    result = service.process_task_creation(connector.id, recorded.inbound_id)
    assert result.outcome == "failed"
    assert result.result_code == "task_conflict_or_policy"
    inbound = db.get(ChannelInboundMessage, recorded.inbound_id)
    assert inbound.command_status == "failed"
    assert inbound.result_code == "task_conflict_or_policy"
    outbox = db.scalar(
        select(ChannelOutboxMessage).where(
            ChannelOutboxMessage.source_inbound_message_id == inbound.id
        )
    )
    assert outbox is not None
    assert outbox.connector_id == inbound.connector_id
    assert outbox.identity_id == inbound.identity_id
    assert outbox.task_id is None
    assert outbox.message_kind == "inbound_command_failed"
    assert outbox.status == "pending"
    assert outbox.payload_summary == (
        "无法创建任务：当前任务策略或状态不允许创建。"
    )
    assert _counts(db) == {
        "Task": 0,
        "Approval": 0,
        "TaskEvent": 0,
        "TaskLink": 0,
        "Outbox": 1,
    }


def test_response_atomicity_does_not_depend_on_autoflush(
    engine, db, user, project, remote_session
):
    factory = sessionmaker(
        bind=engine,
        autoflush=False,
        expire_on_commit=False,
    )
    with factory() as no_autoflush_db:
        connector, _identity, service, recorded = _setup(
            no_autoflush_db,
            user,
            project,
            remote_session,
        )
        result = service.process_task_creation(
            connector.id,
            recorded.inbound_id,
        )
        assert result.outcome == "completed"
        inbound = no_autoflush_db.get(
            ChannelInboundMessage,
            recorded.inbound_id,
        )
        outbox = no_autoflush_db.scalar(
            select(ChannelOutboxMessage).where(
                ChannelOutboxMessage.source_inbound_message_id == inbound.id
            )
        )
        assert inbound.command_status == "completed"
        assert outbox is not None
        assert outbox.task_id == result.task_id
        assert outbox.status == "pending"
