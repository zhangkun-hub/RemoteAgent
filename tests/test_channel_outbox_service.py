from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from sqlalchemy import func, select
from sqlalchemy.orm import sessionmaker

from backend.services.channel_inbox_service import (
    ChannelInboxService,
    ChannelTaskTemplate,
)
from backend.services.channel_outbox_service import (
    ChannelOutboxService,
    PERMANENT_OUTBOX_ERROR_CODES,
    RETRYABLE_OUTBOX_ERROR_CODES,
)
from backend.services.errors import DomainError
from backend.services.task_service import TaskService
from backend.settings import Settings
from backend.storage.models import (
    ChannelConnector,
    ChannelIdentity,
    ChannelInboundMessage,
    ChannelOutboxMessage,
    ChannelTaskLink,
    Project,
    SessionRecord,
    Task,
    TaskEvent,
    User,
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
        description="Sensitive task description must not enter outbox payload.",
        priority=5,
        timeout_seconds=60,
    )
}
NOW = datetime(2026, 12, 20, 8, 0, tzinfo=UTC)


class MutableClock:
    def __init__(self):
        self.value = NOW

    def __call__(self):
        return self.value


def _setup(db, user, project, remote_session, *, enabled=True):
    connector = ChannelConnector(
        channel_type="wecom",
        enabled=enabled,
        bot_id=f"outbox-bot-{uuid4()}",
        secret_target=f"RemoteAgent/Channels/WeCom/{uuid4()}",
    )
    db.add(connector)
    db.flush()
    identity = ChannelIdentity(
        connector_id=connector.id,
        platform_user_id=f"outbox-user-{uuid4().hex[:8]}",
        user_id=user.id,
    )
    db.add(identity)
    db.commit()
    inbox_service = ChannelInboxService(
        db,
        task_service=TaskService(db, GENERIC_SETTINGS),
        templates=TEMPLATES,
    )
    command = {
        "name": "run",
        "version": 1,
        "project_id": str(project.id),
        "session_id": str(remote_session.id),
        "template_id": "fixed-template",
    }
    return connector, identity, inbox_service, command


def _processed_task(db, user, project, remote_session):
    connector, identity, service, command = _setup(
        db,
        user,
        project,
        remote_session,
    )
    inbound = service.record_inbound(
        connector.id,
        identity.platform_user_id,
        "outbox-task-message",
        command,
    )
    result = service.process_task_creation(connector.id, inbound.inbound_id)
    assert result.outcome == "completed"
    return connector, identity, service, inbound, result


def _count(db, model):
    return db.scalar(select(func.count()).select_from(model))


def test_successful_task_creates_safe_pending_approval_response_atomically(
    db, user, project, remote_session
):
    connector, identity, service, inbound, result = _processed_task(
        db,
        user,
        project,
        remote_session,
    )
    outbox = db.scalar(
        select(ChannelOutboxMessage).where(
            ChannelOutboxMessage.source_inbound_message_id == inbound.inbound_id
        )
    )
    assert outbox is not None
    assert outbox.connector_id == connector.id
    assert outbox.identity_id == identity.id
    assert outbox.task_id == result.task_id
    assert outbox.source_task_event_id is None
    assert outbox.message_kind == "inbound_task_created"
    assert outbox.message_type == "markdown"
    assert outbox.dedupe_key == f"inbound-response:{inbound.inbound_id}"
    assert str(result.task_id) in outbox.payload_summary
    assert "Owner Approval" in outbox.payload_summary
    assert "Sensitive task description" not in outbox.payload_summary
    assert outbox.status == "pending"
    assert outbox.attempt_count == 0
    assert outbox.claim_owner is None
    assert outbox.claim_token is None

    with db.begin_nested():
        duplicate = service.outbox_service.enqueue_inbound_response(
            inbound.inbound_id,
            task_id=result.task_id,
        )
    assert duplicate.outcome == "duplicate"
    assert duplicate.outbox_id == outbox.id
    assert _count(db, ChannelOutboxMessage) == 1

    task = db.get(Task, result.task_id)
    task.status = "queued"
    db.commit()
    with db.begin_nested():
        duplicate_after_state_change = service.outbox_service.enqueue_inbound_response(
            inbound.inbound_id,
            task_id=result.task_id,
        )
    assert duplicate_after_state_change.outcome == "duplicate"
    assert db.get(ChannelOutboxMessage, outbox.id).payload_summary == outbox.payload_summary


def test_business_failure_response_is_fixed_and_security_rejection_has_no_outbox(
    db, user, project, remote_session
):
    connector, identity, service, command = _setup(
        db,
        user,
        project,
        remote_session,
    )
    unknown = service.record_inbound(
        connector.id,
        identity.platform_user_id,
        "unknown-template-message",
        dict(command, template_id="unknown-template"),
    )
    result = service.process_task_creation(connector.id, unknown.inbound_id)
    assert result.outcome == "rejected"
    response = db.scalar(
        select(ChannelOutboxMessage).where(
            ChannelOutboxMessage.source_inbound_message_id == unknown.inbound_id
        )
    )
    assert response is not None
    assert response.message_kind == "inbound_command_rejected"
    assert response.payload_summary == "无法识别该任务模板。"
    assert response.task_id is None

    secured = service.record_inbound(
        connector.id,
        identity.platform_user_id,
        "revoked-after-receipt",
        command,
    )
    identity = db.get(ChannelIdentity, identity.id)
    identity.enabled = False
    from backend.storage.models.base import utc_now

    identity.revoked_at = utc_now()
    db.commit()
    secured_result = service.process_task_creation(
        connector.id,
        secured.inbound_id,
    )
    assert secured_result.outcome == "rejected"
    assert secured_result.result_code == "identity_disabled"
    assert (
        db.scalar(
            select(ChannelOutboxMessage).where(
                ChannelOutboxMessage.source_inbound_message_id == secured.inbound_id
            )
        )
        is None
    )


def test_enqueue_requires_caller_transaction_and_duplicate_conflict_is_strict(
    db, user, project, remote_session
):
    connector, identity, service, command = _setup(
        db,
        user,
        project,
        remote_session,
    )
    recorded = service.record_inbound(
        connector.id,
        identity.platform_user_id,
        "no-outer-transaction",
        command,
    )
    inbound = db.get(ChannelInboundMessage, recorded.inbound_id)
    inbound.command_status = "rejected"
    inbound.result_code = "invalid_command"
    db.commit()
    with pytest.raises(RuntimeError, match="caller-owned transaction"):
        service.outbox_service.enqueue_inbound_response(inbound.id)

    with db.begin_nested():
        created = service.outbox_service.enqueue_inbound_response(inbound.id)
    assert created.outcome == "created"

    # Conflicting fields for the same deterministic response are not duplicate.
    stored = db.get(ChannelOutboxMessage, created.outbox_id)
    stored.message_kind = "different-kind"
    db.commit()
    with pytest.raises(DomainError) as conflict:
        with db.begin_nested():
            service.outbox_service.enqueue_inbound_response(inbound.id)
    assert conflict.value.detail == "outbox_dedupe_conflict"
    assert _count(db, ChannelOutboxMessage) == 1
    with pytest.raises(DomainError) as message_type:
        service.outbox_service._validate_connector_message_type(
            connector.id,
            "text",
        )
    assert message_type.value.status_code == 422


def test_task_command_response_is_bounded_redacted_and_uses_dedicated_kind(
    db,
    user,
    project,
    remote_session,
):
    connector, identity, service, _command = _setup(
        db,
        user,
        project,
        remote_session,
    )
    recorded = service.record_inbound(
        connector.id,
        identity.platform_user_id,
        "task-command-response",
        {"name": "task_list", "version": 1},
    )
    inbound = db.get(ChannelInboundMessage, recorded.inbound_id)
    inbound.command_status = "completed"
    inbound.result_code = "tasks_listed"
    db.commit()

    with db.begin_nested():
        created = service.outbox_service.enqueue_task_command_response(
            inbound.id,
            "safe api_key=SECRET_VALUE " + "x" * 5000,
        )

    outbox = db.get(ChannelOutboxMessage, created.outbox_id)
    assert created.outcome == "created"
    assert outbox is not None
    assert outbox.message_kind == "inbound_task_command_response"
    assert outbox.message_type == "markdown"
    assert outbox.task_id is None
    assert "SECRET_VALUE" not in outbox.payload_summary
    assert "[REDACTED]" in outbox.payload_summary
    assert len(outbox.payload_summary) == 4000


def test_task_command_response_rejects_empty_text(
    db,
    user,
    project,
    remote_session,
):
    connector, identity, service, _command = _setup(
        db,
        user,
        project,
        remote_session,
    )
    recorded = service.record_inbound(
        connector.id,
        identity.platform_user_id,
        "empty-task-command-response",
        {"name": "approval_list", "version": 1},
    )
    inbound = db.get(ChannelInboundMessage, recorded.inbound_id)
    inbound.command_status = "completed"
    inbound.result_code = "approvals_listed"
    db.commit()

    with pytest.raises(DomainError) as error:
        with db.begin_nested():
            service.outbox_service.enqueue_task_command_response(
                inbound.id,
                "   ",
            )
    assert error.value.status_code == 422
    assert _count(db, ChannelOutboxMessage) == 0


def test_chat_response_uses_dedicated_kind_redaction_and_terminal_status(
    db,
    user,
    project,
    remote_session,
):
    connector, identity, service, _command = _setup(
        db,
        user,
        project,
        remote_session,
    )
    recorded = service.record_inbound(
        connector.id,
        identity.platform_user_id,
        "chat-response-outbox",
        {
            "name": "natural_language_task",
            "version": 1,
            "text": "普通聊天问题",
        },
    )
    inbound = db.get(ChannelInboundMessage, recorded.inbound_id)
    inbound.command_status = "failed"
    inbound.result_code = "chat_timeout"
    db.commit()

    with db.begin_nested():
        created = service.outbox_service.enqueue_chat_response(
            inbound.id,
            "api_key=SECRET_CHAT_VALUE " + "x" * 5000,
        )

    outbox = db.get(ChannelOutboxMessage, created.outbox_id)
    assert outbox is not None
    assert outbox.message_kind == "inbound_chat_response"
    assert outbox.task_id is None
    assert "SECRET_CHAT_VALUE" not in outbox.payload_summary
    assert "[REDACTED]" in outbox.payload_summary
    assert len(outbox.payload_summary) == 4000


def test_task_event_whitelist_uses_link_identity_and_never_copies_content(
    db, user, project, remote_session
):
    connector, identity, service, inbound, result = _processed_task(
        db,
        user,
        project,
        remote_session,
    )
    initial_events = list(
        db.scalars(select(TaskEvent).where(TaskEvent.task_id == result.task_id))
    )
    for event in initial_events:
        with db.begin_nested():
            outcome = service.outbox_service.enqueue_task_event_notification(event.id)
        assert outcome.outcome == "not_applicable"

    started = TaskEvent(
        task_id=result.task_id,
        sequence=4,
        event_type="task.started",
        content="raw stdout and final answer must never leak",
        metadata_json={"raw": "must not copy"},
        created_at=NOW,
    )
    unsupported = TaskEvent(
        task_id=result.task_id,
        sequence=5,
        event_type="task.execution_result",
        content="SECRET_MODEL_ANSWER",
        metadata_json={"raw": "SECRET_OUTPUT"},
        created_at=NOW,
    )
    succeeded = TaskEvent(
        task_id=result.task_id,
        sequence=6,
        event_type="task.succeeded",
        content="SECRET_FINAL_ANSWER",
        metadata_json={"final_answer": "SECRET"},
        created_at=NOW,
    )
    db.add_all([started, unsupported, succeeded])
    db.commit()

    with db.begin_nested():
        created = service.outbox_service.enqueue_task_event_notification(started.id)
    assert created.outcome == "created"
    notice = db.get(ChannelOutboxMessage, created.outbox_id)
    assert notice.connector_id == connector.id
    assert notice.identity_id == identity.id
    assert notice.task_id == result.task_id
    assert notice.source_task_event_id == started.id
    assert notice.source_inbound_message_id is None
    assert notice.message_kind == "task_started"
    assert str(result.task_id) in notice.payload_summary
    assert "raw stdout" not in notice.payload_summary
    assert "SECRET" not in notice.payload_summary

    with db.begin_nested():
        duplicate = service.outbox_service.enqueue_task_event_notification(started.id)
    assert duplicate.outcome == "duplicate"
    with db.begin_nested():
        second_notice = service.outbox_service.enqueue_task_event_notification(
            succeeded.id
        )
    assert second_notice.outcome == "created"
    assert second_notice.outbox_id != created.outbox_id
    stored_second = db.get(ChannelOutboxMessage, second_notice.outbox_id)
    assert stored_second.message_kind == "task_succeeded"
    assert "SECRET" not in stored_second.payload_summary
    with db.begin_nested():
        excluded = service.outbox_service.enqueue_task_event_notification(
            unsupported.id
        )
    assert excluded.outcome == "not_applicable"
    with db.begin_nested():
        missing = service.outbox_service.enqueue_task_event_notification(uuid4())
    assert missing.outcome == "not_applicable"
    assert (
        db.scalar(
            select(func.count())
            .select_from(ChannelOutboxMessage)
            .where(ChannelOutboxMessage.source_task_event_id == unsupported.id)
        )
        == 0
    )


def test_task_event_without_channel_link_is_not_applicable(
    db, user, project, remote_session
):
    task = Task(
        session_id=remote_session.id,
        project_id=project.id,
        user_id=user.id,
        agent_type="codex",
        task_type="agent_task",
        description="web task",
        status="queued",
        priority=5,
    )
    db.add(task)
    db.flush()
    event = TaskEvent(
        task_id=task.id,
        sequence=1,
        event_type="task.started",
        created_at=NOW,
    )
    db.add(event)
    db.commit()
    with db.begin_nested():
        result = ChannelOutboxService(db).enqueue_task_event_notification(event.id)
    assert result.outcome == "not_applicable"
    assert _count(db, ChannelOutboxMessage) == 0


def test_expired_claim_requires_manual_retry_and_old_token_cannot_overwrite(
    db, engine, user, project, remote_session
):
    connector, _identity, service, _inbound, _result = _processed_task(
        db,
        user,
        project,
        remote_session,
    )
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    clock = MutableClock()

    with factory() as claim_db:
        outbox_service = ChannelOutboxService(
            claim_db,
            clock=clock,
            lease_seconds=30,
            max_attempts=3,
            retry_base_seconds=10,
            retry_max_seconds=100,
        )
        first = outbox_service.claim_next(connector.id, owner="worker-a")
    assert first is not None
    assert first.attempt_count == 1
    assert first.claim_owner == "worker-a"
    assert first.lease_expires_at == NOW + timedelta(seconds=30)

    with factory() as claim_db:
        not_due = ChannelOutboxService(claim_db, clock=clock).claim_next(
            connector.id,
            owner="worker-a",
        )
    assert not_due is None

    clock.value = NOW + timedelta(seconds=31)
    with factory() as claim_db:
        second = ChannelOutboxService(claim_db, clock=clock).claim_next(
            connector.id,
            owner="worker-a",
        )
    assert second is None
    with factory() as verify_db:
        unknown = verify_db.get(ChannelOutboxMessage, first.outbox_id)
        assert unknown.status == "failed"
        assert unknown.last_error_code == "delivery_unknown"
        assert unknown.claim_owner is None
        assert unknown.claim_token is None
        assert unknown.attempt_count == 1

    with factory() as update_db:
        old_updated = ChannelOutboxService(update_db, clock=clock).mark_sent(
            first.outbox_id,
            owner=first.claim_owner,
            claim_token=first.claim_token,
            platform_request_id="old-request",
        )
    assert old_updated is False

    with factory() as update_db:
        retry_service = ChannelOutboxService(update_db, clock=clock)
        assert retry_service.retry_delivery_unknown(first.outbox_id) is True
        second = retry_service.claim_next(
            connector.id,
            owner="manual-worker",
        )
        assert second is not None
        assert second.claim_token != first.claim_token
        assert second.attempt_count == 1
        assert retry_service.mark_sent(
            second.outbox_id,
            owner=second.claim_owner,
            claim_token=second.claim_token,
            platform_request_id="new-request",
        ) is True
    db.expire_all()
    stored = db.get(ChannelOutboxMessage, first.outbox_id)
    assert stored.status == "sent"
    assert stored.claim_owner is None
    assert stored.claim_token is None
    assert stored.lease_expires_at is None
    assert stored.platform_request_id == "new-request"
    assert stored.sent_at == clock.value


def test_retry_backoff_permanent_failure_and_attempt_limit(
    db, engine, user, project, remote_session
):
    connector, _identity, service, _inbound, _result = _processed_task(
        db,
        user,
        project,
        remote_session,
    )
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    clock = MutableClock()
    with factory() as session:
        outbox_service = ChannelOutboxService(
            session,
            clock=clock,
            lease_seconds=30,
            max_attempts=2,
            retry_base_seconds=10,
            retry_max_seconds=100,
        )
        first = outbox_service.claim_next(connector.id, owner="retry-worker")
        assert first is not None
        assert outbox_service.schedule_retry(
            first.outbox_id,
            owner=first.claim_owner,
            claim_token=first.claim_token,
            error_code="request_timeout",
        ) is True
    db.expire_all()
    pending = db.get(ChannelOutboxMessage, first.outbox_id)
    assert pending.status == "pending"
    assert pending.next_attempt_at == NOW + timedelta(seconds=10)
    assert pending.claim_owner is None
    assert pending.claim_token is None
    assert pending.last_error_code == "request_timeout"
    assert pending.attempt_count == 1

    clock.value = NOW + timedelta(seconds=9)
    with factory() as session:
        assert ChannelOutboxService(session, clock=clock).claim_next(
            connector.id,
            owner="retry-worker",
        ) is None
    clock.value = NOW + timedelta(seconds=10)
    with factory() as session:
        second = ChannelOutboxService(
            session,
            clock=clock,
            max_attempts=2,
        ).claim_next(connector.id, owner="retry-worker")
        assert second is not None and second.attempt_count == 2
        assert ChannelOutboxService(
            session,
            clock=clock,
            max_attempts=2,
        ).schedule_retry(
            second.outbox_id,
            owner=second.claim_owner,
            claim_token=second.claim_token,
            error_code="rate_limited",
        ) is True
    db.expire_all()
    failed = db.get(ChannelOutboxMessage, first.outbox_id)
    assert failed.status == "failed"
    assert failed.last_error_code == "retry_attempts_exhausted"
    assert failed.claim_owner is None
    assert "rate_limited" not in failed.last_error_code

    assert RETRYABLE_OUTBOX_ERROR_CODES >= {"request_timeout", "rate_limited"}
    assert PERMANENT_OUTBOX_ERROR_CODES >= {
        "permission_denied",
        "recipient_revoked",
        "delivery_unknown",
    }
    with factory() as session:
        with pytest.raises(ValueError, match="Invalid outbox error code"):
            ChannelOutboxService(session).schedule_retry(
                uuid4(),
                owner="worker",
                claim_token=uuid4(),
                error_code="permission_denied",
            )
        with pytest.raises(ValueError, match="Invalid outbox error code"):
            ChannelOutboxService(session).mark_failed(
                uuid4(),
                owner="worker",
                claim_token=uuid4(),
                error_code="request_timeout",
            )


def test_mark_failed_clears_claim_fields(db, engine, user, project, remote_session):
    connector, _identity, service, _inbound, _result = _processed_task(
        db,
        user,
        project,
        remote_session,
    )
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    with factory() as session:
        outbox_service = ChannelOutboxService(session, clock=MutableClock())
        claim = outbox_service.claim_next(connector.id, owner="failed-worker")
        assert claim is not None
        assert outbox_service.mark_failed(
            claim.outbox_id,
            owner=claim.claim_owner,
            claim_token=claim.claim_token,
            error_code="permission_denied",
        ) is True
        assert outbox_service.mark_failed(
            claim.outbox_id,
            owner=claim.claim_owner,
            claim_token=claim.claim_token,
            error_code="permission_denied",
        ) is False
    db.expire_all()
    record = db.get(ChannelOutboxMessage, claim.outbox_id)
    assert record.status == "failed"
    assert record.last_error_code == "permission_denied"
    assert record.claim_owner is None and record.claim_token is None
    assert record.lease_expires_at is None and record.next_attempt_at is None
