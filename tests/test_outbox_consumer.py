import asyncio
from datetime import UTC, datetime, timedelta
import threading
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, event, select
from sqlalchemy.orm import sessionmaker

from backend.channels.outbox_consumer import (
    ChannelOutboxConsumer,
    _InvalidMessage,
    _render_natural_language_task_created,
    _render_safe_message,
    _render_task_success,
    _change_summary,
    _task_status_message,
)
from backend.channels.task_intent import PreparedTaskSubmission
from backend.channels.transport import SendReceipt, SenderError
from backend.channels.wecom_sender import WeComSdkSender
from backend.services.channel_inbox_service import (
    ChannelInboxService,
    ChannelTaskTemplate,
)
from backend.services.channel_outbox_service import (
    ChannelOutboxService,
    OutboxClaim,
)
from backend.services.errors import DomainError
from backend.services.task_service import TaskService
from backend.settings import Settings
from backend.storage.models import (
    Approval,
    Base,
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


NOW = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
EXPECTED_TASK_STATUS_DESCRIPTIONS = {
    "pending_approval": "等待 Owner 在现有 Mobile Web/API 审批。",
    "pending": "任务等待执行。",
    "queued": "任务已进入执行队列，等待 Worker。",
    "running": "任务正在执行。",
    "succeeded": "任务执行成功。",
    "failed": "任务执行失败。",
    "cancelled": "任务已取消。",
    "timed_out": "任务执行超时。",
    "interrupted": "任务执行中断。",
}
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
        description="Consumer test template description must not be sent.",
        priority=5,
        timeout_seconds=60,
    )
}


class FakeSender:
    def __init__(
        self,
        *,
        connected=True,
        reset=False,
        receipt=None,
        exception=None,
        delay_event=None,
        entered_event=None,
    ):
        self.connected = connected
        self.reset = reset
        self.receipt = receipt or SendReceipt(
            success=True,
            platform_request_id="platform-req-1",
        )
        self.exception = exception
        self.delay_event = delay_event
        self.entered_event = entered_event
        self.calls = []
        self.send_threads = []

    @property
    def is_connected(self):
        return self.connected

    @property
    def requires_reset(self):
        return self.reset

    async def send_markdown(self, userid, safe_text):
        self.send_threads.append(threading.get_ident())
        self.calls.append((userid, safe_text))
        if self.entered_event is not None:
            self.entered_event.set()
        if self.delay_event is not None:
            await self.delay_event.wait()
        if self.exception is not None:
            raise self.exception
        return self.receipt


def _setup(db, user, project, remote_session):
    connector = ChannelConnector(
        channel_type="wecom",
        enabled=True,
        bot_id=f"consumer-bot-{uuid4()}",
        secret_target=f"RemoteAgent/Channels/WeCom/{uuid4()}",
    )
    db.add(connector)
    db.flush()
    identity = ChannelIdentity(
        connector_id=connector.id,
        platform_user_id=f"consumer-user-{uuid4().hex[:8]}",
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
        f"consumer-message-{uuid4()}",
        {
            "name": "run",
            "version": 1,
            "project_id": str(project.id),
            "session_id": str(remote_session.id),
            "template_id": "fixed-template",
        },
    )
    processed = service.process_task_creation(connector.id, inbound.inbound_id)
    assert processed.outcome == "completed"
    outbox = db.scalar(
        select(ChannelOutboxMessage).where(
            ChannelOutboxMessage.source_inbound_message_id == inbound.inbound_id
        )
    )
    assert outbox is not None
    assert outbox.message_type == "markdown"
    ids = {
        "connector_id": connector.id,
        "identity_id": identity.id,
        "user_id": user.id,
        "task_id": processed.task_id,
        "outbox_id": outbox.id,
        "platform_user_id": identity.platform_user_id,
    }
    db.rollback()
    return ids


def _setup_natural_language(db, user, project, remote_session):
    connector = ChannelConnector(
        channel_type="wecom",
        enabled=True,
        bot_id=f"natural-consumer-bot-{uuid4()}",
        secret_target=f"RemoteAgent/Channels/WeCom/{uuid4()}",
    )
    db.add(connector)
    db.flush()
    identity = ChannelIdentity(
        connector_id=connector.id,
        platform_user_id=f"natural-consumer-{uuid4().hex[:8]}",
        user_id=user.id,
    )
    db.add(identity)
    db.commit()
    prompt = "PRIVATE_NATURAL_LANGUAGE_PROMPT_MUST_NOT_BE_SENT"
    service = ChannelInboxService(
        db,
        task_service=TaskService(db, SETTINGS),
        templates=TEMPLATES,
    )
    inbound = service.record_inbound(
        connector.id,
        identity.platform_user_id,
        f"natural-consumer-message-{uuid4()}",
        {
            "name": "natural_language_task",
            "version": 1,
            "text": prompt,
        },
    )
    processed = service.process_task_creation(
        connector.id,
        inbound.inbound_id,
        prepared_submission=PreparedTaskSubmission(
            prompt=prompt,
            project_id=project.id,
            session_id=remote_session.id,
        ),
    )
    assert processed.outcome == "completed"
    outbox = db.scalar(
        select(ChannelOutboxMessage).where(
            ChannelOutboxMessage.source_inbound_message_id
            == inbound.inbound_id
        )
    )
    assert outbox is not None
    assert outbox.message_kind == "inbound_natural_language_task_created"
    assert outbox.payload_summary is None
    ids = {
        "connector_id": connector.id,
        "identity_id": identity.id,
        "user_id": user.id,
        "task_id": processed.task_id,
        "project_id": project.id,
        "session_id": remote_session.id,
        "outbox_id": outbox.id,
        "platform_user_id": identity.platform_user_id,
    }
    db.rollback()
    return ids, prompt


def _consume(engine, ids, sender, *, owner="consumer-1", clock=lambda: NOW):
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    consumer = ChannelOutboxConsumer(
        factory,
        sender,
        connector_id=ids["connector_id"],
        claim_owner=owner,
        clock=clock,
    )
    return consumer, asyncio.run(consumer.run_once())


def _mark_initial_response_sent(db, ids):
    outbox = db.get(ChannelOutboxMessage, ids["outbox_id"])
    outbox.status = "sent"
    outbox.sent_at = NOW
    db.commit()


def _enqueue_success_outbox(
    db,
    ids,
    *,
    final_answer,
    result_summary,
    final_answer_truncated=False,
):
    _mark_initial_response_sent(db, ids)
    task = db.get(Task, ids["task_id"])
    task.status = "succeeded"
    task.result_summary = result_summary
    task.final_answer = final_answer
    task.final_answer_truncated = final_answer_truncated
    task.finished_at = NOW
    event = TaskEvent(
        task_id=task.id,
        sequence=100,
        event_type="task.succeeded",
        created_at=NOW,
    )
    db.add(event)
    db.flush()
    result = ChannelOutboxService(db).enqueue_task_event_notification(event.id)
    assert result.outcome == "created"
    assert result.outbox_id is not None
    db.commit()
    return result.outbox_id


def _enqueue_status_outbox(db, ids, *, task_id, message_id):
    _mark_initial_response_sent(db, ids)
    service = ChannelInboxService(
        db,
        task_service=TaskService(db, SETTINGS),
        templates=TEMPLATES,
    )
    inbound = service.record_inbound(
        ids["connector_id"],
        ids["platform_user_id"],
        message_id,
        {
            "name": "status",
            "version": 1,
            "task_id": str(task_id),
        },
    )
    processed = service.process_task_creation(
        ids["connector_id"],
        inbound.inbound_id,
    )
    assert processed.outcome == "completed"
    db.commit()
    outbox = db.scalar(
        select(ChannelOutboxMessage).where(
            ChannelOutboxMessage.source_inbound_message_id == inbound.inbound_id
        )
    )
    assert outbox is not None
    return outbox.id


def test_consumer_sends_safe_text_and_marks_sent(
    engine, db, user, project, remote_session
):
    ids = _setup(db, user, project, remote_session)
    sender = FakeSender()
    _consumer, result = _consume(engine, ids, sender)
    assert result.outcome == "sent"
    assert result.platform_request_id == "platform-req-1"
    assert sender.calls == [
        (
            ids["platform_user_id"],
            f"任务已创建（Task ID: {ids['task_id']}），正在等待 Owner Approval。",
        )
    ]
    db.expire_all()
    outbox = db.get(ChannelOutboxMessage, ids["outbox_id"])
    assert outbox.status == "sent"
    assert outbox.platform_request_id == "platform-req-1"
    assert outbox.claim_owner is None
    assert outbox.claim_token is None
    assert outbox.sent_at == NOW
    assert "Consumer test template description" not in sender.calls[0][1]


def test_natural_language_creation_reply_is_fixed_and_retries_without_duplicates(
    engine,
    db,
    user,
    project,
    remote_session,
):
    ids, prompt = _setup_natural_language(
        db,
        user,
        project,
        remote_session,
    )
    first_sender = FakeSender(
        exception=SenderError("request_timeout", retryable=True)
    )
    _consumer, first = _consume(engine, ids, first_sender)

    assert first.outcome == "retry_scheduled"
    db.expire_all()
    pending = db.get(ChannelOutboxMessage, ids["outbox_id"])
    assert pending.status == "pending"
    assert pending.attempt_count == 1
    assert pending.last_error_code == "request_timeout"

    second_sender = FakeSender()
    _consumer, second = _consume(
        engine,
        ids,
        second_sender,
        owner="natural-consumer-retry",
        clock=lambda: NOW + timedelta(seconds=31),
    )

    assert second.outcome == "sent"
    assert len(second_sender.calls) == 1
    recipient, safe_text = second_sender.calls[0]
    assert recipient == ids["platform_user_id"]
    assert f"Task ID: {ids['task_id']}" in safe_text
    assert f"Project ID: {ids['project_id']}" in safe_text
    assert f"Session ID: {ids['session_id']}" in safe_text
    assert "Task Status: pending_approval" in safe_text
    assert "Owner" in safe_text
    assert prompt not in safe_text
    assert "PRIVATE" not in safe_text
    db.expire_all()
    assert db.get(ChannelOutboxMessage, ids["outbox_id"]).status == "sent"
    assert len(list(db.scalars(select(Task)))) == 1
    assert len(list(db.scalars(select(ChannelInboundMessage)))) == 1


@pytest.mark.parametrize(
    ("task_status", "expected_description"),
    list(EXPECTED_TASK_STATUS_DESCRIPTIONS.items()),
)
def test_natural_language_creation_reply_accepts_every_known_task_status(
    engine,
    db,
    user,
    project,
    remote_session,
    task_status,
    expected_description,
):
    ids, prompt = _setup_natural_language(
        db,
        user,
        project,
        remote_session,
    )
    task = db.get(Task, ids["task_id"])
    task.status = task_status
    db.commit()
    sender = FakeSender()

    _consumer, result = _consume(engine, ids, sender)

    assert result.outcome == "sent"
    assert len(sender.calls) == 1
    _recipient, safe_text = sender.calls[0]
    assert f"Task ID: {ids['task_id']}" in safe_text
    assert f"Project ID: {ids['project_id']}" in safe_text
    assert f"Session ID: {ids['session_id']}" in safe_text
    assert f"Task Status: {task_status}" in safe_text
    assert expected_description in safe_text
    assert prompt not in safe_text
    assert "PRIVATE" not in safe_text
    db.expire_all()
    outbox = db.get(ChannelOutboxMessage, ids["outbox_id"])
    assert outbox.status == "sent"
    assert outbox.last_error_code is None


@pytest.mark.parametrize(
    "advanced_status",
    ["queued", "running", "succeeded", "cancelled"],
)
def test_natural_language_creation_retry_survives_task_state_progression(
    engine,
    db,
    user,
    project,
    remote_session,
    advanced_status,
):
    ids, prompt = _setup_natural_language(
        db,
        user,
        project,
        remote_session,
    )
    first_sender = FakeSender(
        exception=SenderError("request_timeout", retryable=True)
    )
    _consumer, first = _consume(engine, ids, first_sender)
    assert first.outcome == "retry_scheduled"

    db.expire_all()
    task = db.get(Task, ids["task_id"])
    task.status = advanced_status
    db.commit()

    second_sender = FakeSender()
    _consumer, second = _consume(
        engine,
        ids,
        second_sender,
        owner="natural-state-retry",
        clock=lambda: NOW + timedelta(seconds=31),
    )

    assert second.outcome == "sent"
    assert len(second_sender.calls) == 1
    _recipient, safe_text = second_sender.calls[0]
    assert f"Task Status: {advanced_status}" in safe_text
    assert (
        EXPECTED_TASK_STATUS_DESCRIPTIONS[advanced_status] in safe_text
    )
    assert prompt not in safe_text
    db.expire_all()
    outbox = db.get(ChannelOutboxMessage, ids["outbox_id"])
    assert outbox.status == "sent"
    assert outbox.last_error_code is None
    assert outbox.attempt_count == 2
    assert len(list(db.scalars(select(Task)))) == 1
    assert len(list(db.scalars(select(Approval)))) == 1
    assert len(list(db.scalars(select(ChannelTaskLink)))) == 1
    assert len(list(db.scalars(select(ChannelOutboxMessage)))) == 1


def test_natural_language_creation_reply_rejects_unknown_task_status(
    engine,
    db,
    user,
    project,
    remote_session,
):
    ids, _prompt = _setup_natural_language(
        db,
        user,
        project,
        remote_session,
    )
    task = db.get(Task, ids["task_id"])
    task.status = "unexpected_status"
    db.commit()
    sender = FakeSender()

    _consumer, result = _consume(engine, ids, sender)

    assert result.outcome == "failed"
    assert result.error_code == "unsupported_message_format"
    assert sender.calls == []
    db.expire_all()
    outbox = db.get(ChannelOutboxMessage, ids["outbox_id"])
    assert outbox.status == "failed"
    assert outbox.last_error_code == "unsupported_message_format"


@pytest.mark.parametrize(
    "case",
    [
        "wrong_owner",
        "wrong_connector",
        "wrong_identity",
        "missing_link",
        "wrong_link",
    ],
)
def test_natural_language_status_relaxation_keeps_identity_and_link_checks(
    engine,
    db,
    user,
    other_user,
    project,
    remote_session,
    case,
):
    ids, prompt = _setup_natural_language(
        db,
        user,
        project,
        remote_session,
    )
    task = db.get(Task, ids["task_id"])
    task.status = "running"
    link = db.scalar(
        select(ChannelTaskLink).where(
            ChannelTaskLink.task_id == task.id
        )
    )
    assert link is not None

    if case == "wrong_owner":
        task.user_id = other_user.id
    elif case == "wrong_connector":
        other_connector = ChannelConnector(
            channel_type="wecom",
            enabled=True,
            bot_id=f"wrong-connector-{uuid4()}",
            secret_target=f"RemoteAgent/Channels/WeCom/{uuid4()}",
        )
        db.add(other_connector)
        db.flush()
        other_identity = ChannelIdentity(
            connector_id=other_connector.id,
            platform_user_id=f"wrong-identity-{uuid4().hex[:8]}",
            user_id=user.id,
        )
        db.add(other_identity)
        db.flush()
        other_inbound = ChannelInboundMessage(
            connector_id=other_connector.id,
            identity_id=other_identity.id,
            platform_message_id=f"wrong-connector-message-{uuid4()}",
            command_status="completed",
            normalized_command={
                "name": "natural_language_task",
                "version": 1,
                "text": prompt,
            },
        )
        db.add(other_inbound)
        db.flush()
        link.connector_id = other_connector.id
        link.identity_id = other_identity.id
        link.origin_inbound_message_id = other_inbound.id
    elif case == "wrong_identity":
        identity = db.get(ChannelIdentity, ids["identity_id"])
        identity.user_id = other_user.id
    elif case == "missing_link":
        db.delete(link)
    else:
        other_task = Task(
            session_id=remote_session.id,
            project_id=project.id,
            user_id=user.id,
            agent_type="codex",
            task_type="agent_task",
            description="another task owned by the same user",
            status="running",
            priority=5,
            timeout_seconds=60,
            policy_decision_required=False,
        )
        db.add(other_task)
        db.flush()
        link.task_id = other_task.id
    db.commit()
    sender = FakeSender()

    _consumer, result = _consume(engine, ids, sender)

    assert result.outcome == "failed"
    assert result.error_code == "unsupported_message_format"
    assert sender.calls == []
    db.expire_all()
    outbox = db.get(ChannelOutboxMessage, ids["outbox_id"])
    assert outbox.status == "failed"
    assert outbox.last_error_code == "unsupported_message_format"


@pytest.mark.parametrize(
    (
        "final_answer",
        "result_summary",
        "final_answer_truncated",
        "expected",
        "forbidden",
    ),
    [
        (
            "persisted final answer",
            "compact fallback summary",
            False,
            ["persisted final answer"],
            ["compact fallback summary"],
        ),
        (
            None,
            "compact fallback summary",
            False,
            ["compact fallback summary"],
            [],
        ),
        (
            "",
            "must not replace empty final answer",
            False,
            ["最终答案为空。"],
            ["must not replace empty final answer"],
        ),
        (
            "stored answer",
            "summary",
            True,
            ["stored answer", "最终答案在保存时已被截断"],
            [],
        ),
    ],
)
def test_success_notification_uses_persisted_final_answer_semantics(
    engine,
    db,
    user,
    project,
    remote_session,
    final_answer,
    result_summary,
    final_answer_truncated,
    expected,
    forbidden,
):
    ids = _setup(db, user, project, remote_session)
    outbox_id = _enqueue_success_outbox(
        db,
        ids,
        final_answer=final_answer,
        result_summary=result_summary,
        final_answer_truncated=final_answer_truncated,
    )
    sender = FakeSender()
    _consumer, result = _consume(engine, ids, sender)
    assert result.outcome == "sent"
    assert len(sender.calls) == 1
    text = sender.calls[0][1]
    assert f"Task ID: {ids['task_id']}" in text
    for item in expected:
        assert item in text
    for item in forbidden:
        assert item not in text
    db.expire_all()
    outbox = db.get(ChannelOutboxMessage, outbox_id)
    assert outbox is not None and outbox.status == "sent"
    if final_answer:
        assert final_answer not in (outbox.payload_summary or "")


@pytest.mark.parametrize(
    ("event_type", "task_status", "expected"),
    [
        ("task.started", "running", "任务已开始运行。Task ID:"),
        ("task.failed", "failed", "任务执行失败。Task ID:"),
        ("task.cancelled", "cancelled", "任务已取消。Task ID:"),
        ("task.timed_out", "timed_out", "任务已超时。Task ID:"),
        ("task.interrupted", "interrupted", "任务已中断。Task ID:"),
    ],
)
def test_non_success_notifications_keep_fixed_status_semantics(
    engine,
    db,
    user,
    project,
    remote_session,
    event_type,
    task_status,
    expected,
):
    ids = _setup(db, user, project, remote_session)
    _mark_initial_response_sent(db, ids)
    task = db.get(Task, ids["task_id"])
    task.status = task_status
    task.final_answer = "must not be sent by non-success notification"
    event = TaskEvent(
        task_id=task.id,
        sequence=100,
        event_type=event_type,
        created_at=NOW,
    )
    db.add(event)
    db.flush()
    created = ChannelOutboxService(db).enqueue_task_event_notification(event.id)
    assert created.outcome == "created"
    db.commit()

    sender = FakeSender()
    _consumer, result = _consume(engine, ids, sender)
    assert result.outcome == "sent"
    text = sender.calls[0][1]
    assert text.startswith(expected)
    assert str(ids["task_id"]) in text
    assert "must not be sent by non-success notification" not in text


def test_long_unicode_markdown_is_truncated_on_character_boundaries(
    engine,
    db,
    user,
    project,
    remote_session,
):
    ids = _setup(db, user, project, remote_session)
    answer = (
        "# 标题\n"
        + ("中文🙂abc\n" * 3000)
        + "```python\nprint('tail')\n```"
    )
    outbox_id = _enqueue_success_outbox(
        db,
        ids,
        final_answer=answer,
        result_summary="summary",
    )
    sender = FakeSender()
    _consumer, result = _consume(engine, ids, sender)
    assert result.outcome == "sent"
    sent = sender.calls[0][1]
    encoded = sent.encode("utf-8")
    assert len(encoded) <= 20_000
    assert encoded.decode("utf-8") == sent
    assert sent.startswith("任务已成功完成。")
    assert "# 标题" in sent
    assert "完整内容请在 Mobile Web 查看任务详情" in sent
    assert answer not in sent
    db.expire_all()
    outbox = db.get(ChannelOutboxMessage, outbox_id)
    assert outbox is not None
    assert "中文" not in (outbox.payload_summary or "")


@pytest.mark.parametrize(
    ("task_status", "expected"),
    [
        ("pending_approval", "等待 Owner 在现有 Mobile Web/API 审批"),
        ("pending", "任务等待执行"),
        ("queued", "任务已进入执行队列，等待 Worker"),
        ("running", "任务正在执行"),
        ("succeeded", "status final answer"),
        ("failed", "safe failure summary"),
        ("cancelled", "任务已取消"),
        ("timed_out", "任务执行超时"),
        ("interrupted", "任务执行中断"),
    ],
)
def test_status_query_renders_owner_scoped_task_state(
    engine,
    db,
    user,
    project,
    remote_session,
    task_status,
    expected,
):
    ids = _setup(db, user, project, remote_session)
    task = db.get(Task, ids["task_id"])
    task.status = task_status
    task.started_at = NOW if task_status != "pending_approval" else None
    task.finished_at = (
        NOW
        if task_status
        in {"succeeded", "failed", "cancelled", "timed_out", "interrupted"}
        else None
    )
    if task_status == "succeeded":
        task.final_answer = "status final answer"
        task.final_answer_truncated = True
    if task_status == "failed":
        task.error_message = "safe failure summary"
    db.commit()
    outbox_id = _enqueue_status_outbox(
        db,
        ids,
        task_id=task.id,
        message_id=f"status-{task_status}",
    )
    sender = FakeSender()
    _consumer, result = _consume(engine, ids, sender)
    assert result.outcome == "sent"
    text = sender.calls[0][1]
    assert f"Task ID: {ids['task_id']}" in text
    assert f"Task Status: {task_status}" in text
    assert f"Project ID: {project.id}" in text
    assert f"Session ID: {remote_session.id}" in text
    assert "Created At:" in text
    assert expected in text
    if task_status == "succeeded":
        assert "最终答案在保存时已被截断" in text
    db.expire_all()
    outbox = db.get(ChannelOutboxMessage, outbox_id)
    assert outbox is not None and outbox.status == "sent"
    assert outbox.payload_summary is None


@pytest.mark.parametrize(
    ("final_answer", "result_summary", "expected", "forbidden"),
    [
        (
            None,
            "status summary fallback",
            "status summary fallback",
            "最终答案为空。",
        ),
        (
            "",
            "status summary must not replace empty answer",
            "最终答案为空。",
            "status summary must not replace empty answer",
        ),
    ],
)
def test_status_query_success_keeps_null_and_empty_semantics(
    engine,
    db,
    user,
    project,
    remote_session,
    final_answer,
    result_summary,
    expected,
    forbidden,
):
    ids = _setup(db, user, project, remote_session)
    task = db.get(Task, ids["task_id"])
    task.status = "succeeded"
    task.final_answer = final_answer
    task.final_answer_truncated = False
    task.result_summary = result_summary
    db.commit()
    _enqueue_status_outbox(
        db,
        ids,
        task_id=task.id,
        message_id=f"status-success-{final_answer!r}",
    )
    sender = FakeSender()
    _consumer, result = _consume(engine, ids, sender)
    assert result.outcome == "sent"
    text = sender.calls[0][1]
    assert expected in text
    assert forbidden not in text


def test_status_query_for_missing_or_foreign_task_is_indistinguishable(
    engine,
    db,
    user,
    other_user,
    project,
    remote_session,
):
    foreign = Task(
        user=other_user,
        project=project,
        session=remote_session,
        task_type="agent_task",
        description="foreign status task",
        status="succeeded",
        priority=5,
        final_answer="foreign task answer",
        policy_decision_required=False,
    )
    db.add(foreign)
    db.commit()

    texts = []
    for message_id, task_id in (
        ("foreign-status", foreign.id),
        ("missing-status", uuid4()),
    ):
        ids = _setup(db, user, project, remote_session)
        outbox_id = _enqueue_status_outbox(
            db,
            ids,
            task_id=task_id,
            message_id=message_id,
        )
        sender = FakeSender()
        _consumer, result = _consume(engine, ids, sender)
        assert result.outcome == "sent"
        texts.append(sender.calls[0][1])
        db.expire_all()
        outbox = db.get(ChannelOutboxMessage, outbox_id)
        assert outbox is not None
        assert outbox.message_kind == "inbound_task_unavailable"
        assert outbox.payload_summary is None

    assert texts == ["任务不存在或不可用。", "任务不存在或不可用。"]
    assert "foreign" not in "".join(texts)


def test_success_notification_retry_keeps_outbox_and_does_not_recreate_task(
    engine,
    db,
    user,
    project,
    remote_session,
):
    ids = _setup(db, user, project, remote_session)
    outbox_id = _enqueue_success_outbox(
        db,
        ids,
        final_answer="eventual final answer",
        result_summary="summary",
    )
    first_sender = FakeSender(
        exception=SenderError("request_timeout", retryable=True)
    )
    _consumer, first = _consume(engine, ids, first_sender)
    assert first.outcome == "retry_scheduled"
    assert first.outbox_id == outbox_id
    db.expire_all()
    assert db.get(Task, ids["task_id"]).id == ids["task_id"]
    assert db.get(ChannelOutboxMessage, outbox_id).status == "pending"

    second_sender = FakeSender()
    _consumer, second = _consume(
        engine,
        ids,
        second_sender,
        owner="consumer-retry",
        clock=lambda: NOW + timedelta(seconds=31),
    )
    assert second.outcome == "sent"
    assert "eventual final answer" in second_sender.calls[0][1]
    assert db.get(ChannelOutboxMessage, outbox_id).status == "sent"
    assert len(list(db.scalars(select(Task)))) == 1


def test_wecom_ack_timeout_is_delivery_unknown_and_manual_retry_requeues(
    engine,
    db,
    user,
    project,
    remote_session,
):
    ids = _setup(db, user, project, remote_session)
    outbox_id = _enqueue_success_outbox(
        db,
        ids,
        final_answer="answer requiring manual retry",
        result_summary="summary",
    )

    class TimeoutClient:
        is_connected = True

        def __init__(self):
            self.calls = 0

        async def send_message(self, _userid, _body):
            self.calls += 1
            raise TimeoutError("synthetic ack timeout")

    timeout_client = TimeoutClient()
    sender = WeComSdkSender(timeout_client, hard_timeout_seconds=1.0)
    _consumer, first = _consume(engine, ids, sender)
    assert first.outcome == "delivery_unknown"
    assert first.error_code == "delivery_unknown"
    assert timeout_client.calls == 1
    db.expire_all()
    outbox = db.get(ChannelOutboxMessage, outbox_id)
    assert outbox is not None
    assert outbox.status == "failed"
    assert outbox.last_error_code == "delivery_unknown"

    no_resend_sender = FakeSender()
    _consumer, second = _consume(
        engine,
        ids,
        no_resend_sender,
        owner="unknown-not-retried",
        clock=lambda: NOW + timedelta(days=1),
    )
    assert second.outcome == "idle"
    assert no_resend_sender.calls == []

    with sessionmaker(bind=engine, expire_on_commit=False)() as retry_db:
        assert ChannelOutboxService(retry_db).retry_delivery_unknown(
            outbox_id
        ) is True
        retry_db.commit()
    retry_sender = FakeSender()
    _consumer, retried = _consume(
        engine,
        ids,
        retry_sender,
        owner="manual-retry",
    )
    assert retried.outcome == "sent"
    assert "answer requiring manual retry" in retry_sender.calls[0][1]
    db.expire_all()
    retried_outbox = db.get(ChannelOutboxMessage, outbox_id)
    assert retried_outbox.status == "sent"
    assert retried_outbox.last_error_code is None


def test_text_outbox_is_rejected_before_legacy_markdown_sender(
    engine,
    db,
    user,
    project,
    remote_session,
):
    ids = _setup(db, user, project, remote_session)
    outbox = db.get(ChannelOutboxMessage, ids["outbox_id"])
    outbox.message_type = "text"
    db.commit()
    sender = FakeSender()

    _consumer, result = _consume(engine, ids, sender)

    assert result.outcome == "failed"
    assert result.error_code == "unsupported_message_format"
    assert sender.calls == []
    db.expire_all()
    stored = db.get(ChannelOutboxMessage, ids["outbox_id"])
    assert stored.status == "failed"
    assert stored.last_error_code == "unsupported_message_format"


@pytest.mark.parametrize(
    ("case", "expected_code"),
    [
        ("connector_disabled", "connector_disabled"),
        ("identity_disabled", "identity_disabled"),
        ("identity_revoked", "recipient_revoked"),
        ("user_inactive", "recipient_inactive"),
    ],
)
def test_consumer_revalidates_before_network(
    engine, db, user, project, remote_session, case, expected_code
):
    ids = _setup(db, user, project, remote_session)
    connector = db.get(ChannelConnector, ids["connector_id"])
    identity = db.get(ChannelIdentity, ids["identity_id"])
    target = db.get(User, ids["user_id"])
    if case == "connector_disabled":
        connector.enabled = False
    elif case == "identity_disabled":
        identity.enabled = False
    elif case == "identity_revoked":
        from backend.storage.models.base import utc_now

        identity.enabled = False
        identity.revoked_at = utc_now()
    else:
        target.status = "disabled"
    db.commit()
    sender = FakeSender()
    _consumer, result = _consume(engine, ids, sender)
    assert result.outcome == "failed"
    assert result.error_code == expected_code
    assert sender.calls == []
    db.expire_all()
    outbox = db.get(ChannelOutboxMessage, ids["outbox_id"])
    assert outbox.status == "failed"
    assert outbox.last_error_code == expected_code
    assert outbox.claim_owner is None and outbox.claim_token is None


def test_claim_taken_over_before_validation_is_not_sent(
    engine, db, user, project, remote_session, monkeypatch
):
    ids = _setup(db, user, project, remote_session)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    with factory() as claim_db:
        old = ChannelOutboxService(claim_db, clock=lambda: NOW).claim_next(
            ids["connector_id"],
            owner="old-consumer",
        )
    assert old is not None
    with factory() as claim_db:
        outbox = claim_db.get(ChannelOutboxMessage, old.outbox_id)
        outbox.claim_token = uuid4()
        outbox.claim_owner = "new-consumer"
        claim_db.commit()
    sender = FakeSender()
    consumer = ChannelOutboxConsumer(
        factory,
        sender,
        connector_id=ids["connector_id"],
        claim_owner="old-consumer",
        clock=lambda: NOW,
    )
    monkeypatch.setattr(consumer, "_claim", lambda: old)
    result = asyncio.run(consumer.run_once())
    assert result.outcome == "stale_claim"
    assert sender.calls == []


@pytest.mark.parametrize(
    ("error_code", "retryable", "expected_outcome", "expected_status"),
    [
        ("request_timeout", True, "retry_scheduled", "pending"),
        ("network_unavailable", True, "retry_scheduled", "pending"),
        ("unknown_platform_error", False, "failed", "failed"),
        ("permission_denied", False, "failed", "failed"),
    ],
)
def test_sender_errors_update_outbox_with_fixed_code(
    engine,
    db,
    user,
    project,
    remote_session,
    error_code,
    retryable,
    expected_outcome,
    expected_status,
):
    ids = _setup(db, user, project, remote_session)
    sender = FakeSender(
        exception=SenderError(error_code, retryable=retryable)
    )
    _consumer, result = _consume(engine, ids, sender)
    assert result.outcome == expected_outcome
    assert result.error_code == error_code
    assert len(sender.calls) == 1
    db.expire_all()
    outbox = db.get(ChannelOutboxMessage, ids["outbox_id"])
    assert outbox.status == expected_status
    assert outbox.last_error_code == error_code
    assert outbox.claim_owner is None and outbox.claim_token is None
    if retryable:
        assert outbox.next_attempt_at is not None
        assert outbox.attempt_count == 1


def test_unknown_sender_exception_and_failed_receipt_are_terminal(
    engine, db, user, project, remote_session
):
    ids = _setup(db, user, project, remote_session)
    sender = FakeSender(exception=RuntimeError("raw secret sdk failure"))
    _consumer, result = _consume(engine, ids, sender)
    assert result.outcome == "failed"
    assert result.error_code == "unknown_platform_error"
    db.expire_all()
    outbox = db.get(ChannelOutboxMessage, ids["outbox_id"])
    assert outbox.status == "failed"
    assert "raw secret" not in (outbox.last_error_code or "")

    ids = _setup(
        db,
        db.get(User, ids["user_id"]),
        db.get(Project, project.id),
        db.get(SessionRecord, remote_session.id),
    )
    sender = FakeSender(receipt=SendReceipt(success=False))
    _consumer, result = _consume(engine, ids, sender)
    assert result.outcome == "failed"
    assert result.error_code == "unknown_platform_error"


@pytest.mark.parametrize("method_name", ["_mark_sent", "_schedule_retry", "_mark_failed"])
def test_false_cas_update_returns_stale_without_resend(
    engine, db, user, project, remote_session, monkeypatch, method_name
):
    ids = _setup(db, user, project, remote_session)
    exception = (
        SenderError("request_timeout", retryable=True)
        if method_name == "_schedule_retry"
        else SenderError("permission_denied", retryable=False)
        if method_name == "_mark_failed"
        else None
    )
    sender = FakeSender(exception=exception)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    consumer = ChannelOutboxConsumer(
        factory,
        sender,
        connector_id=ids["connector_id"],
        claim_owner="consumer-cas",
        clock=lambda: NOW,
    )
    monkeypatch.setattr(consumer, method_name, lambda *_args, **_kwargs: False)
    result = asyncio.run(consumer.run_once())
    assert result.outcome == "stale_claim"
    assert len(sender.calls) == 1


def test_database_update_failure_after_network_does_not_resend(
    engine, db, user, project, remote_session, monkeypatch
):
    ids = _setup(db, user, project, remote_session)
    sender = FakeSender()
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    consumer = ChannelOutboxConsumer(
        factory,
        sender,
        connector_id=ids["connector_id"],
        claim_owner="consumer-db-fail",
        clock=lambda: NOW,
    )

    def fail_update(*_args, **_kwargs):
        raise RuntimeError("simulated database update failure")

    monkeypatch.setattr(consumer, "_mark_sent", fail_update)
    with pytest.raises(RuntimeError, match="database update failure"):
        asyncio.run(consumer.run_once())
    assert len(sender.calls) == 1
    db.expire_all()
    outbox = db.get(ChannelOutboxMessage, ids["outbox_id"])
    assert outbox.status == "sending"
    assert outbox.claim_owner == "consumer-db-fail"

    monkeypatch.undo()
    _consumer, second = _consume(
        engine,
        ids,
        sender,
        owner="another-consumer",
    )
    assert second.outcome == "idle"
    assert len(sender.calls) == 1


def test_cancelled_error_propagates_and_leaves_sending_claim(
    engine, db, user, project, remote_session
):
    ids = _setup(db, user, project, remote_session)
    sender = FakeSender(exception=asyncio.CancelledError())
    with pytest.raises(asyncio.CancelledError):
        _consume(engine, ids, sender)
    assert len(sender.calls) == 1
    db.expire_all()
    outbox = db.get(ChannelOutboxMessage, ids["outbox_id"])
    assert outbox.status == "sending"
    assert outbox.claim_token is not None
    assert outbox.last_error_code is None


@pytest.mark.parametrize(
    ("tamper_kind", "tamper_payload"),
    [
        ("unknown_kind", "safe"),
        ("inbound_task_created", "https://evil.invalid/arbitrary"),
    ],
)
def test_unknown_kind_or_unexpected_payload_is_not_sent(
    engine, db, user, project, remote_session, tamper_kind, tamper_payload
):
    ids = _setup(db, user, project, remote_session)
    outbox = db.get(ChannelOutboxMessage, ids["outbox_id"])
    outbox.message_kind = tamper_kind
    outbox.payload_summary = tamper_payload
    db.commit()
    sender = FakeSender()
    _consumer, result = _consume(engine, ids, sender)
    assert result.outcome == "failed"
    assert result.error_code == "unsupported_message_format"
    assert sender.calls == []
    db.expire_all()
    assert db.get(ChannelOutboxMessage, ids["outbox_id"]).status == "failed"


def test_reset_or_disconnected_transport_does_not_claim(
    engine, db, user, project, remote_session
):
    for sender in (
        FakeSender(reset=True),
        FakeSender(connected=False),
    ):
        ids = _setup(db, user, project, remote_session)
        _consumer, result = _consume(engine, ids, sender)
        assert result.outcome == "transport_unavailable"
        assert sender.calls == []
        db.expire_all()
        outbox = db.get(ChannelOutboxMessage, ids["outbox_id"])
        assert outbox.status == "pending"
        assert outbox.attempt_count == 0


class _TrackedSessionContext:
    def __init__(self, session, owner):
        self._session = session
        self._owner = owner

    def __enter__(self):
        self._owner.events.append(("enter", threading.get_ident()))
        return self._session.__enter__()

    def __exit__(self, exc_type, exc, traceback):
        self._owner.events.append(("exit", threading.get_ident()))
        self._owner.closed += 1
        return self._session.__exit__(exc_type, exc, traceback)


class _TrackingSessionFactory:
    def __init__(self, factory):
        self._factory = factory
        self.events = []
        self.closed = 0

    def __call__(self):
        return _TrackedSessionContext(self._factory(), self)


def test_all_database_sessions_use_worker_threads_and_network_uses_event_loop(
    engine,
    db,
    user,
    project,
    remote_session,
):
    ids = _setup(db, user, project, remote_session)
    tracking = _TrackingSessionFactory(
        sessionmaker(bind=engine, expire_on_commit=False)
    )
    sender = FakeSender()
    consumer = ChannelOutboxConsumer(
        tracking,
        sender,
        connector_id=ids["connector_id"],
        claim_owner="thread-check",
        clock=lambda: NOW,
    )

    async def scenario():
        loop_thread = threading.get_ident()
        result = await asyncio.wait_for(consumer.run_once(), timeout=1.0)
        return result, loop_thread

    result, loop_thread = asyncio.run(scenario())
    assert result.outcome == "sent"
    assert tracking.closed == 3
    assert len(tracking.events) == 6
    assert all(
        event_kind in {"enter", "exit"}
        for event_kind, _thread_id in tracking.events
    )
    for index in range(0, len(tracking.events), 2):
        assert tracking.events[index][0] == "enter"
        assert tracking.events[index + 1][0] == "exit"
        assert tracking.events[index][1] == tracking.events[index + 1][1]
        assert tracking.events[index][1] != loop_thread
    assert sender.send_threads == [loop_thread]
    db.expire_all()
    assert db.get(ChannelOutboxMessage, ids["outbox_id"]).status == "sent"


def _sqlite_engine(path: Path, *, busy_timeout_ms: int):
    engine = create_engine(
        f"sqlite:///{path.as_posix()}",
        connect_args={"check_same_thread": False},
    )

    @event.listens_for(engine, "connect")
    def configure(connection, _record):
        cursor = connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.execute(f"PRAGMA busy_timeout={busy_timeout_ms}")
        cursor.close()

    return engine


def _setup_file_outbox(tmp_path):
    path = tmp_path / "consumer-busy.db"
    engine = _sqlite_engine(path, busy_timeout_ms=300)
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    with factory() as db:
        user = User(
            username=f"busy-user-{uuid4().hex[:8]}",
            display_name="Busy User",
            status="active",
        )
        connector = ChannelConnector(
            channel_type="wecom",
            enabled=True,
            bot_id=f"busy-bot-{uuid4()}",
            secret_target=f"RemoteAgent/Channels/WeCom/{uuid4()}",
        )
        db.add_all([user, connector])
        db.flush()
        identity = ChannelIdentity(
            connector_id=connector.id,
            platform_user_id=f"busy-platform-{uuid4().hex[:8]}",
            user_id=user.id,
        )
        db.add(identity)
        db.flush()
        inbound = ChannelInboundMessage(
            connector_id=connector.id,
            identity_id=identity.id,
            platform_message_id=f"busy-message-{uuid4()}",
            command_status="rejected",
            result_code="invalid_command",
        )
        db.add(inbound)
        db.flush()
        outbox = ChannelOutboxMessage(
            connector_id=connector.id,
            identity_id=identity.id,
            message_kind="inbound_command_rejected",
            dedupe_key=f"inbound-response:{inbound.id}",
            source_inbound_message_id=inbound.id,
            payload_summary="无法处理该命令。",
        )
        db.add(outbox)
        db.commit()
        ids = {
            "connector_id": connector.id,
            "outbox_id": outbox.id,
        }
    return path, engine, factory, ids


def test_sqlite_busy_waits_in_worker_without_blocking_event_loop(tmp_path):
    path, engine, factory, ids = _setup_file_outbox(tmp_path)
    blocker = _sqlite_engine(path, busy_timeout_ms=50)
    sender = FakeSender()
    consumer = ChannelOutboxConsumer(
        factory,
        sender,
        connector_id=ids["connector_id"],
        claim_owner="busy-consumer",
        clock=lambda: NOW,
    )
    try:
        with blocker.connect() as connection:
            connection.exec_driver_sql("BEGIN IMMEDIATE")
            try:
                async def scenario():
                    claim_task = asyncio.create_task(consumer.run_once())
                    await asyncio.sleep(0)
                    ticker = await asyncio.wait_for(
                        asyncio.sleep(0.05, result="event-loop-alive"),
                        timeout=0.1,
                    )
                    assert ticker == "event-loop-alive"
                    assert claim_task.done() is False
                    with pytest.raises(DomainError) as error:
                        await asyncio.wait_for(claim_task, timeout=1.0)
                    assert error.value.status_code == 409

                asyncio.run(scenario())
            finally:
                connection.rollback()
        with factory() as db:
            outbox = db.get(ChannelOutboxMessage, ids["outbox_id"])
            assert outbox.status == "pending"
            assert outbox.attempt_count == 0
            assert outbox.claim_owner is None
        assert sender.calls == []
    finally:
        blocker.dispose()
        engine.dispose()


def test_cancelled_claim_thread_is_not_auto_resent_after_lease_expiry(
    engine,
    db,
    user,
    project,
    remote_session,
    monkeypatch,
):
    ids = _setup(db, user, project, remote_session)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    first_sender = FakeSender()
    first = ChannelOutboxConsumer(
        factory,
        first_sender,
        connector_id=ids["connector_id"],
        claim_owner="cancelled-claim",
        clock=lambda: NOW,
    )
    entered = threading.Event()
    release = threading.Event()
    completed = threading.Event()
    original_claim = first._claim

    def blocked_claim():
        entered.set()
        try:
            assert release.wait(timeout=2.0)
            return original_claim()
        finally:
            completed.set()

    monkeypatch.setattr(first, "_claim", blocked_claim)

    async def scenario():
        task = asyncio.create_task(first.run_once())
        assert await asyncio.wait_for(
            asyncio.to_thread(entered.wait, 1.0),
            timeout=0.5,
        )
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=0.5)
        with pytest.raises(
            RuntimeError,
            match="database operation is still in progress",
        ):
            await first.run_once()
        release.set()
        assert await asyncio.wait_for(
            asyncio.to_thread(completed.wait, 1.0),
            timeout=1.0,
        )

    asyncio.run(scenario())


    db.expire_all()
    outbox = db.get(ChannelOutboxMessage, ids["outbox_id"])
    assert outbox.status == "sending"
    assert outbox.claim_owner == "cancelled-claim"
    assert outbox.claim_token is not None
    assert outbox.attempt_count == 1
    assert first_sender.calls == []

    assert asyncio.run(first.run_once()).outcome == "idle"
    assert first_sender.calls == []

    second_sender = FakeSender()
    second = ChannelOutboxConsumer(
        factory,
        second_sender,
        connector_id=ids["connector_id"],
        claim_owner="other-consumer",
        clock=lambda: NOW,
    )
    assert asyncio.run(second.run_once()).outcome == "idle"
    assert second_sender.calls == []

    later = NOW + timedelta(seconds=31)
    takeover_sender = FakeSender()
    takeover = ChannelOutboxConsumer(
        factory,
        takeover_sender,
        connector_id=ids["connector_id"],
        claim_owner="lease-takeover",
        clock=lambda: later,
    )
    takeover_result = asyncio.run(takeover.run_once())
    assert takeover_result.outcome == "idle"
    assert takeover_sender.calls == []
    db.expire_all()
    unknown = db.get(ChannelOutboxMessage, ids["outbox_id"])
    assert unknown.status == "failed"
    assert unknown.last_error_code == "delivery_unknown"
    assert unknown.claim_owner is None
    assert unknown.claim_token is None


def test_wait_for_database_idle_waits_for_cancelled_claim_thread(
    engine,
    db,
    user,
    project,
    remote_session,
    monkeypatch,
):
    ids = _setup(db, user, project, remote_session)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    consumer = ChannelOutboxConsumer(
        factory,
        FakeSender(),
        connector_id=ids["connector_id"],
        claim_owner="drain-normal",
        clock=lambda: NOW,
    )
    entered = threading.Event()
    release = threading.Event()
    original = consumer._claim

    def blocked_claim():
        entered.set()
        assert release.wait(timeout=2.0)
        return original()

    monkeypatch.setattr(consumer, "_claim", blocked_claim)

    async def scenario():
        run = asyncio.create_task(consumer.run_once())
        assert await asyncio.wait_for(
            asyncio.to_thread(entered.wait, 1.0),
            timeout=0.5,
        )
        run.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(run, timeout=0.5)

        wait_task = asyncio.create_task(consumer.wait_for_database_idle())
        await asyncio.sleep(0)
        assert wait_task.done() is False
        release.set()
        await asyncio.wait_for(wait_task, timeout=1.0)
        assert consumer._database_task is None

    asyncio.run(scenario())


def test_cancelled_drain_waiter_does_not_claim_thread_stopped(
    engine,
    db,
    user,
    project,
    remote_session,
    monkeypatch,
):
    ids = _setup(db, user, project, remote_session)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    consumer = ChannelOutboxConsumer(
        factory,
        FakeSender(),
        connector_id=ids["connector_id"],
        claim_owner="drain-cancel",
        clock=lambda: NOW,
    )
    entered = threading.Event()
    release = threading.Event()
    completed = threading.Event()
    original = consumer._claim

    def blocked_claim():
        entered.set()
        try:
            assert release.wait(timeout=2.0)
            return original()
        finally:
            completed.set()

    monkeypatch.setattr(consumer, "_claim", blocked_claim)

    async def scenario():
        run = asyncio.create_task(consumer.run_once())
        assert await asyncio.wait_for(
            asyncio.to_thread(entered.wait, 1.0),
            timeout=0.5,
        )
        run.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(run, timeout=0.5)

        waiter = asyncio.create_task(consumer.wait_for_database_idle())
        await asyncio.sleep(0)
        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(waiter, timeout=0.5)
        assert completed.is_set() is False
        assert consumer._database_task is not None
        assert consumer._database_task.done() is False

        release.set()
        assert await asyncio.wait_for(
            asyncio.to_thread(completed.wait, 1.0),
            timeout=1.0,
        )
        await asyncio.wait_for(
            consumer.wait_for_database_idle(),
            timeout=1.0,
        )
        assert consumer._database_task is None

    asyncio.run(scenario())


def test_wait_for_database_idle_propagates_database_task_exception(
    engine,
    db,
    user,
    project,
    remote_session,
    monkeypatch,
):
    ids = _setup(db, user, project, remote_session)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    consumer = ChannelOutboxConsumer(
        factory,
        FakeSender(),
        connector_id=ids["connector_id"],
        claim_owner="drain-error",
        clock=lambda: NOW,
    )
    entered = threading.Event()
    release = threading.Event()

    def failing_claim():
        entered.set()
        assert release.wait(timeout=2.0)
        raise DomainError(409, "database is busy")

    monkeypatch.setattr(consumer, "_claim", failing_claim)

    async def scenario():
        run = asyncio.create_task(consumer.run_once())
        assert await asyncio.wait_for(
            asyncio.to_thread(entered.wait, 1.0),
            timeout=0.5,
        )
        run.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(run, timeout=0.5)

        waiter = asyncio.create_task(consumer.wait_for_database_idle())
        await asyncio.sleep(0)
        release.set()
        with pytest.raises(DomainError) as error:
            await asyncio.wait_for(waiter, timeout=1.0)
        assert error.value.status_code == 409
        assert consumer._database_task is None

    asyncio.run(scenario())


def test_wait_for_database_idle_handles_completion_cancel_boundary(
    engine,
    db,
    user,
    project,
    remote_session,
    monkeypatch,
):
    ids = _setup(db, user, project, remote_session)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    consumer = ChannelOutboxConsumer(
        factory,
        FakeSender(),
        connector_id=ids["connector_id"],
        claim_owner="drain-race",
        clock=lambda: NOW,
    )
    entered = threading.Event()
    release = threading.Event()
    completed = threading.Event()
    original = consumer._claim

    def blocked_claim():
        entered.set()
        try:
            assert release.wait(timeout=2.0)
            return original()
        finally:
            completed.set()

    monkeypatch.setattr(consumer, "_claim", blocked_claim)

    async def scenario():
        run = asyncio.create_task(consumer.run_once())
        assert await asyncio.wait_for(
            asyncio.to_thread(entered.wait, 1.0),
            timeout=0.5,
        )
        run.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(run, timeout=0.5)
        release.set()
        assert await asyncio.wait_for(
            asyncio.to_thread(completed.wait, 1.0),
            timeout=1.0,
        )

        waiter = asyncio.create_task(consumer.wait_for_database_idle())
        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter
        await asyncio.wait_for(
            consumer.wait_for_database_idle(),
            timeout=1.0,
        )
        assert consumer._database_task is None

    asyncio.run(scenario())


def test_observed_database_exception_clears_task_and_allows_later_operation(
    engine,
    db,
    user,
    project,
    remote_session,
    monkeypatch,
):
    ids = _setup(db, user, project, remote_session)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    sender = FakeSender()
    consumer = ChannelOutboxConsumer(
        factory,
        sender,
        connector_id=ids["connector_id"],
        claim_owner="observed-error",
        clock=lambda: NOW,
    )
    original_claim = consumer._claim

    def failing_claim():
        raise DomainError(409, "database is busy")

    monkeypatch.setattr(consumer, "_claim", failing_claim)

    async def scenario():
        with pytest.raises(DomainError) as error:
            await consumer.run_once()
        assert error.value.status_code == 409
        assert consumer._database_task is None

        monkeypatch.setattr(consumer, "_claim", original_claim)
        result = await asyncio.wait_for(
            consumer.run_once(),
            timeout=1.0,
        )
        assert result.outcome == "sent"
        assert len(sender.calls) == 1
        assert consumer._database_task is None

    asyncio.run(scenario())


def _notification_task(*, project_id):
    task_id = uuid4()
    return SimpleNamespace(
        id=task_id,
        project_id=project_id,
        session_id=uuid4(),
        status="succeeded",
        created_at=NOW,
        updated_at=NOW,
        queued_at=NOW,
        started_at=NOW,
        finished_at=NOW,
        final_answer="answer",
        final_answer_truncated=False,
        result_summary=None,
    )


def _task_notification_claim(task_id):
    return OutboxClaim(
        outbox_id=uuid4(),
        connector_id=uuid4(),
        identity_id=uuid4(),
        message_kind="task_succeeded",
        message_type="markdown",
        dedupe_key=f"task-event:{uuid4()}",
        payload_summary=f"任务已成功完成。Task ID: {task_id}",
        task_id=task_id,
        claim_owner="notification-test",
        claim_token=uuid4(),
        attempt_count=1,
        lease_expires_at=NOW + timedelta(seconds=30),
    )


def test_project_task_notifications_keep_project_id_format():
    project_id = uuid4()
    task = _notification_task(project_id=project_id)

    status_text = _task_status_message(task)
    created_text = _render_natural_language_task_created(task)
    success_text = _render_task_success(task)

    assert f"Project ID: {project_id}" in status_text
    assert f"Project ID: {project_id}" in created_text
    assert "对话：" not in status_text
    assert "对话：" not in created_text
    assert "对话：" not in success_text


def test_change_summary_distinguishes_complete_incomplete_and_partial():
    complete = SimpleNamespace(
        metadata_json={
            "status": "complete",
            "added": ["a.txt"],
            "modified": ["b.txt"],
            "deleted": [],
        }
    )
    incomplete = SimpleNamespace(
        metadata_json={
            "status": "incomplete",
            "reason_code": "scan_time_limit",
            "added": [],
            "modified": [],
            "deleted": [],
        }
    )
    assert "新增 1，修改 1，删除 0" in _change_summary(complete)
    partial = _change_summary(incomplete)
    assert "核验不完整" in partial
    assert "部分文件变化" in partial


def test_projectless_task_notifications_use_conversation_title_not_none():
    task = _notification_task(project_id=None)
    title = "Architecture Review"

    status_text = _task_status_message(
        task,
        conversation_title=title,
    )
    created_text = _render_natural_language_task_created(
        task,
        conversation_title=title,
    )
    success_text = _render_safe_message(
        _task_notification_claim(task.id),
        task=task,
        conversation_title=title,
    )

    for text in (status_text, created_text, success_text):
        assert "对话：Architecture Review" in text
        assert "Project ID:" not in text
        assert "None" not in text
    assert "Task ID:" in status_text
    assert "Task ID:" in created_text
    assert "Task ID:" in success_text


def test_projectless_notification_title_falls_back_and_is_single_line():
    task = _notification_task(project_id=None)

    unnamed = _task_status_message(task, conversation_title=None)
    sanitized = _task_status_message(
        task,
        conversation_title="  Research\n**Review**\tGroup  ",
    )

    assert "对话：未命名对话" in unnamed
    assert "Project ID:" not in unnamed
    assert "对话：Research **Review** Group" in sanitized
    assert "对话：Research\n" not in sanitized


def test_conversation_management_response_renders_outbox_payload():
    claim = OutboxClaim(
        outbox_id=uuid4(),
        connector_id=uuid4(),
        identity_id=uuid4(),
        message_kind="inbound_conversation_management",
        message_type="markdown",
        dedupe_key=f"inbound-response:{uuid4()}",
        payload_summary="已新建并切换到聊天：文献检索",
        task_id=None,
        claim_owner="consumer",
        claim_token=uuid4(),
        attempt_count=1,
        lease_expires_at=datetime.now(UTC) + timedelta(minutes=1),
    )
    assert (
        _render_safe_message(claim)
        == "已新建并切换到聊天：文献检索"
    )


def test_task_command_response_renders_only_owner_scoped_outbox_text():
    claim = OutboxClaim(
        outbox_id=uuid4(),
        connector_id=uuid4(),
        identity_id=uuid4(),
        message_kind="inbound_task_command_response",
        message_type="markdown",
        dedupe_key=f"inbound-response:{uuid4()}",
        payload_summary="**待审批任务**\nApproval ID：example",
        task_id=None,
        claim_owner="consumer",
        claim_token=uuid4(),
        attempt_count=1,
        lease_expires_at=datetime.now(UTC) + timedelta(minutes=1),
    )
    assert _render_safe_message(claim) == claim.payload_summary

    tampered = OutboxClaim(
        outbox_id=claim.outbox_id,
        connector_id=claim.connector_id,
        identity_id=claim.identity_id,
        message_kind=claim.message_kind,
        message_type=claim.message_type,
        dedupe_key=claim.dedupe_key,
        payload_summary=claim.payload_summary,
        task_id=uuid4(),
        claim_owner=claim.claim_owner,
        claim_token=claim.claim_token,
        attempt_count=claim.attempt_count,
        lease_expires_at=claim.lease_expires_at,
    )
    with pytest.raises(_InvalidMessage, match="unsupported_message_format"):
        _render_safe_message(tampered)


def test_chat_response_renders_bounded_outbox_text():
    claim = OutboxClaim(
        outbox_id=uuid4(),
        connector_id=uuid4(),
        identity_id=uuid4(),
        message_kind="inbound_chat_response",
        message_type="markdown",
        dedupe_key=f"inbound-response:{uuid4()}",
        payload_summary="普通聊天回答。",
        task_id=None,
        claim_owner="consumer",
        claim_token=uuid4(),
        attempt_count=1,
        lease_expires_at=datetime.now(UTC) + timedelta(minutes=1),
    )
    assert _render_safe_message(claim) == "普通聊天回答。"

    invalid = OutboxClaim(
        outbox_id=claim.outbox_id,
        connector_id=claim.connector_id,
        identity_id=claim.identity_id,
        message_kind=claim.message_kind,
        message_type=claim.message_type,
        dedupe_key=claim.dedupe_key,
        payload_summary=claim.payload_summary,
        task_id=uuid4(),
        claim_owner=claim.claim_owner,
        claim_token=claim.claim_token,
        attempt_count=claim.attempt_count,
        lease_expires_at=claim.lease_expires_at,
    )
    with pytest.raises(_InvalidMessage, match="unsupported_message_format"):
        _render_safe_message(invalid)


def test_chat_response_is_delivered_through_existing_consumer(
    engine,
    db,
    user,
    project,
    remote_session,
):
    ids = _setup(db, user, project, remote_session)
    _mark_initial_response_sent(db, ids)
    service = ChannelInboxService(
        db,
        task_service=TaskService(db, SETTINGS),
        templates=TEMPLATES,
    )
    recorded = service.record_inbound(
        ids["connector_id"],
        ids["platform_user_id"],
        f"chat-consumer-{uuid4()}",
        {
            "name": "natural_language_task",
            "version": 1,
            "text": "普通聊天问题",
        },
    )
    inbound = db.get(ChannelInboundMessage, recorded.inbound_id)
    inbound.command_status = "completed"
    inbound.result_code = "chat_responded"
    db.commit()
    with db.begin_nested():
        enqueued = service.outbox_service.enqueue_chat_response(
            inbound.id,
            "**普通聊天回答**",
        )
    db.commit()
    sender = FakeSender()

    _consumer, result = _consume(
        engine,
        {**ids, "outbox_id": enqueued.outbox_id},
        sender,
    )

    assert result.outcome == "sent"
    assert sender.calls == [
        (ids["platform_user_id"], "**普通聊天回答**")
    ]
