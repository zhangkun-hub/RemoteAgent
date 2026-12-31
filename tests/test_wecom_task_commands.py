from __future__ import annotations

import asyncio
from uuid import uuid4

from sqlalchemy import func, select
from sqlalchemy.orm import sessionmaker

from backend.channels.inbox_runner import InboxRunner
from backend.services.channel_inbox_service import ChannelInboxService
from backend.services.task_service import TaskService
from backend.settings import Settings
from backend.storage.models import (
    Approval,
    ChannelConnector,
    ChannelIdentity,
    ChannelOutboxMessage,
    Task,
    TaskEvent,
)


SETTINGS = Settings(
    app_env="development",
    worker_adapter="codex",
    codex_sandbox="read-only",
)


class _FakeClient:
    def __init__(self):
        self.is_connected = True


class _FakeHandle:
    def __init__(self):
        self.client = _FakeClient()
        self.closed = False


class _ForbiddenInterpreter:
    def __init__(self):
        self.calls = []

    def interpret(self, text):
        self.calls.append(text)
        raise AssertionError("Fixed commands must not reach the interpreter")


def _frame(connector, platform_user_id, message_id, content):
    return {
        "cmd": "aibot_msg_callback",
        "headers": {"req_id": f"req-{message_id}"},
        "body": {
            "msgid": message_id,
            "aibotid": connector.bot_id,
            "chattype": "single",
            "from": {"userid": platform_user_id},
            "msgtype": "text",
            "text": {"content": content},
            "response_url": "https://example.invalid/not-used",
        },
    }


def _setup_pending_tasks(
    db,
    user,
    project,
    remote_session,
    *,
    count,
):
    connector = ChannelConnector(
        channel_type="wecom",
        enabled=True,
        bot_id=f"wecom-task-command-bot-{uuid4().hex[:8]}",
        secret_target=f"RemoteAgent/Channels/WeCom/{uuid4()}",
    )
    db.add(connector)
    db.flush()
    identity = ChannelIdentity(
        connector_id=connector.id,
        platform_user_id=f"wecom-task-user-{uuid4().hex[:8]}",
        user_id=user.id,
    )
    db.add(identity)
    db.commit()
    service = ChannelInboxService(
        db,
        task_service=TaskService(db, SETTINGS),
        settings=SETTINGS,
    )
    pending = []
    for index in range(count):
        inbound = service.record_inbound(
            connector.id,
            identity.platform_user_id,
            f"pending-task-{index}-{uuid4().hex[:8]}",
            {
                "name": "run",
                "version": 1,
                "project_id": str(project.id),
                "session_id": str(remote_session.id),
                "template_id": "inspect_project",
            },
        )
        processed = service.process_task_creation(
            connector.id,
            inbound.inbound_id,
        )
        assert processed.outcome == "completed"
        assert processed.task_id is not None
        task = db.get(Task, processed.task_id)
        approval = db.scalar(
            select(Approval).where(Approval.task_id == task.id)
        )
        assert approval is not None
        pending.append((task, approval))
    return connector, identity, pending


def _runner(
    engine,
    connector,
    *,
    interpreter=None,
):
    return InboxRunner(
        sessionmaker(bind=engine, expire_on_commit=False),
        connector.id,
        connector.bot_id,
        settings=SETTINGS,
        task_intent_interpreter=interpreter,
    )


def test_fixed_task_management_commands_bypass_interpreter(
    engine,
    db,
    user,
    project,
    remote_session,
):
    connector, identity, pending = _setup_pending_tasks(
        db,
        user,
        project,
        remote_session,
        count=2,
    )
    first_task, first_approval = pending[0]
    second_task, second_approval = pending[1]
    interpreter = _ForbiddenInterpreter()

    async def scenario():
        runner = _runner(
            engine,
            connector,
            interpreter=interpreter,
        )
        token = runner.activate_connection(_FakeHandle())
        commands = [
            "/approvals",
            "/tasks",
            "/help",
            f"/status {first_task.id}",
            f"/approve {first_approval.id}",
            f"/reject {second_approval.id}",
        ]
        results = []
        for index, content in enumerate(commands):
            submitted = runner.submit_frame(
                token,
                _frame(
                    connector,
                    identity.platform_user_id,
                    f"fixed-task-command-{index}",
                    content,
                ),
            )
            assert submitted.accepted is True
            results.append(
                await asyncio.wait_for(
                    runner.run_once(),
                    timeout=5.0,
                )
            )
        return results

    results = asyncio.run(scenario())
    assert interpreter.calls == []
    assert [item.outcome for item in results] == ["completed"] * 6
    assert [item.result_code for item in results] == [
        "approvals_listed",
        "tasks_listed",
        "conversation_help",
        "status_returned",
        "approval_approved",
        "approval_rejected",
    ]
    db.expire_all()
    assert db.get(Approval, first_approval.id).status == "approved"
    assert db.get(Task, first_task.id).status == "queued"
    assert db.get(Approval, second_approval.id).status == "rejected"
    assert db.get(Task, second_task.id).status == "cancelled"
    assert (
        db.scalar(
            select(func.count())
            .select_from(ChannelOutboxMessage)
            .where(
                ChannelOutboxMessage.message_kind
                == "inbound_task_command_response"
            )
        )
        == 4
    )
    help_outbox = db.scalar(
        select(ChannelOutboxMessage).where(
            ChannelOutboxMessage.message_kind
            == "inbound_conversation_management"
        )
    )
    assert help_outbox is not None
    assert "/approvals" in help_outbox.payload_summary
    assert "/approve [approval_id]" in help_outbox.payload_summary
    assert "/tasks" in help_outbox.payload_summary


def test_natural_language_approval_phrase_does_not_change_pending_approval(
    engine,
    db,
    user,
    project,
    remote_session,
):
    connector, identity, pending = _setup_pending_tasks(
        db,
        user,
        project,
        remote_session,
        count=1,
    )
    task, approval = pending[0]

    async def scenario():
        runner = _runner(engine, connector)
        token = runner.activate_connection(_FakeHandle())
        submitted = runner.submit_frame(
            token,
            _frame(
                connector,
                identity.platform_user_id,
                "natural-language-approval",
                f"好的，可以，执行吧。批准 {approval.id}",
            ),
        )
        assert submitted.accepted is True
        return await asyncio.wait_for(
            runner.run_once(),
            timeout=5.0,
        )

    result = asyncio.run(scenario())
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
