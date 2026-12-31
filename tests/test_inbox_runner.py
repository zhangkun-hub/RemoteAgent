from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
import sqlite3
import threading
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, event, func, select
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import sessionmaker

from backend.channels.connector import ConnectorRuntime, ConnectorState
from backend.channels.inbox_runner import InboxRunner
from backend.channels.task_intent import (
    FakeTaskIntentInterpreter,
    TaskIntent,
    TaskIntentErrorCode,
)
from backend.channels.wecom_client import WeComClientHandle
from backend.security.policy_engine import ApprovalScope, RiskLevel
from backend.security.policy_runtime import parse_policy_decision
from backend.services.channel_inbox_service import ChannelInboxService
from backend.services.conversation_channel_binding_service import (
    ConversationChannelBindingService,
)
from backend.services.conversation_management_service import (
    ConversationManagementIntent,
    ConversationManagementService,
    NO_ACTIVE_CONVERSATION_MESSAGE,
)
from backend.services.conversation_service import ConversationService
from backend.services.conversation_workspace_service import (
    ConversationWorkspaceService,
)
from backend.services.channel_outbox_service import (
    INBOUND_FAILURE_MESSAGES,
    ChannelOutboxService,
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
    Conversation,
    ConversationChannelBinding,
    ConversationMessage,
    Project,
    SessionRecord,
    Task,
    TaskEvent,
    User,
)


SETTINGS = Settings(
    app_env="development",
    worker_adapter="codex",
    codex_sandbox="read-only",
)
BOT_ID = "runner-bot-123"
MARKER = "SECRET_RAW_CHAT_TEXT_AND_PLATFORM_USER"


def _sqlite_engine(path: Path):
    engine = create_engine(
        f"sqlite:///{path.as_posix()}",
        connect_args={"check_same_thread": False},
    )

    @event.listens_for(engine, "connect")
    def configure(connection, _record):
        cursor = connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.execute("PRAGMA busy_timeout=5000")
        cursor.close()

    return engine


@pytest.fixture
def inbox_env(tmp_path):
    engine = _sqlite_engine(tmp_path / "inbox-runner.db")
    Base.metadata.create_all(engine)
    session_factory = sessionmaker(bind=engine, expire_on_commit=False)
    with session_factory() as db:
        user = User(
            username=f"runner-user-{uuid4().hex[:8]}",
            display_name="Runner User",
            status="active",
        )
        project = Project(
            owner=user,
            name=f"runner-project-{uuid4().hex[:8]}",
            root_path=str(tmp_path / f"project-{uuid4().hex}"),
            project_type="managed",
            status="active",
        )
        remote_session = SessionRecord(
            user=user,
            project=project,
            title="runner-session",
            status="active",
        )
        connector = ChannelConnector(
            channel_type="wecom",
            enabled=True,
            bot_id=BOT_ID,
            secret_target=f"RemoteAgent/Channels/WeCom/{uuid4()}",
        )
        db.add_all([user, project, remote_session, connector])
        db.flush()
        identity = ChannelIdentity(
            connector_id=connector.id,
            platform_user_id="platform-user_1",
            user_id=user.id,
        )
        db.add(identity)
        db.commit()
        values = {
            "user_id": user.id,
            "project_id": project.id,
            "session_id": remote_session.id,
            "connector_id": connector.id,
            "identity_id": identity.id,
            "platform_user_id": identity.platform_user_id,
            "settings": Settings(
                app_env="development",
                worker_adapter="codex",
                codex_sandbox="read-only",
                conversation_workspace_root=str(
                    tmp_path / "conversation-workspaces"
                ),
            ),
        }
    try:
        yield SimpleNamespace(
            path=tmp_path / "inbox-runner.db",
            engine=engine,
            session_factory=session_factory,
            **values,
        )
    finally:
        engine.dispose()


class FakeClient:
    def __init__(self):
        self.is_connected = True


class FakeHandle:
    def __init__(self, *, connected: bool = True, closed: bool = False):
        self.client = FakeClient()
        self.client.is_connected = connected
        self.closed = closed


def _command(env, template_id="inspect_project"):
    return (
        f"/run {env.project_id} {env.session_id} {template_id}"
    )


def _normalized_command(env, template_id="inspect_project"):
    return {
        "name": "run",
        "version": 1,
        "project_id": str(env.project_id),
        "session_id": str(env.session_id),
        "template_id": template_id,
    }


def _frame(
    env,
    *,
    msgid="platform-message-1",
    userid=None,
    content=None,
):
    return {
        "cmd": "aibot_msg_callback",
        "headers": {"req_id": f"req-{msgid}"},
        "body": {
            "msgid": msgid,
            "aibotid": BOT_ID,
            "chattype": "single",
            "from": {
                "userid": (
                    env.platform_user_id if userid is None else userid
                )
            },
            "msgtype": "text",
            "text": {
                "content": _command(env) if content is None else content
            },
            "response_url": "https://example.invalid/must-not-be-used",
        },
    }


def _bind_conversation(env, *, title="WeCom conversation"):
    with env.session_factory() as db:
        user = db.get(User, env.user_id)
        conversation = ConversationService(db).create(
            user,
            title=title,
        )
        binding = ConversationChannelBindingService(db).create(
            user,
            conversation.id,
            connector_id=env.connector_id,
            identity_id=env.identity_id,
        )
        return conversation.id, binding.id


class _CountingInterpreter:
    def __init__(self):
        self.calls = []

    def interpret(self, text):
        self.calls.append(text)
        raise AssertionError("TaskIntent interpreter must not be called")


def _runner(
    env,
    *,
    session_factory=None,
    queue_capacity=100,
    event_sink=None,
    recovery_clock=None,
    task_intent_interpreter=None,
):
    return InboxRunner(
        session_factory or env.session_factory,
        env.connector_id,
        BOT_ID,
        settings=env.settings,
        queue_capacity=queue_capacity,
        event_sink=event_sink,
        recovery_clock=recovery_clock,
        task_intent_interpreter=task_intent_interpreter,
    )


def _count(session_factory, model):
    with session_factory() as db:
        return db.scalar(select(func.count()).select_from(model))


def test_valid_frame_creates_inbox_task_approval_link_and_outbox(inbox_env):
    events = []

    async def scenario():
        runner = _runner(inbox_env, event_sink=events.append)
        token = runner.activate_connection(FakeHandle())
        submitted = runner.submit_frame(token, _frame(inbox_env))
        assert submitted.accepted is True
        assert submitted.code == "accepted"
        assert _count(inbox_env.session_factory, ChannelInboundMessage) == 0
        assert _count(inbox_env.session_factory, Task) == 0

        result = await asyncio.wait_for(runner.run_once(), timeout=1.0)
        assert result.outcome == "completed"
        assert result.result_code == "task_created"
        assert result.inbound_id is not None
        assert result.retryable is False

    asyncio.run(scenario())
    assert "accepted" in events
    assert MARKER not in "".join(events)
    with inbox_env.session_factory() as db:
        inbound = db.scalar(select(ChannelInboundMessage))
        task = db.scalar(select(Task))
        link = db.scalar(select(ChannelTaskLink))
        approval = db.scalar(select(Approval))
        outbox = db.scalar(select(ChannelOutboxMessage))
        assert inbound.command_status == "completed"
        assert inbound.normalized_command["template_id"] == "inspect_project"
        assert task.user_id == inbox_env.user_id
        assert task.status == "pending_approval"
        assert task.timeout_seconds == 60
        assert approval is not None
        assert link is not None and link.task_id == task.id
        assert outbox is not None
        assert outbox.source_inbound_message_id == inbound.id


def test_invalid_command_is_rejected_before_queue_and_database(inbox_env):
    events = []

    async def scenario():
        runner = _runner(inbox_env, event_sink=events.append)
        token = runner.activate_connection(FakeHandle())
        submitted = runner.submit_frame(
            token,
            _frame(inbox_env, content=f"/unknown {MARKER}"),
        )
        assert submitted.accepted is False
        assert submitted.code == "invalid_command"
        result = await runner.run_once()
        assert result.outcome == "empty"

    asyncio.run(scenario())
    assert _count(inbox_env.session_factory, ChannelInboundMessage) == 0
    assert _count(inbox_env.session_factory, Task) == 0
    assert MARKER not in "".join(events)


def test_unbound_platform_user_is_rejected_without_database_rows(inbox_env):
    async def scenario():
        runner = _runner(inbox_env)
        token = runner.activate_connection(FakeHandle())
        assert runner.submit_frame(
            token,
            _frame(inbox_env, userid="unregistered-user"),
        ).accepted is True
        result = await runner.run_once()
        assert result.outcome == "rejected"
        assert result.result_code == "inbound_unauthorized"
        assert result.inbound_id is None

    asyncio.run(scenario())
    assert _count(inbox_env.session_factory, ChannelInboundMessage) == 0
    assert _count(inbox_env.session_factory, Task) == 0
    assert _count(inbox_env.session_factory, ChannelOutboxMessage) == 0


def test_duplicate_terminal_delivery_does_not_create_second_task(inbox_env):
    async def scenario():
        runner = _runner(inbox_env)
        token = runner.activate_connection(FakeHandle())
        frame = _frame(inbox_env, msgid="duplicate-message")
        assert runner.submit_frame(token, frame).accepted
        assert runner.submit_frame(token, frame).accepted
        first = await asyncio.wait_for(runner.run_once(), timeout=1.0)
        second = await asyncio.wait_for(runner.run_once(), timeout=1.0)
        assert first.outcome == "completed"
        assert second.outcome == "duplicate_terminal"
        assert second.result_code == "already_completed"
        assert second.retryable is False

    asyncio.run(scenario())
    assert _count(inbox_env.session_factory, ChannelInboundMessage) == 1
    assert _count(inbox_env.session_factory, Task) == 1
    assert _count(inbox_env.session_factory, ChannelOutboxMessage) == 1


def test_duplicate_received_is_recovered_using_independent_process_session(
    inbox_env,
):
    frame = _frame(inbox_env, msgid="recover-received")
    command = {
        "name": "run",
        "version": 1,
        "project_id": str(inbox_env.project_id),
        "session_id": str(inbox_env.session_id),
        "template_id": "inspect_project",
    }
    with inbox_env.session_factory() as db:
        recorded = ChannelInboxService(
            db,
            task_service=TaskService(db, SETTINGS),
        ).record_inbound(
            inbox_env.connector_id,
            inbox_env.platform_user_id,
            "recover-received",
            command,
        )
        assert recorded.command_status == "received"

    tracking = _TrackingSessionFactory(inbox_env.session_factory)

    async def scenario():
        runner = _runner(inbox_env, session_factory=tracking)
        token = runner.activate_connection(FakeHandle())
        assert runner.submit_frame(token, frame).accepted
        result = await asyncio.wait_for(runner.run_once(), timeout=1.0)
        assert result.outcome == "completed"

    asyncio.run(scenario())
    assert len(tracking.sessions) == 2
    assert tracking.sessions[0] is not tracking.sessions[1]
    assert tracking.closed_sessions == 2
    with inbox_env.session_factory() as db:
        inbound = db.scalar(
            select(ChannelInboundMessage).where(
                ChannelInboundMessage.platform_message_id == "recover-received"
            )
        )
        assert inbound.command_status == "completed"
        assert db.scalar(select(func.count()).select_from(Task)) == 1


def test_runner_recovers_persisted_received_without_a_platform_frame(
    inbox_env,
):
    with inbox_env.session_factory() as db:
        recorded = ChannelInboxService(
            db,
            task_service=TaskService(db, SETTINGS),
        ).record_inbound(
            inbox_env.connector_id,
            inbox_env.platform_user_id,
            "restart-recovery",
            _normalized_command(inbox_env),
        )
        assert recorded.command_status == "received"

    async def scenario():
        runner = _runner(inbox_env)
        first = await asyncio.wait_for(runner.run_once(), timeout=1.0)
        second = await asyncio.wait_for(runner.run_once(), timeout=1.0)
        return first, second

    first, second = asyncio.run(scenario())
    assert first.outcome == "completed"
    assert first.result_code == "task_created"
    assert first.inbound_id == recorded.inbound_id
    assert first.retryable is False
    assert second.outcome == "empty"
    assert _count(inbox_env.session_factory, ChannelInboundMessage) == 1
    assert _count(inbox_env.session_factory, Task) == 1
    assert _count(inbox_env.session_factory, ChannelTaskLink) == 1
    assert _count(inbox_env.session_factory, ChannelOutboxMessage) == 1


def test_runner_recovers_persisted_status_command_without_creating_task(
    inbox_env,
):
    with inbox_env.session_factory() as db:
        recorded = ChannelInboxService(
            db,
            task_service=TaskService(db, SETTINGS),
        ).record_inbound(
            inbox_env.connector_id,
            inbox_env.platform_user_id,
            "restart-status-recovery",
            {
                "name": "status",
                "version": 1,
                "task_id": str(uuid4()),
            },
        )
        assert recorded.command_status == "received"

    result = asyncio.run(
        asyncio.wait_for(_runner(inbox_env).run_once(), timeout=1.0)
    )
    assert result.outcome == "completed"
    assert result.result_code == "task_unavailable"
    assert result.inbound_id == recorded.inbound_id
    assert _count(inbox_env.session_factory, Task) == 0
    with inbox_env.session_factory() as db:
        outbox = db.scalar(select(ChannelOutboxMessage))
        assert outbox is not None
        assert outbox.message_kind == "inbound_task_unavailable"
        assert outbox.payload_summary is None


def test_recovery_transaction_failure_rolls_back_and_retries(
    inbox_env,
    monkeypatch,
):
    events = []
    clock = [100.0]
    with inbox_env.session_factory() as db:
        recorded = ChannelInboxService(
            db,
            task_service=TaskService(db, SETTINGS),
        ).record_inbound(
            inbox_env.connector_id,
            inbox_env.platform_user_id,
            "failed-recovery",
            _normalized_command(inbox_env),
        )

    original = ChannelOutboxService.enqueue_inbound_response
    calls = 0

    def fail_once(self, *args, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 1:
            busy = sqlite3.OperationalError("database is locked")
            busy.sqlite_errorcode = sqlite3.SQLITE_BUSY
            raise OperationalError("INSERT outbox", {}, busy)
        return original(self, *args, **kwargs)

    monkeypatch.setattr(
        ChannelOutboxService,
        "enqueue_inbound_response",
        fail_once,
    )

    async def scenario():
        runner = _runner(
            inbox_env,
            event_sink=events.append,
            recovery_clock=lambda: clock[0],
        )
        first = await asyncio.wait_for(runner.run_once(), timeout=1.0)
        with inbox_env.session_factory() as db:
            inbound = db.get(ChannelInboundMessage, recorded.inbound_id)
            assert inbound.command_status == "received"
            assert _count(inbox_env.session_factory, Task) == 0
            assert _count(inbox_env.session_factory, ChannelTaskLink) == 0
            assert _count(inbox_env.session_factory, ChannelOutboxMessage) == 0
        second = await asyncio.wait_for(runner.run_once(), timeout=1.0)
        clock[0] += 1.01
        third = await asyncio.wait_for(runner.run_once(), timeout=1.0)
        return first, second, third

    first, second, third = asyncio.run(scenario())
    assert first.outcome == "deferred"
    assert first.result_code == "database_busy"
    assert first.retryable is True
    assert second.outcome == "empty"
    assert third.outcome == "completed"
    assert third.result_code == "task_created"
    assert calls == 2
    assert _count(inbox_env.session_factory, Task) == 1
    assert _count(inbox_env.session_factory, ChannelTaskLink) == 1
    assert _count(inbox_env.session_factory, ChannelOutboxMessage) == 1
    assert "database_busy" in events


def test_new_runner_does_not_recreate_task_and_duplicate_msgid_is_terminal(
    inbox_env,
):
    frame = _frame(inbox_env, msgid="recover-completed-once")

    async def first_process():
        runner = _runner(inbox_env)
        token = runner.activate_connection(FakeHandle())
        assert runner.submit_frame(token, frame).accepted
        return await asyncio.wait_for(runner.run_once(), timeout=1.0)

    first = asyncio.run(first_process())
    assert first.outcome == "completed"
    assert _count(inbox_env.session_factory, Task) == 1

    async def restart_and_redeliver():
        restarted = _runner(inbox_env)
        recovered = await asyncio.wait_for(restarted.run_once(), timeout=1.0)
        token = restarted.activate_connection(FakeHandle())
        assert restarted.submit_frame(token, frame).accepted
        duplicate = await asyncio.wait_for(
            restarted.run_once(),
            timeout=1.0,
        )
        return recovered, duplicate

    recovered, duplicate = asyncio.run(restart_and_redeliver())
    assert recovered.outcome == "empty"
    assert duplicate.outcome == "duplicate_terminal"
    assert duplicate.result_code == "already_completed"
    assert _count(inbox_env.session_factory, ChannelInboundMessage) == 1
    assert _count(inbox_env.session_factory, Task) == 1
    assert _count(inbox_env.session_factory, ChannelTaskLink) == 1
    assert _count(inbox_env.session_factory, ChannelOutboxMessage) == 1


def test_recovery_handles_historical_and_new_messages_without_duplicates(
    inbox_env,
):
    with inbox_env.session_factory() as db:
        service = ChannelInboxService(
            db,
            task_service=TaskService(db, SETTINGS),
        )
        older = service.record_inbound(
            inbox_env.connector_id,
            inbox_env.platform_user_id,
            "historical-older",
            _normalized_command(inbox_env),
        )
        newer = service.record_inbound(
            inbox_env.connector_id,
            inbox_env.platform_user_id,
            "historical-newer",
            _normalized_command(inbox_env),
        )

    async def scenario():
        runner = _runner(inbox_env)
        token = runner.activate_connection(FakeHandle())
        assert runner.submit_frame(
            token,
            _frame(inbox_env, msgid="live-new-message"),
        ).accepted
        outcomes = []
        for _ in range(4):
            outcomes.append(
                await asyncio.wait_for(runner.run_once(), timeout=1.0)
            )
        return outcomes

    outcomes = asyncio.run(scenario())
    assert [item.result_code for item in outcomes] == [
        "task_created",
        "task_created",
        "task_created",
        None,
    ]
    assert outcomes[1].inbound_id == older.inbound_id
    assert outcomes[2].inbound_id == newer.inbound_id
    assert outcomes[3].outcome == "empty"
    assert _count(inbox_env.session_factory, Task) == 3
    assert _count(inbox_env.session_factory, ChannelInboundMessage) == 3


def test_persisted_recovery_is_not_starved_by_continuous_live_messages(
    inbox_env,
):
    with inbox_env.session_factory() as db:
        historical = ChannelInboxService(
            db,
            task_service=TaskService(db, SETTINGS),
        ).record_inbound(
            inbox_env.connector_id,
            inbox_env.platform_user_id,
            "historical-under-load",
            _normalized_command(inbox_env),
        )

    async def scenario():
        runner = _runner(inbox_env)
        token = runner.activate_connection(FakeHandle())
        for index in range(6):
            assert runner.submit_frame(
                token,
                _frame(inbox_env, msgid=f"continuous-live-{index}"),
            ).accepted
        return [
            await asyncio.wait_for(runner.run_once(), timeout=1.0)
            for _ in range(7)
        ]

    outcomes = asyncio.run(scenario())
    assert outcomes[4].inbound_id == historical.inbound_id
    assert outcomes[4].outcome == "completed"
    assert all(item.outcome == "completed" for item in outcomes)
    assert _count(inbox_env.session_factory, Task) == 7
    assert _count(inbox_env.session_factory, ChannelInboundMessage) == 7


def test_failed_oldest_recovery_record_does_not_block_later_history(
    inbox_env,
    monkeypatch,
):
    with inbox_env.session_factory() as db:
        service = ChannelInboxService(
            db,
            task_service=TaskService(db, SETTINGS),
        )
        failed = service.record_inbound(
            inbox_env.connector_id,
            inbox_env.platform_user_id,
            "deterministic-failure",
            _normalized_command(inbox_env),
        )
        later = service.record_inbound(
            inbox_env.connector_id,
            inbox_env.platform_user_id,
            "later-success",
            _normalized_command(inbox_env),
        )

    original = ChannelInboxService.process_task_creation
    calls = []

    def fail_selected(self, connector_id, inbound_id):
        calls.append(inbound_id)
        if inbound_id == failed.inbound_id:
            raise DomainError(409, "permanent command invariant")
        return original(self, connector_id, inbound_id)

    monkeypatch.setattr(
        ChannelInboxService,
        "process_task_creation",
        fail_selected,
    )

    async def scenario():
        runner = _runner(inbox_env, recovery_clock=lambda: 100.0)
        first = await asyncio.wait_for(runner.run_once(), timeout=1.0)
        second = await asyncio.wait_for(runner.run_once(), timeout=1.0)
        third = await asyncio.wait_for(runner.run_once(), timeout=1.0)
        return first, second, third

    first, second, third = asyncio.run(scenario())
    assert first.outcome == "deferred"
    assert first.result_code == "recovery_deferred"
    assert second.outcome == "completed"
    assert second.inbound_id == later.inbound_id
    assert third.outcome == "empty"
    assert calls == [failed.inbound_id, later.inbound_id]
    with inbox_env.session_factory() as db:
        assert db.get(ChannelInboundMessage, failed.inbound_id).command_status == "received"
        assert db.get(ChannelInboundMessage, later.inbound_id).command_status == "completed"
    assert _count(inbox_env.session_factory, Task) == 1


def test_unknown_recovery_exception_requires_review_without_hot_retry(
    inbox_env,
    monkeypatch,
):
    clock = [100.0]
    with inbox_env.session_factory() as db:
        recorded = ChannelInboxService(
            db,
            task_service=TaskService(db, SETTINGS),
        ).record_inbound(
            inbox_env.connector_id,
            inbox_env.platform_user_id,
            "unknown-recovery-error",
            _normalized_command(inbox_env),
        )

    calls = 0

    def fail_unknown(self, *_args, **_kwargs):
        nonlocal calls
        calls += 1
        raise RuntimeError("opaque processing failure")

    monkeypatch.setattr(
        ChannelInboxService,
        "process_task_creation",
        fail_unknown,
    )

    async def scenario():
        runner = _runner(
            inbox_env,
            recovery_clock=lambda: clock[0],
        )
        first = await asyncio.wait_for(runner.run_once(), timeout=1.0)
        clock[0] += 86_400
        second = await asyncio.wait_for(runner.run_once(), timeout=1.0)
        return first, second

    first, second = asyncio.run(scenario())
    assert first.outcome == "deferred"
    assert first.result_code == "recovery_requires_review"
    assert first.retryable is False
    assert second.outcome == "empty"
    assert calls == 1
    with inbox_env.session_factory() as db:
        inbound = db.get(ChannelInboundMessage, recorded.inbound_id)
        assert inbound.command_status == "received"


@pytest.mark.asyncio
async def test_connector_recovers_before_ws_auth_then_handles_live_message(
    inbox_env,
):
    with inbox_env.session_factory() as db:
        historical = ChannelInboxService(
            db,
            task_service=TaskService(db, SETTINGS),
        ).record_inbound(
            inbox_env.connector_id,
            inbox_env.platform_user_id,
            "pre-auth-history",
            _normalized_command(inbox_env),
        )

    class CallbackClient:
        def __init__(self):
            self.is_connected = True
            self.handlers = {}

        def on(self, event_name, callback):
            self.handlers.setdefault(event_name, []).append(callback)

        def emit(self, event_name, *args):
            for callback in self.handlers.get(event_name, []):
                callback(*args)

    class BlockingFactory:
        def __init__(self):
            self.callbacks = None
            self.entered = asyncio.Event()
            self.release = asyncio.Event()
            self.handle = None

        async def create(self, connector_id):
            self.entered.set()
            await self.release.wait()
            client = CallbackClient()
            self.callbacks.configure_client(client)
            client.emit(
                "message.text",
                _frame(inbox_env, msgid="post-auth-live"),
            )
            self.handle = WeComClientHandle(
                connector_id=connector_id,
                client=client,
            )
            return self.handle

        async def close(self, handle):
            handle.closed = True
            handle.client.is_connected = False

    class IdleOutboxRunner:
        def __init__(self):
            self.stopped = asyncio.Event()

        async def run_forever(self):
            await self.stopped.wait()

        def request_stop(self):
            self.stopped.set()

        async def shutdown(self):
            return None

    factory = BlockingFactory()

    def factory_builder(callbacks):
        factory.callbacks = callbacks
        return factory

    runner = _runner(
        inbox_env,
        session_factory=inbox_env.session_factory,
    )
    runtime = ConnectorRuntime(
        inbox_env.connector_id,
        factory_builder=factory_builder,
        outbox_runner_builder=lambda *_args: IdleOutboxRunner(),
        inbox_runner=runner,
        inbox_idle_interval=0.01,
    )

    async def wait_for_tasks(expected):
        for _ in range(100):
            count = await asyncio.to_thread(
                _count,
                inbox_env.session_factory,
                Task,
            )
            if count == expected:
                return
            await asyncio.sleep(0.01)
        raise AssertionError(f"expected {expected} tasks, got {count}")

    runtime_task = asyncio.create_task(runtime.run())
    try:
        await asyncio.wait_for(factory.entered.wait(), timeout=1.0)
        assert runtime.state is ConnectorState.CONNECTING
        await wait_for_tasks(1)
        with inbox_env.session_factory() as db:
            historical_row = db.get(
                ChannelInboundMessage,
                historical.inbound_id,
            )
            assert historical_row.command_status == "completed"

        factory.release.set()
        await wait_for_tasks(2)
        with inbox_env.session_factory() as db:
            live_row = db.scalar(
                select(ChannelInboundMessage).where(
                    ChannelInboundMessage.platform_message_id
                    == "post-auth-live"
                )
            )
            assert live_row is not None
            assert live_row.command_status == "completed"

        runtime.request_stop()
        stopped = await asyncio.wait_for(runtime_task, timeout=2.0)
        assert stopped is ConnectorState.STOPPED
        assert runner._inflight_task is None
    finally:
        factory.release.set()
        runtime.request_stop()
        if not runtime_task.done():
            runtime_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await runtime_task


@pytest.mark.asyncio
async def test_connector_cancel_during_pre_auth_recovery_waits_for_inflight(
    inbox_env,
    monkeypatch,
):
    with inbox_env.session_factory() as db:
        ChannelInboxService(
            db,
            task_service=TaskService(db, SETTINGS),
        ).record_inbound(
            inbox_env.connector_id,
            inbox_env.platform_user_id,
            "pre-auth-cancel-recovery",
            _normalized_command(inbox_env),
        )

    entered = threading.Event()
    release = threading.Event()
    original = ChannelInboxService.process_task_creation

    def blocking_process(self, connector_id, inbound_id):
        entered.set()
        assert release.wait(timeout=2.0)
        return original(self, connector_id, inbound_id)

    monkeypatch.setattr(
        ChannelInboxService,
        "process_task_creation",
        blocking_process,
    )

    class NeverCreatedFactory:
        async def create(self, _connector_id):
            raise AssertionError("WebSocket must not be created")

        async def close(self, _handle):
            return None

    class IdleOutboxRunner:
        async def run_forever(self):
            return None

        def request_stop(self):
            return None

        async def shutdown(self):
            return None

    runner = _runner(inbox_env)
    runtime = ConnectorRuntime(
        inbox_env.connector_id,
        factory_builder=lambda _callbacks: NeverCreatedFactory(),
        outbox_runner_builder=lambda *_args: IdleOutboxRunner(),
        inbox_runner=runner,
        shutdown_timeout_seconds=2.0,
    )
    runtime_task = asyncio.create_task(runtime.run())
    try:
        assert await asyncio.wait_for(
            asyncio.to_thread(entered.wait, 1.0),
            timeout=1.0,
        )
        assert runtime.state is ConnectorState.INITIALIZING
        runtime_task.cancel()
        await asyncio.sleep(0.05)
        assert runtime_task.done() is False
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(runtime_task, timeout=2.0)
    finally:
        release.set()
        if not runtime_task.done():
            runtime_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await runtime_task

    assert runtime.state is ConnectorState.STOPPED
    assert runner._inflight_task is None
    assert _count(inbox_env.session_factory, Task) == 1


@pytest.mark.parametrize(
    "error_kind",
    ["domain_error_busy", "operational_error_busy"],
)
def test_process_busy_is_retryable_and_keeps_inbound_received(
    inbox_env,
    monkeypatch,
    error_kind,
):
    original = ChannelInboxService.process_task_creation
    calls = 0

    def busy_once(self, connector_id, inbound_id):
        nonlocal calls
        calls += 1
        if calls == 1:
            busy = sqlite3.OperationalError("database is locked")
            busy.sqlite_errorcode = sqlite3.SQLITE_BUSY
            operational = OperationalError("UPDATE task", {}, busy)
            if error_kind == "domain_error_busy":
                raise DomainError(409, "Database is busy") from operational
            raise operational
        return original(self, connector_id, inbound_id)

    monkeypatch.setattr(
        ChannelInboxService,
        "process_task_creation",
        busy_once,
    )

    async def scenario():
        runner = _runner(inbox_env)
        token = runner.activate_connection(FakeHandle())
        assert runner.submit_frame(
            token,
            _frame(inbox_env, msgid=f"busy-{error_kind}"),
        ).accepted
        first = await asyncio.wait_for(runner.run_once(), timeout=1.0)
        assert first.outcome == "retryable"
        assert first.result_code == "database_busy"
        assert first.retryable is True
        assert first.inbound_id is not None
        with inbox_env.session_factory() as db:
            inbound = db.get(ChannelInboundMessage, first.inbound_id)
            assert inbound.command_status == "received"
            assert inbound.processing_started_at is None
            assert db.scalar(select(func.count()).select_from(Task)) == 0

        second = await asyncio.wait_for(runner.run_once(), timeout=1.0)
        assert second.outcome == "completed"
        assert second.retryable is False

    asyncio.run(scenario())
    assert calls == 2
    assert _count(inbox_env.session_factory, Task) == 1
    assert _count(inbox_env.session_factory, ChannelOutboxMessage) == 1


def test_unknown_worker_exception_returns_fixed_error_without_raw_log(
    inbox_env,
    monkeypatch,
):
    events = []

    def fail_record(self, *args, **kwargs):
        raise RuntimeError(f"raw SQL and chat body {MARKER}")

    monkeypatch.setattr(ChannelInboxService, "record_inbound", fail_record)

    async def scenario():
        runner = _runner(inbox_env, event_sink=events.append)
        token = runner.activate_connection(FakeHandle())
        assert runner.submit_frame(
            token,
            _frame(inbox_env, msgid="internal-error"),
        ).accepted
        result = await asyncio.wait_for(runner.run_once(), timeout=1.0)
        assert result.outcome == "internal_error"
        assert result.result_code == "internal_error"
        assert result.retryable is False
        assert MARKER not in repr(result)

    asyncio.run(scenario())
    assert MARKER not in "".join(events)
    assert _count(inbox_env.session_factory, ChannelInboundMessage) == 0


def test_generation_invalidation_rejects_new_callbacks_but_drains_old_queue(
    inbox_env,
):
    async def scenario():
        runner = _runner(inbox_env)
        old_token = runner.activate_connection(FakeHandle())
        assert runner.submit_frame(
            old_token,
            _frame(inbox_env, msgid="old-queued"),
        ).accepted

        runner.invalidate_connection(old_token)
        stale = runner.submit_frame(
            old_token,
            _frame(inbox_env, msgid="old-after-invalidate"),
        )
        assert stale == type(stale)(accepted=False, code="stale_connection")

        first = await asyncio.wait_for(runner.run_once(), timeout=1.0)
        assert first.outcome == "completed"
        assert runner.submit_frame(
            old_token,
            _frame(inbox_env, msgid="old-again"),
        ).code == "stale_connection"

        new_token = runner.activate_connection(FakeHandle())
        assert runner.submit_frame(
            old_token,
            _frame(inbox_env, msgid="old-with-new-generation"),
        ).code == "stale_connection"
        assert runner.submit_frame(
            new_token,
            _frame(inbox_env, msgid="new-generation"),
        ).accepted
        second = await asyncio.wait_for(runner.run_once(), timeout=1.0)
        assert second.outcome == "completed"

    asyncio.run(scenario())
    with inbox_env.session_factory() as db:
        ids = set(db.scalars(select(ChannelInboundMessage.platform_message_id)))
    assert ids == {"old-queued", "new-generation"}
    assert _count(inbox_env.session_factory, Task) == 2


def test_connection_availability_queue_full_and_sensitive_repr(inbox_env):
    events = []

    async def scenario():
        runner = _runner(
            inbox_env,
            queue_capacity=1,
            event_sink=events.append,
        )
        disconnected = FakeHandle(connected=False)
        token = runner.activate_connection(disconnected)
        unavailable = runner.submit_frame(
            token,
            _frame(inbox_env, msgid="connected-false"),
        )
        assert unavailable.code == "connection_unavailable"

        handle = FakeHandle()
        token = runner.activate_connection(handle)
        first = runner.submit_frame(
            token,
            _frame(inbox_env, msgid="queue-first"),
        )
        full = runner.submit_frame(
            token,
            _frame(inbox_env, msgid="queue-second"),
        )
        assert first.accepted is True
        assert full.code == "queue_full"

        handle.closed = True
        closed = runner.submit_frame(
            token,
            _frame(inbox_env, msgid="closed-handle"),
        )
        assert closed.code == "connection_unavailable"
        result = await asyncio.wait_for(runner.run_once(), timeout=1.0)
        assert result.outcome == "completed"

    asyncio.run(scenario())
    assert _count(inbox_env.session_factory, Task) == 1
    assert MARKER not in "".join(events)


class _TrackedSessionContext:
    def __init__(self, session, owner):
        self._session = session
        self._owner = owner

    def __enter__(self):
        thread_id = threading.get_ident()
        self._owner.events.append(("enter", thread_id))
        self._owner.threads.append(thread_id)
        return self._session.__enter__()

    def __exit__(self, exc_type, exc, traceback):
        thread_id = threading.get_ident()
        self._owner.events.append(("exit", thread_id))
        self._owner.threads.append(thread_id)
        self._owner.closed_sessions += 1
        return self._session.__exit__(exc_type, exc, traceback)


class _TrackingSessionFactory:
    def __init__(self, factory):
        self._factory = factory
        self.events = []
        self.threads = []
        self.sessions = []
        self.closed_sessions = 0

    def __call__(self):
        session = self._factory()
        self.sessions.append(session)
        return _TrackedSessionContext(session, self)


def test_two_sessions_are_created_and_closed_in_worker_thread(inbox_env):
    tracking = _TrackingSessionFactory(inbox_env.session_factory)
    main_thread = threading.get_ident()

    async def scenario():
        runner = _runner(inbox_env, session_factory=tracking)
        token = runner.activate_connection(FakeHandle())
        assert runner.submit_frame(
            token,
            _frame(inbox_env, msgid="threaded-sessions"),
        ).accepted
        result = await asyncio.wait_for(runner.run_once(), timeout=1.0)
        assert result.outcome == "completed"

    asyncio.run(scenario())
    assert len(tracking.sessions) == 2
    assert tracking.closed_sessions == 2
    assert tracking.events == [
        ("enter", tracking.events[0][1]),
        ("exit", tracking.events[0][1]),
        ("enter", tracking.events[2][1]),
        ("exit", tracking.events[2][1]),
    ]
    assert all(thread_id != main_thread for thread_id in tracking.threads)
    assert len({event[1] for event in tracking.events[:2]}) == 1
    assert len({event[1] for event in tracking.events[2:]}) == 1


def test_natural_language_text_creates_task_through_existing_policy_and_approval(
    inbox_env,
):
    prompt = "Inspect the runner project for potential problems."
    interpreter = FakeTaskIntentInterpreter(
        {
            prompt: TaskIntent(
                intent="submit_task",
                prompt=prompt,
                project_hint=str(inbox_env.project_id),
                session_hint=str(inbox_env.session_id),
            )
        }
    )

    async def scenario():
        runner = _runner(
            inbox_env,
            task_intent_interpreter=interpreter,
        )
        token = runner.activate_connection(FakeHandle())
        submitted = runner.submit_frame(
            token,
            _frame(
                inbox_env,
                msgid="natural-language-success",
                content=prompt,
            ),
        )
        assert submitted.accepted is True
        return await asyncio.wait_for(runner.run_once(), timeout=1.0)

    result = asyncio.run(scenario())
    assert result.outcome == "completed"
    assert result.result_code == "task_created"
    with inbox_env.session_factory() as db:
        inbound = db.get(ChannelInboundMessage, result.inbound_id)
        link = db.scalar(
            select(ChannelTaskLink).where(
                ChannelTaskLink.origin_inbound_message_id == inbound.id
            )
        )
        assert link is not None
        task = db.get(Task, link.task_id)
        approval = db.scalar(
            select(Approval).where(Approval.task_id == task.id)
        )
        outbox = db.scalar(
            select(ChannelOutboxMessage).where(
                ChannelOutboxMessage.source_inbound_message_id == inbound.id
            )
        )
        events = list(
            db.scalars(
                select(TaskEvent)
                .where(TaskEvent.task_id == task.id)
                .order_by(TaskEvent.sequence)
            )
        )

    assert inbound.normalized_command == {
        "name": "natural_language_task",
        "version": 1,
        "text": prompt,
    }
    assert inbound.command_status == "completed"
    assert task.user_id == inbox_env.user_id
    assert task.project_id == inbox_env.project_id
    assert task.session_id == inbox_env.session_id
    assert task.description == prompt
    assert task.agent_type == "codex"
    assert task.task_type == "agent_task"
    assert task.priority == 5
    assert task.timeout_seconds == 300
    assert task.status == "pending_approval"
    decision = parse_policy_decision(task.policy_decision_json)
    assert decision.risk is RiskLevel.HIGH
    assert decision.approval_required is True
    assert decision.approval_scope is ApprovalScope.OWNER
    assert decision.rule_id == "generic_agent_prompt"
    assert approval is not None
    assert approval.status == "pending"
    assert approval.requested_by == inbox_env.user_id
    assert link is not None
    assert link.task_id == task.id
    assert [event.event_type for event in events] == [
        "task.created",
        "task.policy_decision",
        "task.approval_requested",
    ]
    assert outbox is not None
    assert outbox.message_kind == "inbound_natural_language_task_created"
    assert outbox.task_id == task.id
    assert outbox.payload_summary is None


def test_deterministic_and_unknown_slash_commands_never_call_interpreter(
    inbox_env,
):
    class ForbiddenInterpreter:
        def __init__(self):
            self.calls = 0

        def interpret(self, _text):
            self.calls += 1
            raise AssertionError("Slash commands must not reach the interpreter")

    interpreter = ForbiddenInterpreter()

    async def scenario():
        runner = _runner(
            inbox_env,
            task_intent_interpreter=interpreter,
        )
        token = runner.activate_connection(FakeHandle())
        run_submission = runner.submit_frame(
            token,
            _frame(inbox_env, msgid="compat-run"),
        )
        status_submission = runner.submit_frame(
            token,
            _frame(
                inbox_env,
                msgid="compat-status",
                content=f"/status {uuid4()}",
            ),
        )
        unknown_submission = runner.submit_frame(
            token,
            _frame(
                inbox_env,
                msgid="compat-unknown",
                content="/unknown DO_NOT_INTERPRET",
            ),
        )
        assert run_submission.accepted is True
        assert status_submission.accepted is True
        assert unknown_submission.accepted is False
        assert unknown_submission.code == "invalid_command"
        first = await asyncio.wait_for(runner.run_once(), timeout=1.0)
        second = await asyncio.wait_for(runner.run_once(), timeout=1.0)
        return first, second

    first, second = asyncio.run(scenario())
    assert first.outcome == "completed"
    assert first.result_code == "task_created"
    assert second.outcome == "completed"
    assert second.result_code == "task_unavailable"
    assert interpreter.calls == 0
    assert _count(inbox_env.session_factory, ChannelInboundMessage) == 2
    assert _count(inbox_env.session_factory, Task) == 1


def test_missing_production_interpreter_returns_fixed_failure_without_task(
    inbox_env,
):
    prompt = "PRIVATE_USER_PROMPT_MUST_ONLY_BE_STORED_IN_INBOX"

    async def scenario():
        runner = _runner(inbox_env)
        token = runner.activate_connection(FakeHandle())
        assert runner.submit_frame(
            token,
            _frame(
                inbox_env,
                msgid="natural-language-no-provider",
                content=prompt,
            ),
        ).accepted
        return await asyncio.wait_for(runner.run_once(), timeout=1.0)

    result = asyncio.run(scenario())
    assert result.outcome == "failed"
    assert result.result_code == "task_intent_unavailable"
    with inbox_env.session_factory() as db:
        inbound = db.get(ChannelInboundMessage, result.inbound_id)
        outbox = db.scalar(
            select(ChannelOutboxMessage).where(
                ChannelOutboxMessage.source_inbound_message_id == inbound.id
            )
        )
    assert inbound.normalized_command == {
        "name": "natural_language_task",
        "version": 1,
        "text": prompt,
    }
    assert inbound.command_status == "failed"
    assert inbound.result_code == "task_intent_unavailable"
    assert outbox is not None
    assert outbox.message_kind == "inbound_command_failed"
    assert outbox.payload_summary == INBOUND_FAILURE_MESSAGES[
        "task_intent_unavailable"
    ]
    assert prompt not in outbox.payload_summary
    assert _count(inbox_env.session_factory, Task) == 0
    assert _count(inbox_env.session_factory, Approval) == 0
    assert _count(inbox_env.session_factory, ChannelTaskLink) == 0


def test_unbound_platform_user_cannot_reach_natural_language_interpreter(
    inbox_env,
):
    class ForbiddenInterpreter:
        def __init__(self):
            self.calls = 0

        def interpret(self, _text):
            self.calls += 1
            raise AssertionError("Unauthorized text must not be interpreted")

    interpreter = ForbiddenInterpreter()

    async def scenario():
        runner = _runner(
            inbox_env,
            task_intent_interpreter=interpreter,
        )
        token = runner.activate_connection(FakeHandle())
        assert runner.submit_frame(
            token,
            _frame(
                inbox_env,
                msgid="natural-language-unauthorized",
                userid="unregistered-user",
                content="PRIVATE_UNAUTHORIZED_TEXT",
            ),
        ).accepted
        return await asyncio.wait_for(runner.run_once(), timeout=1.0)

    result = asyncio.run(scenario())
    assert result.outcome == "rejected"
    assert result.result_code == "inbound_unauthorized"
    assert interpreter.calls == 0
    assert _count(inbox_env.session_factory, ChannelInboundMessage) == 0
    assert _count(inbox_env.session_factory, Task) == 0
    assert _count(inbox_env.session_factory, Approval) == 0
    assert _count(inbox_env.session_factory, ChannelTaskLink) == 0
    assert _count(inbox_env.session_factory, ChannelOutboxMessage) == 0


@pytest.mark.parametrize(
    ("interpreter_response", "expected_code", "expected_outcome"),
    [
        (
            TaskIntentErrorCode.INTERPRETER_TIMEOUT,
            "task_intent_timeout",
            "failed",
        ),
        (
            TaskIntentErrorCode.INTERPRETER_UNAVAILABLE,
            "task_intent_unavailable",
            "failed",
        ),
        (
            {"intent": "submit_task"},
            "invalid_task_intent",
            "rejected",
        ),
        (
            {
                "intent": "delete_task",
                "prompt": "MODEL_OUTPUT_SENSITIVE_VALUE",
            },
            "invalid_task_intent",
            "rejected",
        ),
        (
            {"intent": "submit_task", "prompt": ""},
            "invalid_task_intent",
            "rejected",
        ),
        (
            {
                "intent": "submit_task",
                "prompt": "x" * 513,
            },
            "invalid_task_intent",
            "rejected",
        ),
    ],
)
def test_interpreter_failures_create_only_a_fixed_outbox_reply(
    inbox_env,
    interpreter_response,
    expected_code,
    expected_outcome,
):
    prompt = f"private prompt for {expected_code}"
    interpreter = FakeTaskIntentInterpreter({prompt: interpreter_response})

    async def scenario():
        runner = _runner(
            inbox_env,
            task_intent_interpreter=interpreter,
        )
        token = runner.activate_connection(FakeHandle())
        assert runner.submit_frame(
            token,
            _frame(
                inbox_env,
                msgid=f"interpreter-failure-{expected_code}-{uuid4()}",
                content=prompt,
            ),
        ).accepted
        return await asyncio.wait_for(runner.run_once(), timeout=1.0)

    result = asyncio.run(scenario())
    assert result.outcome == expected_outcome
    assert result.result_code == expected_code
    with inbox_env.session_factory() as db:
        inbound = db.get(ChannelInboundMessage, result.inbound_id)
        outbox = db.scalar(
            select(ChannelOutboxMessage).where(
                ChannelOutboxMessage.source_inbound_message_id == inbound.id
            )
        )
    assert inbound.normalized_command["text"] == prompt
    assert inbound.command_status == expected_outcome
    assert outbox is not None
    assert outbox.payload_summary == INBOUND_FAILURE_MESSAGES[expected_code]
    assert "MODEL_OUTPUT_SENSITIVE_VALUE" not in outbox.payload_summary
    assert prompt not in outbox.payload_summary
    assert _count(inbox_env.session_factory, Task) == 0
    assert _count(inbox_env.session_factory, Approval) == 0
    assert _count(inbox_env.session_factory, ChannelTaskLink) == 0


def test_unexpected_interpreter_exception_is_not_forwarded_to_outbox(
    inbox_env,
):
    prompt = "private prompt for exception"
    marker = "RAW_INTERPRETER_EXCEPTION_MARKER"

    class RaisingInterpreter:
        def interpret(self, _text):
            raise RuntimeError(marker)

    async def scenario():
        runner = _runner(
            inbox_env,
            task_intent_interpreter=RaisingInterpreter(),
        )
        token = runner.activate_connection(FakeHandle())
        assert runner.submit_frame(
            token,
            _frame(
                inbox_env,
                msgid="interpreter-exception",
                content=prompt,
            ),
        ).accepted
        return await asyncio.wait_for(runner.run_once(), timeout=1.0)

    result = asyncio.run(scenario())
    assert result.outcome == "failed"
    assert result.result_code == "task_intent_unavailable"
    with inbox_env.session_factory() as db:
        outbox = db.scalar(select(ChannelOutboxMessage))
    assert outbox is not None
    assert outbox.payload_summary == INBOUND_FAILURE_MESSAGES[
        "task_intent_unavailable"
    ]
    assert marker not in outbox.payload_summary
    assert prompt not in outbox.payload_summary
    assert _count(inbox_env.session_factory, Task) == 0


@pytest.mark.parametrize(
    ("case", "expected_code"),
    [
        ("missing_project_hint", "invalid_task_intent"),
        ("project_missing", "project_not_found"),
        ("project_ambiguous", "project_ambiguous"),
        ("project_cross_owner", "task_target_unavailable"),
        ("project_inactive", "project_not_found"),
        ("session_missing", "session_not_found"),
        ("session_ambiguous", "session_ambiguous"),
        ("session_cross_owner", "task_target_unavailable"),
        ("session_project_mismatch", "session_project_mismatch"),
        ("session_inactive", "session_not_found"),
    ],
)
def test_owner_scoped_resolution_failures_never_create_task(
    inbox_env,
    case,
    expected_code,
):
    prompt = f"private project selection for {case}"
    hidden_marker = "OTHER_OWNER_PRIVATE_PROJECT_INFO"
    with inbox_env.session_factory() as db:
        project = db.get(Project, inbox_env.project_id)
        remote_session = db.get(SessionRecord, inbox_env.session_id)
        project_hint = str(project.id)
        session_hint = str(remote_session.id)
        if case == "missing_project_hint":
            project_hint = None
            session_hint = None
        elif case == "project_missing":
            project_hint = f"missing-{uuid4()}"
            session_hint = None
        elif case == "project_ambiguous":
            duplicate = Project(
                owner_id=inbox_env.user_id,
                name=f"duplicate-path-{uuid4()}",
                root_path=f"{project.root_path}/.",
                project_type="mapped",
                status="active",
            )
            db.add(duplicate)
            project_hint = project.root_path
            session_hint = None
        elif case == "project_cross_owner":
            other_user = User(
                username=f"other-{uuid4().hex[:8]}",
                display_name=hidden_marker,
                status="active",
            )
            other_project = Project(
                owner=other_user,
                name=hidden_marker,
                root_path=f"D:/{hidden_marker}/{uuid4()}",
                project_type="mapped",
                status="active",
            )
            db.add_all([other_user, other_project])
            db.flush()
            project_hint = str(other_project.id)
            session_hint = None
        elif case == "project_inactive":
            project.status = "archived"
            session_hint = None
        elif case == "session_missing":
            session_hint = str(uuid4())
        elif case == "session_ambiguous":
            db.add(
                SessionRecord(
                    user_id=inbox_env.user_id,
                    project_id=project.id,
                    title=f"second-{uuid4()}",
                    status="active",
                )
            )
            session_hint = None
        elif case == "session_cross_owner":
            other_user = User(
                username=f"other-{uuid4().hex[:8]}",
                display_name=hidden_marker,
                status="active",
            )
            other_project = Project(
                owner=other_user,
                name=hidden_marker,
                root_path=f"D:/{hidden_marker}/{uuid4()}",
                project_type="mapped",
                status="active",
            )
            other_session = SessionRecord(
                user=other_user,
                project=other_project,
                title=hidden_marker,
                status="active",
            )
            db.add_all([other_user, other_project, other_session])
            db.flush()
            session_hint = str(other_session.id)
        elif case == "session_project_mismatch":
            second_project = Project(
                owner_id=inbox_env.user_id,
                name=f"second-project-{uuid4()}",
                root_path=f"D:/second/{uuid4()}",
                project_type="mapped",
                status="active",
            )
            db.add(second_project)
            db.flush()
            second_session = SessionRecord(
                user_id=inbox_env.user_id,
                project_id=second_project.id,
                title=f"second-session-{uuid4()}",
                status="active",
            )
            db.add(second_session)
            db.flush()
            session_hint = str(second_session.id)
        elif case == "session_inactive":
            remote_session.status = "closed"
        db.commit()

    interpreter = FakeTaskIntentInterpreter(
        {
            prompt: TaskIntent(
                intent="submit_task",
                prompt=prompt,
                project_hint=project_hint,
                session_hint=session_hint,
            )
        }
    )

    async def scenario():
        runner = _runner(
            inbox_env,
            task_intent_interpreter=interpreter,
        )
        token = runner.activate_connection(FakeHandle())
        assert runner.submit_frame(
            token,
            _frame(
                inbox_env,
                msgid=f"resolution-{case}",
                content=prompt,
            ),
        ).accepted
        return await asyncio.wait_for(runner.run_once(), timeout=1.0)

    result = asyncio.run(scenario())
    assert result.outcome == "rejected"
    assert result.result_code == expected_code
    with inbox_env.session_factory() as db:
        inbound = db.get(ChannelInboundMessage, result.inbound_id)
        outbox = db.scalar(
            select(ChannelOutboxMessage).where(
                ChannelOutboxMessage.source_inbound_message_id == inbound.id
            )
        )
    assert inbound.command_status == "rejected"
    assert inbound.result_code == expected_code
    assert outbox is not None
    assert outbox.payload_summary == INBOUND_FAILURE_MESSAGES[expected_code]
    assert hidden_marker not in outbox.payload_summary
    assert prompt not in outbox.payload_summary
    assert _count(inbox_env.session_factory, Task) == 0
    assert _count(inbox_env.session_factory, Approval) == 0
    assert _count(inbox_env.session_factory, ChannelTaskLink) == 0


def test_concurrent_natural_language_delivery_creates_at_most_one_task(
    inbox_env,
    monkeypatch,
):
    prompt = "Run one concurrent natural language task."
    intent = TaskIntent(
        intent="submit_task",
        prompt=prompt,
        project_hint=str(inbox_env.project_id),
        session_hint=str(inbox_env.session_id),
    )
    with inbox_env.session_factory() as db:
        recorded = ChannelInboxService(
            db,
            task_service=TaskService(db, SETTINGS),
        ).record_inbound(
            inbox_env.connector_id,
            inbox_env.platform_user_id,
            "concurrent-natural-language",
            {
                "name": "natural_language_task",
                "version": 1,
                "text": prompt,
            },
        )

    barrier = threading.Barrier(2)

    class BarrierInterpreter:
        def __init__(self):
            self.calls = 0
            self._lock = threading.Lock()

        def interpret(self, text):
            assert text == prompt
            with self._lock:
                self.calls += 1
            barrier.wait(timeout=3.0)
            return intent

    interpreter = BarrierInterpreter()
    original_create = TaskService.create
    create_calls = 0
    create_lock = threading.Lock()

    def counting_create(self, *args, **kwargs):
        nonlocal create_calls
        with create_lock:
            create_calls += 1
        return original_create(self, *args, **kwargs)

    monkeypatch.setattr(TaskService, "create", counting_create)

    async def scenario():
        first = _runner(
            inbox_env,
            task_intent_interpreter=interpreter,
        )
        second = _runner(
            inbox_env,
            task_intent_interpreter=interpreter,
        )
        return await asyncio.wait_for(
            asyncio.gather(
                first.recover_persisted_once(),
                second.recover_persisted_once(),
            ),
            timeout=6.0,
        )

    first_result, second_result = asyncio.run(scenario())
    assert interpreter.calls == 2
    assert {first_result.outcome, second_result.outcome} == {
        "completed",
        "not_claimed",
    }
    assert {first_result.inbound_id, second_result.inbound_id} == {
        recorded.inbound_id
    }
    assert create_calls == 1
    assert _count(inbox_env.session_factory, Task) == 1
    assert _count(inbox_env.session_factory, Approval) == 1
    assert _count(inbox_env.session_factory, ChannelTaskLink) == 1
    assert _count(inbox_env.session_factory, ChannelOutboxMessage) == 1


def test_bound_natural_language_message_routes_to_conversation_not_task_intent(
    inbox_env,
):
    conversation_id, binding_id = _bind_conversation(inbox_env)
    interpreter = _CountingInterpreter()
    prompt = "Remember ALPHA-2026 in this conversation."

    async def scenario():
        runner = _runner(
            inbox_env,
            task_intent_interpreter=interpreter,
        )
        token = runner.activate_connection(FakeHandle())
        submitted = runner.submit_frame(
            token,
            _frame(
                inbox_env,
                msgid="bound-natural-language",
                content=prompt,
            ),
        )
        assert submitted.accepted is True
        return await asyncio.wait_for(runner.run_once(), timeout=10.0)

    result = asyncio.run(scenario())
    assert result.outcome == "completed"
    assert result.result_code == "task_created"
    assert interpreter.calls == []
    with inbox_env.session_factory() as db:
        inbound = db.get(ChannelInboundMessage, result.inbound_id)
        binding = db.get(ConversationChannelBinding, binding_id)
        link = db.scalar(
            select(ChannelTaskLink).where(
                ChannelTaskLink.origin_inbound_message_id == inbound.id
            )
        )
        task = db.get(Task, link.task_id)
        session = db.get(SessionRecord, task.session_id)
        user_message = db.scalar(
            select(ConversationMessage).where(
                ConversationMessage.task_id == task.id,
                ConversationMessage.role == "user",
            )
        )
        assistant_message = db.scalar(
            select(ConversationMessage).where(
                ConversationMessage.task_id == task.id,
                ConversationMessage.role == "assistant",
            )
        )
        outbox = db.scalar(
            select(ChannelOutboxMessage).where(
                ChannelOutboxMessage.source_inbound_message_id == inbound.id
            )
        )
        assert binding.status == "active"
        assert inbound.command_status == "completed"
        assert task.project_id is None
        assert task.description == prompt
        assert session.conversation_id == conversation_id
        assert session.project_id is None
        assert session.workspace_root
        assert user_message.conversation_id == conversation_id
        assert user_message.source_inbound_message_id == inbound.id
        assert user_message.client_message_id == f"wecom:{inbound.id}"
        assert user_message.task_id == task.id
        assert assistant_message.status == "pending"
        assert assistant_message.task_id == task.id
        assert link.task_id == task.id
        assert outbox.message_kind == "inbound_natural_language_task_created"
        assert outbox.task_id == task.id


def test_bound_workspace_preparation_happens_before_inbound_claim(
    inbox_env,
    monkeypatch,
):
    _conversation_id, _binding_id = _bind_conversation(inbox_env)
    original = ConversationWorkspaceService.ensure_workspace
    observed_statuses = []

    def probing_ensure_workspace(service, conversation_id):
        with inbox_env.session_factory() as db:
            inbound = db.scalar(select(ChannelInboundMessage))
            observed_statuses.append(
                inbound.command_status if inbound is not None else None
            )
        return original(service, conversation_id)

    monkeypatch.setattr(
        ConversationWorkspaceService,
        "ensure_workspace",
        probing_ensure_workspace,
    )

    async def scenario():
        runner = _runner(
            inbox_env,
            task_intent_interpreter=_CountingInterpreter(),
        )
        token = runner.activate_connection(FakeHandle())
        runner.submit_frame(
            token,
            _frame(
                inbox_env,
                msgid="bound-workspace-order",
                content="Prepare workspace before claim",
            ),
        )
        return await asyncio.wait_for(runner.run_once(), timeout=10.0)

    result = asyncio.run(scenario())
    assert result.outcome == "completed"
    assert observed_statuses == ["received"]


def test_command_message_stays_on_existing_path_when_identity_is_bound(
    inbox_env,
):
    conversation_id, _binding_id = _bind_conversation(inbox_env)

    async def scenario():
        runner = _runner(inbox_env)
        token = runner.activate_connection(FakeHandle())
        submitted = runner.submit_frame(
            token,
            _frame(
                inbox_env,
                msgid="bound-run-command",
            ),
        )
        assert submitted.accepted is True
        return await asyncio.wait_for(runner.run_once(), timeout=10.0)

    result = asyncio.run(scenario())
    assert result.outcome == "completed"
    with inbox_env.session_factory() as db:
        task = db.scalar(select(Task))
        assert task.project_id == inbox_env.project_id
        assert task.session_id == inbox_env.session_id
        assert db.scalar(
            select(func.count())
            .select_from(ConversationMessage)
            .where(
                ConversationMessage.conversation_id == conversation_id
            )
        ) == 0


def test_bound_duplicate_inbound_creates_one_conversation_task(inbox_env):
    conversation_id, _binding_id = _bind_conversation(inbox_env)
    interpreter = _CountingInterpreter()
    frame = _frame(
        inbox_env,
        msgid="bound-duplicate",
        content="Only one task may be created.",
    )

    async def scenario():
        runner = _runner(
            inbox_env,
            task_intent_interpreter=interpreter,
        )
        token = runner.activate_connection(FakeHandle())
        assert runner.submit_frame(token, frame).accepted is True
        first = await asyncio.wait_for(runner.run_once(), timeout=10.0)
        assert runner.submit_frame(token, frame).accepted is True
        second = await asyncio.wait_for(runner.run_once(), timeout=10.0)
        return first, second

    first, second = asyncio.run(scenario())
    assert first.outcome == "completed"
    assert second.outcome == "duplicate_terminal"
    assert interpreter.calls == []
    assert _count(inbox_env.session_factory, Task) == 1
    assert _count(inbox_env.session_factory, ChannelTaskLink) == 1
    with inbox_env.session_factory() as db:
        messages = list(
            db.scalars(
                select(ConversationMessage).where(
                    ConversationMessage.conversation_id
                    == conversation_id
                )
            )
        )
        assert [(item.role, item.status) for item in messages] == [
            ("user", "completed"),
            ("assistant", "pending"),
        ]


def test_bound_conversation_busy_rejects_without_m3_fallback(inbox_env):
    conversation_id, _binding_id = _bind_conversation(inbox_env)
    interpreter = _CountingInterpreter()

    async def scenario():
        runner = _runner(
            inbox_env,
            task_intent_interpreter=interpreter,
        )
        token = runner.activate_connection(FakeHandle())
        runner.submit_frame(
            token,
            _frame(
                inbox_env,
                msgid="bound-busy-first",
                content="First turn keeps the conversation busy",
            ),
        )
        first = await asyncio.wait_for(runner.run_once(), timeout=10.0)
        runner.submit_frame(
            token,
            _frame(
                inbox_env,
                msgid="bound-busy-second",
                content="Second turn while first is pending",
            ),
        )
        second = await asyncio.wait_for(runner.run_once(), timeout=10.0)
        return first, second

    first, second = asyncio.run(scenario())
    assert first.outcome == "completed"
    assert second.outcome == "rejected"
    assert second.result_code == "task_target_unavailable"
    assert interpreter.calls == []
    assert _count(inbox_env.session_factory, Task) == 1
    with inbox_env.session_factory() as db:
        assert db.scalar(
            select(func.count())
            .select_from(ConversationMessage)
            .where(
                ConversationMessage.conversation_id == conversation_id
            )
        ) == 2


def test_revoked_binding_sends_new_message_to_m3_task_intent_path(
    inbox_env,
):
    conversation_id, binding_id = _bind_conversation(inbox_env)
    first_prompt = "Bound first message"
    second_prompt = "After revoke use M3 path"

    async def bound_first():
        runner = _runner(
            inbox_env,
            task_intent_interpreter=_CountingInterpreter(),
        )
        token = runner.activate_connection(FakeHandle())
        runner.submit_frame(
            token,
            _frame(
                inbox_env,
                msgid="bound-before-revoke",
                content=first_prompt,
            ),
        )
        return await asyncio.wait_for(runner.run_once(), timeout=10.0)

    assert asyncio.run(bound_first()).outcome == "completed"
    with inbox_env.session_factory() as db:
        user = db.get(User, inbox_env.user_id)
        ConversationChannelBindingService(db).revoke(
            user,
            conversation_id,
            binding_id,
        )

    class RecordingInterpreter:
        def __init__(self):
            self.calls = []

        def interpret(self, text):
            self.calls.append(text)
            return TaskIntent(
                intent="submit_task",
                prompt=second_prompt,
                project_hint=str(inbox_env.project_id),
                session_hint=str(inbox_env.session_id),
            )

    interpreter = RecordingInterpreter()

    async def unbound_second():
        runner = _runner(
            inbox_env,
            task_intent_interpreter=interpreter,
        )
        token = runner.activate_connection(FakeHandle())
        runner.submit_frame(
            token,
            _frame(
                inbox_env,
                msgid="m3-after-revoke",
                content=second_prompt,
            ),
        )
        return await asyncio.wait_for(runner.run_once(), timeout=10.0)

    result = asyncio.run(unbound_second())
    assert result.outcome == "completed"
    assert interpreter.calls == [second_prompt]
    assert _count(inbox_env.session_factory, Task) == 2
    with inbox_env.session_factory() as db:
        latest_link = db.scalar(
            select(ChannelTaskLink).where(
                ChannelTaskLink.origin_inbound_message_id
                == result.inbound_id
            )
        )
        latest_task = db.get(Task, latest_link.task_id)
        conversation_messages = db.scalar(
            select(func.count())
            .select_from(ConversationMessage)
            .where(
                ConversationMessage.conversation_id == conversation_id
            )
        )
        assert latest_task.project_id == inbox_env.project_id
        assert latest_task.description == second_prompt
        assert conversation_messages == 2


def test_foreign_identity_binding_cannot_route_into_another_users_conversation(
    inbox_env,
):
    conversation_id, _binding_id = _bind_conversation(inbox_env)
    with inbox_env.session_factory() as db:
        foreign_user = User(
            username=f"foreign-reader-{uuid4().hex[:8]}",
            display_name="Foreign",
            status="active",
        )
        db.add(foreign_user)
        db.flush()
        foreign_identity = ChannelIdentity(
            connector_id=inbox_env.connector_id,
            platform_user_id="foreign-platform-user",
            user_id=foreign_user.id,
        )
        db.add(foreign_identity)
        db.flush()
        db.add(
            ConversationChannelBinding(
                conversation_id=conversation_id,
                connector_id=inbox_env.connector_id,
                identity_id=foreign_identity.id,
                external_conversation_id=None,
                conversation_type="direct",
                status="active",
            )
        )
        db.commit()

    async def scenario():
        runner = _runner(inbox_env)
        token = runner.activate_connection(FakeHandle())
        runner.submit_frame(
            token,
            _frame(
                inbox_env,
                msgid="foreign-bound-attempt",
                userid="foreign-platform-user",
                content="Must not reach the conversation.",
            ),
        )
        return await asyncio.wait_for(runner.run_once(), timeout=10.0)

    result = asyncio.run(scenario())
    assert result.outcome == "rejected"
    assert result.result_code == "resource_unavailable"
    assert _count(inbox_env.session_factory, Task) == 0
    with inbox_env.session_factory() as db:
        assert db.scalar(
            select(func.count())
            .select_from(ConversationMessage)
            .where(
                ConversationMessage.conversation_id == conversation_id
            )
        ) == 0


def test_completed_natural_language_replay_skips_interpreter_and_task_creation(
    inbox_env,
    monkeypatch,
):
    prompt = "Execute this natural language request once."

    class CountingInterpreter:
        def __init__(self):
            self.calls = 0

        def interpret(self, _text):
            self.calls += 1
            return TaskIntent(
                intent="submit_task",
                prompt=prompt,
                project_hint=str(inbox_env.project_id),
                session_hint=str(inbox_env.session_id),
            )

    interpreter = CountingInterpreter()
    original_create = TaskService.create
    create_calls = 0

    def counting_create(self, *args, **kwargs):
        nonlocal create_calls
        create_calls += 1
        return original_create(self, *args, **kwargs)

    monkeypatch.setattr(TaskService, "create", counting_create)
    frame = _frame(
        inbox_env,
        msgid="natural-language-replay",
        content=prompt,
    )

    async def scenario():
        runner = _runner(
            inbox_env,
            task_intent_interpreter=interpreter,
        )
        token = runner.activate_connection(FakeHandle())
        assert runner.submit_frame(token, frame).accepted
        assert runner.submit_frame(token, frame).accepted
        first = await asyncio.wait_for(runner.run_once(), timeout=1.0)
        replay = await asyncio.wait_for(runner.run_once(), timeout=1.0)
        return first, replay

    first, replay = asyncio.run(scenario())
    assert first.outcome == "completed"
    assert replay.outcome == "duplicate_terminal"
    assert replay.result_code == "already_completed"
    assert interpreter.calls == 1
    assert create_calls == 1
    assert _count(inbox_env.session_factory, Task) == 1
    assert _count(inbox_env.session_factory, Approval) == 1
    assert _count(inbox_env.session_factory, ChannelTaskLink) == 1
    assert _count(inbox_env.session_factory, ChannelOutboxMessage) == 1


def test_transaction_failure_rolls_back_all_natural_language_records_and_recovers(
    inbox_env,
    monkeypatch,
):
    prompt = "Recover this natural language task after a transaction failure."

    class CountingInterpreter:
        def __init__(self):
            self.calls = 0

        def interpret(self, _text):
            self.calls += 1
            return TaskIntent(
                intent="submit_task",
                prompt=prompt,
                project_hint=str(inbox_env.project_id),
                session_hint=str(inbox_env.session_id),
            )

    interpreter = CountingInterpreter()
    original = ChannelOutboxService.enqueue_inbound_response
    outbox_calls = 0

    def fail_once(self, *args, **kwargs):
        nonlocal outbox_calls
        outbox_calls += 1
        if outbox_calls == 1:
            busy = sqlite3.OperationalError("database is locked")
            busy.sqlite_errorcode = sqlite3.SQLITE_BUSY
            raise OperationalError("INSERT outbox", {}, busy)
        return original(self, *args, **kwargs)

    monkeypatch.setattr(
        ChannelOutboxService,
        "enqueue_inbound_response",
        fail_once,
    )

    async def scenario():
        runner = _runner(
            inbox_env,
            task_intent_interpreter=interpreter,
        )
        token = runner.activate_connection(FakeHandle())
        assert runner.submit_frame(
            token,
            _frame(
                inbox_env,
                msgid="natural-language-transaction-retry",
                content=prompt,
            ),
        ).accepted
        first = await asyncio.wait_for(runner.run_once(), timeout=1.0)
        assert first.outcome == "retryable"
        assert first.result_code == "database_busy"
        assert _count(inbox_env.session_factory, ChannelInboundMessage) == 1
        assert _count(inbox_env.session_factory, Task) == 0
        assert _count(inbox_env.session_factory, Approval) == 0
        assert _count(inbox_env.session_factory, ChannelTaskLink) == 0
        assert _count(inbox_env.session_factory, ChannelOutboxMessage) == 0
        with inbox_env.session_factory() as db:
            inbound = db.scalar(select(ChannelInboundMessage))
            assert inbound.command_status == "received"
        second = await asyncio.wait_for(runner.run_once(), timeout=1.0)
        return first, second

    first, recovered = asyncio.run(scenario())
    assert first.outcome == "retryable"
    assert first.result_code == "database_busy"
    assert recovered.outcome == "completed"
    assert recovered.result_code == "task_created"
    assert interpreter.calls == 2
    assert outbox_calls == 2
    assert _count(inbox_env.session_factory, Task) == 1
    assert _count(inbox_env.session_factory, Approval) == 1
    assert _count(inbox_env.session_factory, ChannelTaskLink) == 1
    assert _count(inbox_env.session_factory, ChannelOutboxMessage) == 1


def test_conversation_management_commands_share_service_and_return_outbox(
    inbox_env,
):
    interpreter = _CountingInterpreter()

    async def scenario():
        runner = _runner(
            inbox_env,
            task_intent_interpreter=interpreter,
        )
        token = runner.activate_connection(FakeHandle())
        results = []
        for index, message in enumerate(
            (
                "/new 文献检索",
                "/new 超算计算",
                "/list",
                "/rename 超算计算研究",
                "/switch 2",
                "/current",
                "/archive",
                "/list",
                "/restore 1",
                "/current",
                "/help",
            )
        ):
            assert runner.submit_frame(
                token,
                _frame(
                    inbox_env,
                    msgid=f"management-command-{index}",
                    content=message,
                ),
            ).accepted is True
            results.append(
                await asyncio.wait_for(
                    runner.run_once(),
                    timeout=10.0,
                )
            )
        return results

    results = asyncio.run(scenario())
    assert all(result.outcome == "completed" for result in results)
    assert interpreter.calls == []
    assert _count(inbox_env.session_factory, Task) == 0
    with inbox_env.session_factory() as db:
        conversations = list(
            db.scalars(
                select(Conversation).where(
                    Conversation.user_id == inbox_env.user_id
                )
            )
        )
        assert {item.title for item in conversations} == {
            "文献检索",
            "超算计算研究",
        }
        active_bindings = list(
            db.scalars(
                select(ConversationChannelBinding).where(
                    ConversationChannelBinding.connector_id
                    == inbox_env.connector_id,
                    ConversationChannelBinding.identity_id
                    == inbox_env.identity_id,
                    ConversationChannelBinding.status == "active",
                )
            )
        )
        assert len(active_bindings) == 1
        active_conversation = db.get(
            Conversation,
            active_bindings[0].conversation_id,
        )
        assert active_conversation.title == "文献检索"
        outbox = list(
            db.scalars(
                select(ChannelOutboxMessage)
                .where(
                    ChannelOutboxMessage.message_kind
                    == "inbound_conversation_management"
                )
                .order_by(ChannelOutboxMessage.created_at.asc())
            )
        )
        assert len(outbox) == len(results)
        messages = [item.payload_summary or "" for item in outbox]
        assert any("已新建并切换到聊天" in item for item in messages)
        assert any("聊天列表" in item for item in messages)
        assert any("已切换到聊天：文献检索" in item for item in messages)
        assert any("当前聊天：文献检索" in item for item in messages)
        assert any("已归档聊天" in item for item in messages)
        assert any("已恢复并切换到聊天" in item for item in messages)
        assert any("可用聊天命令" in item for item in messages)


def test_natural_language_conversation_management_precedes_task_creation(
    inbox_env,
):
    interpreter = _CountingInterpreter()

    async def scenario():
        runner = _runner(
            inbox_env,
            task_intent_interpreter=interpreter,
        )
        token = runner.activate_connection(FakeHandle())
        results = []
        for index, message in enumerate(
            (
                "新建一个专门检索 arXiv 文献的聊天。",
                "我想另外开一个聊天讨论 DMRG 计算。",
                "回到刚才检索 arXiv 文献的聊天。",
                "把当前聊天改名为蜂窝 t-J 模型研究。",
                "切换到 DMRG 计算聊天。",
                "归档当前聊天。",
                "恢复之前归档的 DMRG 计算聊天。",
                "帮我处理一下聊天设置。",
            )
        ):
            assert runner.submit_frame(
                token,
                _frame(
                    inbox_env,
                    msgid=f"management-natural-{index}",
                    content=message,
                ),
            ).accepted is True
            results.append(
                await asyncio.wait_for(
                    runner.run_once(),
                    timeout=10.0,
                )
            )
        return results

    results = asyncio.run(scenario())
    assert all(result.outcome == "completed" for result in results)
    assert results[-1].result_code == "conversation_clarification"
    assert interpreter.calls == []
    assert _count(inbox_env.session_factory, Task) == 0
    with inbox_env.session_factory() as db:
        conversations = list(
            db.scalars(
                select(Conversation).where(
                    Conversation.user_id == inbox_env.user_id
                )
            )
        )
        assert {item.title for item in conversations} == {
            "蜂窝 t-J 模型研究",
            "DMRG 计算",
        }
        active = db.scalar(
            select(ConversationChannelBinding).where(
                ConversationChannelBinding.connector_id
                == inbox_env.connector_id,
                ConversationChannelBinding.identity_id
                == inbox_env.identity_id,
                ConversationChannelBinding.status == "active",
            )
        )
        assert db.get(Conversation, active.conversation_id).title == (
            "DMRG 计算"
        )
        assert db.scalar(
            select(func.count())
            .select_from(ConversationChannelBinding)
            .where(
                ConversationChannelBinding.connector_id
                == inbox_env.connector_id,
                ConversationChannelBinding.identity_id
                == inbox_env.identity_id,
                ConversationChannelBinding.status == "active",
            )
        ) == 1
        clarification = db.scalar(
            select(ChannelOutboxMessage).where(
                ChannelOutboxMessage.source_inbound_message_id
                == results[-1].inbound_id
            )
        )
        assert clarification.message_kind == "inbound_conversation_management"
        assert "请明确" in clarification.payload_summary


def test_concurrent_conversation_switches_keep_one_active_binding(inbox_env):
    created = []
    with inbox_env.session_factory() as db:
        user = db.get(User, inbox_env.user_id)
        service = ConversationManagementService(db)
        for title in ("目标一", "目标二", "当前"):
            result = service.execute(
                user,
                connector_id=inbox_env.connector_id,
                identity_id=inbox_env.identity_id,
                intent=ConversationManagementIntent(
                    action="new",
                    title=title,
                ),
            )
            created.append(result.conversation_id)

    barrier = threading.Barrier(2)

    def switch(target_id):
        barrier.wait(timeout=5)
        with inbox_env.session_factory() as db:
            user = db.get(User, inbox_env.user_id)
            try:
                result = ConversationManagementService(db).execute(
                    user,
                    connector_id=inbox_env.connector_id,
                    identity_id=inbox_env.identity_id,
                    intent=ConversationManagementIntent(
                        action="switch",
                        selector=str(target_id),
                    ),
                )
            except DomainError as exc:
                return ("error", exc.status_code)
            return ("ok", result.conversation_id)

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(switch, created[:2]))

    assert any(status == "ok" for status, _value in results)
    assert all(
        status == "ok" or (status == "error" and code == 409)
        for status, code in results
    )
    assert _count(inbox_env.session_factory, Task) == 0
    with inbox_env.session_factory() as db:
        active = list(
            db.scalars(
                select(ConversationChannelBinding).where(
                    ConversationChannelBinding.connector_id
                    == inbox_env.connector_id,
                    ConversationChannelBinding.identity_id
                    == inbox_env.identity_id,
                    ConversationChannelBinding.status == "active",
                )
            )
        )
        assert len(active) == 1
        assert active[0].conversation_id in created[:2]


def test_managed_identity_without_active_binding_prompts_instead_of_m3(
    inbox_env,
):
    interpreter = _CountingInterpreter()

    async def scenario():
        runner = _runner(
            inbox_env,
            task_intent_interpreter=interpreter,
        )
        token = runner.activate_connection(FakeHandle())

        async def send(message_id, content):
            assert runner.submit_frame(
                token,
                _frame(
                    inbox_env,
                    msgid=message_id,
                    content=content,
                ),
            ).accepted is True
            return await asyncio.wait_for(
                runner.run_once(),
                timeout=10.0,
            )

        results = {}
        results["new"] = await send("m47a-new", "/new 归档目标")
        results["archive"] = await send("m47a-archive", "/archive")
        results["no_active"] = await send(
            "m47a-no-active",
            "请分析一个普通问题。",
        )
        results["no_active_chat_words"] = await send(
            "m47a-no-active-chat-words",
            "测试普通消息：当前没有活动聊天。",
        )
        results["restore"] = await send(
            "m47a-restore",
            "恢复之前归档的归档目标聊天。",
        )
        results["restored_message"] = await send(
            "m47a-restored-message",
            "这是一条普通问题。",
        )
        with inbox_env.session_factory() as db:
            link = db.scalar(
                select(ChannelTaskLink).where(
                    ChannelTaskLink.origin_inbound_message_id
                    == results["restored_message"].inbound_id
                )
            )
            user = db.get(User, inbox_env.user_id)
            TaskService(db).cancel(user, link.task_id)
        results["archive_again"] = await send(
            "m47a-archive-again",
            "/archive",
        )
        results["natural_new"] = await send(
            "m47a-natural-new",
            "新建一个专门讨论 DMRG 计算的聊天。",
        )
        results["new_message"] = await send(
            "m47a-new-message",
            "新聊天中的普通消息。",
        )
        return results

    results = asyncio.run(scenario())
    assert results["new"].result_code == "conversation_created"
    assert results["archive"].result_code == "conversation_archived"
    assert results["no_active"].outcome == "completed"
    assert results["no_active"].result_code == "conversation_clarification"
    assert results["no_active_chat_words"].outcome == "completed"
    assert (
        results["no_active_chat_words"].result_code
        == "conversation_clarification"
    )
    assert results["restore"].result_code == "conversation_restored"
    assert results["restored_message"].result_code == "task_created"
    assert results["natural_new"].result_code == "conversation_created"
    assert results["new_message"].result_code == "task_created"
    assert interpreter.calls == []
    assert _count(inbox_env.session_factory, Task) == 2
    with inbox_env.session_factory() as db:
        tasks = list(db.scalars(select(Task)))
        assert {task.project_id for task in tasks} == {None}
        for result_key in ("no_active", "no_active_chat_words"):
            no_active_link = db.scalar(
                select(ChannelTaskLink.id).where(
                    ChannelTaskLink.origin_inbound_message_id
                    == results[result_key].inbound_id
                )
            )
            assert no_active_link is None
            no_active_outbox = db.scalar(
                select(ChannelOutboxMessage).where(
                    ChannelOutboxMessage.source_inbound_message_id
                    == results[result_key].inbound_id
                )
            )
            assert (
                no_active_outbox.message_kind
                == "inbound_conversation_management"
            )
            assert no_active_outbox.payload_summary == (
                NO_ACTIVE_CONVERSATION_MESSAGE
            )
            assert no_active_outbox.task_id is None
        conversations = list(
            db.scalars(
                select(Conversation).where(
                    Conversation.user_id == inbox_env.user_id
                )
            )
        )
        assert {item.title for item in conversations} == {
            "归档目标",
            "DMRG 计算",
        }
        active_binding = db.scalar(
            select(ConversationChannelBinding).where(
                ConversationChannelBinding.connector_id
                == inbox_env.connector_id,
                ConversationChannelBinding.identity_id
                == inbox_env.identity_id,
                ConversationChannelBinding.status == "active",
            )
        )
        active_conversation = db.get(
            Conversation,
            active_binding.conversation_id,
        )
        assert active_conversation.title == "DMRG 计算"
        for result_key, expected_title in (
            ("restored_message", "归档目标"),
            ("new_message", "DMRG 计算"),
        ):
            link = db.scalar(
                select(ChannelTaskLink).where(
                    ChannelTaskLink.origin_inbound_message_id
                    == results[result_key].inbound_id
                )
            )
            task = db.get(Task, link.task_id)
            session = db.get(SessionRecord, task.session_id)
            conversation = db.get(
                Conversation,
                session.conversation_id,
            )
            assert conversation.title == expected_title
            assert db.scalar(
                select(func.count())
                .select_from(ConversationMessage)
                .where(
                    ConversationMessage.conversation_id
                    == conversation.id
                )
            ) == 2
