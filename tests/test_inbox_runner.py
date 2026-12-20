from __future__ import annotations

import asyncio
import sqlite3
import threading
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, event, func, select
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import sessionmaker

from backend.channels.inbox_runner import InboxRunner
from backend.services.channel_inbox_service import ChannelInboxService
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


def _runner(
    env,
    *,
    session_factory=None,
    queue_capacity=100,
    event_sink=None,
):
    return InboxRunner(
        session_factory or env.session_factory,
        env.connector_id,
        BOT_ID,
        settings=SETTINGS,
        queue_capacity=queue_capacity,
        event_sink=event_sink,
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
            _frame(inbox_env, content=MARKER),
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
