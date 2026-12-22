from __future__ import annotations

import asyncio
import sqlite3
import threading
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, event, func, select
from sqlalchemy.orm import sessionmaker

from backend.channels.inbox_runner import InboxRunner
from backend.channels.inbound import InboxWorkerSummary
from backend.services.channel_inbox_service import ChannelInboxService
from backend.services.task_service import TaskService
from backend.settings import Settings
from backend.storage.models import (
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
BOT_ID = "concurrency-bot"


def _sqlite_engine(path):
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
def base_env(tmp_path):
    path = tmp_path / "inbox-runner-concurrency.db"
    engine = _sqlite_engine(path)
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    with factory() as db:
        user = User(
            username=f"concurrent-user-{uuid4().hex[:8]}",
            display_name="Concurrent User",
            status="active",
        )
        project = Project(
            owner=user,
            name=f"concurrent-project-{uuid4().hex[:8]}",
            root_path=str(tmp_path / f"project-{uuid4().hex}"),
            project_type="managed",
            status="active",
        )
        remote_session = SessionRecord(
            user=user,
            project=project,
            title="concurrent",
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
            "path": path,
            "user_id": user.id,
            "project_id": project.id,
            "session_id": remote_session.id,
            "connector_id": connector.id,
            "platform_user_id": identity.platform_user_id,
        }
    try:
        yield SimpleNamespace(
            engine=engine,
            session_factory=factory,
            **values,
        )
    finally:
        engine.dispose()


class FakeClient:
    is_connected = True


class FakeHandle:
    closed = False

    def __init__(self):
        self.client = FakeClient()


def _frame(env, msgid):
    return {
        "cmd": "aibot_msg_callback",
        "headers": {"req_id": f"req-{msgid}"},
        "body": {
            "msgid": msgid,
            "aibotid": BOT_ID,
            "chattype": "single",
            "from": {"userid": env.platform_user_id},
            "msgtype": "text",
            "text": {
                "content": (
                    f"/run {env.project_id} {env.session_id} inspect_project"
                )
            },
        },
    }


def _runner(env, *, session_factory=None):
    return InboxRunner(
        session_factory or env.session_factory,
        env.connector_id,
        BOT_ID,
        settings=SETTINGS,
    )


@pytest.mark.asyncio
async def test_cancel_keeps_inflight_and_second_call_attaches_without_new_thread(
    base_env,
    monkeypatch,
):
    runner = _runner(base_env)
    token = runner.activate_connection(FakeHandle())
    assert runner.submit_frame(token, _frame(base_env, "cancel-attach")).accepted
    entered = threading.Event()
    release = threading.Event()
    lock = threading.Lock()
    calls = 0
    active = 0
    max_active = 0

    def controlled(_item):
        nonlocal calls, active, max_active
        with lock:
            calls += 1
            active += 1
            max_active = max(max_active, active)
        entered.set()
        try:
            assert release.wait(timeout=2.0)
            return InboxWorkerSummary(
                outcome="completed",
                inbound_id=uuid4(),
                result_code="task_created",
                retryable=False,
            )
        finally:
            with lock:
                active -= 1

    monkeypatch.setattr(runner, "_process_item", controlled)
    first = asyncio.create_task(runner.run_once())
    try:
        assert await asyncio.wait_for(
            asyncio.to_thread(entered.wait, 1.0),
            timeout=0.5,
        )
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(first, timeout=0.5)
        assert runner._inflight_task is not None
        assert runner._inflight_task.done() is False
        assert active == 1

        second = asyncio.create_task(runner.run_once())
        await asyncio.sleep(0)
        assert calls == 1
        assert second.done() is False
        release.set()
        result = await asyncio.wait_for(second, timeout=1.0)
    finally:
        release.set()

    assert result.outcome == "completed"
    assert calls == 1
    assert max_active == 1
    assert runner._inflight_task is None
    assert runner._inflight_item is None


@pytest.mark.asyncio
async def test_third_call_collects_completed_task_after_two_waiters_cancel(
    base_env,
    monkeypatch,
):
    runner = _runner(base_env)
    token = runner.activate_connection(FakeHandle())
    assert runner.submit_frame(token, _frame(base_env, "cancel-twice")).accepted
    entered = threading.Event()
    release = threading.Event()
    calls = 0

    def controlled(_item):
        nonlocal calls
        calls += 1
        entered.set()
        assert release.wait(timeout=2.0)
        return InboxWorkerSummary(
            outcome="completed",
            inbound_id=uuid4(),
            result_code="task_created",
            retryable=False,
        )

    monkeypatch.setattr(runner, "_process_item", controlled)
    first = asyncio.create_task(runner.run_once())
    second = None
    try:
        assert await asyncio.wait_for(
            asyncio.to_thread(entered.wait, 1.0),
            timeout=0.5,
        )
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(first, timeout=0.5)

        second = asyncio.create_task(runner.run_once())
        await asyncio.sleep(0)
        second.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(second, timeout=0.5)
        assert runner._inflight_task is not None
        release.set()

        result = await asyncio.wait_for(runner.run_once(), timeout=1.0)
    finally:
        release.set()

    assert result.outcome == "completed"
    assert calls == 1
    assert runner._inflight_task is None


@pytest.mark.asyncio
async def test_retryable_summary_restores_pending_once_for_multiple_waiters(
    base_env,
    monkeypatch,
):
    runner = _runner(base_env)
    token = runner.activate_connection(FakeHandle())
    assert runner.submit_frame(token, _frame(base_env, "retry-once")).accepted
    entered = threading.Event()
    release = threading.Event()
    retry_calls = 0
    retry_summary = InboxWorkerSummary(
        outcome="retryable",
        inbound_id=uuid4(),
        result_code="database_busy",
        retryable=True,
    )

    def retry_worker(_item):
        nonlocal retry_calls
        retry_calls += 1
        entered.set()
        assert release.wait(timeout=2.0)
        return retry_summary

    monkeypatch.setattr(runner, "_process_item", retry_worker)
    first = asyncio.create_task(runner.run_once())
    try:
        assert await asyncio.wait_for(
            asyncio.to_thread(entered.wait, 1.0),
            timeout=0.5,
        )
        second = asyncio.create_task(runner.run_once())
        await asyncio.sleep(0)
        release.set()
        results = await asyncio.wait_for(
            asyncio.gather(first, second),
            timeout=1.0,
        )
    finally:
        release.set()

    assert [item.outcome for item in results] == ["retryable", "retryable"]
    assert retry_calls == 1
    assert runner._pending_item is not None
    assert runner._queue.empty()

    success_calls = 0

    def success_worker(_item):
        nonlocal success_calls
        success_calls += 1
        return InboxWorkerSummary(
            outcome="completed",
            inbound_id=uuid4(),
            result_code="task_created",
            retryable=False,
        )

    monkeypatch.setattr(runner, "_process_item", success_worker)
    completed = await asyncio.wait_for(runner.run_once(), timeout=1.0)
    empty = await asyncio.wait_for(runner.run_once(), timeout=1.0)
    assert completed.outcome == "completed"
    assert empty.outcome == "empty"
    assert success_calls == 1
    assert runner._pending_item is None


@pytest.mark.asyncio
async def test_inflight_message_prevents_consuming_next_queue_item(
    base_env,
    monkeypatch,
):
    runner = _runner(base_env)
    token = runner.activate_connection(FakeHandle())
    assert runner.submit_frame(token, _frame(base_env, "first-item")).accepted
    assert runner.submit_frame(token, _frame(base_env, "second-item")).accepted
    entered = threading.Event()
    release = threading.Event()
    processed_ids = []

    def controlled(item):
        processed_ids.append(item.platform_message_id)
        if len(processed_ids) == 1:
            entered.set()
            assert release.wait(timeout=2.0)
        return InboxWorkerSummary(
            outcome="completed",
            inbound_id=uuid4(),
            result_code="task_created",
            retryable=False,
        )

    monkeypatch.setattr(runner, "_process_item", controlled)
    first = asyncio.create_task(runner.run_once())
    try:
        assert await asyncio.wait_for(
            asyncio.to_thread(entered.wait, 1.0),
            timeout=0.5,
        )
        second_waiter = asyncio.create_task(runner.run_once())
        await asyncio.sleep(0)
        assert processed_ids == ["first-item"]
        assert runner._queue.qsize() == 1
        release.set()
        await asyncio.wait_for(
            asyncio.gather(first, second_waiter),
            timeout=1.0,
        )
        next_result = await asyncio.wait_for(runner.run_once(), timeout=1.0)
    finally:
        release.set()

    assert next_result.outcome == "completed"
    assert processed_ids == ["first-item", "second-item"]


@pytest.mark.asyncio
async def test_real_independent_engines_handle_same_msgid_once(base_env):
    first_engine = _sqlite_engine(base_env.path)
    second_engine = _sqlite_engine(base_env.path)
    first_factory = sessionmaker(bind=first_engine, expire_on_commit=False)
    second_factory = sessionmaker(bind=second_engine, expire_on_commit=False)
    try:
        first_runner = _runner(base_env, session_factory=first_factory)
        second_runner = _runner(base_env, session_factory=second_factory)
        first_token = first_runner.activate_connection(FakeHandle())
        second_token = second_runner.activate_connection(FakeHandle())
        frame = _frame(base_env, "same-real-message")
        assert first_runner.submit_frame(first_token, frame).accepted
        assert second_runner.submit_frame(second_token, frame).accepted

        results = await asyncio.wait_for(
            asyncio.gather(
                first_runner.run_once(),
                second_runner.run_once(),
            ),
            timeout=2.0,
        )
        for runner, result in zip(
            (first_runner, second_runner),
            results,
            strict=True,
        ):
            if result.retryable:
                result = await asyncio.wait_for(
                    runner.run_once(),
                    timeout=1.0,
                )
            assert result.outcome in {
                "completed",
                "duplicate_terminal",
                "duplicate_in_progress",
            }
    finally:
        first_engine.dispose()
        second_engine.dispose()

    assert await asyncio.to_thread(
        lambda: _scalar_count(base_env.session_factory, ChannelInboundMessage)
    ) == 1
    assert await asyncio.to_thread(
        lambda: _scalar_count(base_env.session_factory, Task)
    ) == 1
    assert await asyncio.to_thread(
        lambda: _scalar_count(base_env.session_factory, ChannelTaskLink)
    ) == 1
    assert await asyncio.to_thread(
        lambda: _scalar_count(base_env.session_factory, ChannelOutboxMessage)
    ) == 1


def _scalar_count(session_factory, model):
    with session_factory() as db:
        return db.scalar(select(func.count()).select_from(model))


@pytest.mark.asyncio
async def test_cancel_after_record_commit_keeps_worker_and_recovers(
    base_env,
    monkeypatch,
):
    runner = _runner(base_env)
    token = runner.activate_connection(FakeHandle())
    assert runner.submit_frame(
        token,
        _frame(base_env, "cancel-after-record"),
    ).accepted
    entered = threading.Event()
    release = threading.Event()
    original = ChannelInboxService.process_task_creation
    calls = 0

    def blocking_process(self, connector_id, inbound_id):
        nonlocal calls
        calls += 1
        entered.set()
        assert release.wait(timeout=2.0)
        return original(self, connector_id, inbound_id)

    monkeypatch.setattr(
        ChannelInboxService,
        "process_task_creation",
        blocking_process,
    )
    waiter = asyncio.create_task(runner.run_once())
    try:
        assert await asyncio.wait_for(
            asyncio.to_thread(entered.wait, 1.0),
            timeout=0.5,
        )
        with base_env.session_factory() as db:
            inbound = db.scalar(select(ChannelInboundMessage))
            assert inbound.command_status == "received"
            assert db.scalar(select(func.count()).select_from(Task)) == 0

        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(waiter, timeout=0.5)
        assert runner._inflight_task is not None
        release.set()

        result = await asyncio.wait_for(runner.run_once(), timeout=1.0)
    finally:
        release.set()

    assert result.outcome == "completed"
    assert calls == 1
    assert _scalar_count(base_env.session_factory, Task) == 1
    assert _scalar_count(base_env.session_factory, ChannelOutboxMessage) == 1


@pytest.mark.asyncio
async def test_two_runners_concurrently_recover_one_persisted_message(
    base_env,
    monkeypatch,
):
    with base_env.session_factory() as db:
        recorded = ChannelInboxService(
            db,
            task_service=TaskService(db, SETTINGS),
        ).record_inbound(
            base_env.connector_id,
            base_env.platform_user_id,
            "concurrent-persisted-recovery",
            {
                "name": "run",
                "version": 1,
                "project_id": str(base_env.project_id),
                "session_id": str(base_env.session_id),
                "template_id": "inspect_project",
            },
        )

    barrier = threading.Barrier(2)
    original = ChannelInboxService.next_recoverable_inbound_id

    def synchronized_lookup(
        self,
        connector_id,
        *,
        excluded_ids=frozenset(),
    ):
        result = original(
            self,
            connector_id,
            excluded_ids=excluded_ids,
        )
        barrier.wait(timeout=5.0)
        return result

    monkeypatch.setattr(
        ChannelInboxService,
        "next_recoverable_inbound_id",
        synchronized_lookup,
    )
    first = _runner(base_env)
    second = _runner(base_env)
    results = await asyncio.wait_for(
        asyncio.gather(first.run_once(), second.run_once()),
        timeout=3.0,
    )
    assert any(item.outcome == "completed" for item in results)
    assert all(
        item.outcome in {"completed", "not_claimed", "retryable"}
        for item in results
    )
    with base_env.session_factory() as db:
        inbound = db.get(ChannelInboundMessage, recorded.inbound_id)
        assert inbound.command_status == "completed"
    assert _scalar_count(base_env.session_factory, Task) == 1
    assert _scalar_count(base_env.session_factory, ChannelTaskLink) == 1
    assert _scalar_count(base_env.session_factory, ChannelOutboxMessage) == 1
