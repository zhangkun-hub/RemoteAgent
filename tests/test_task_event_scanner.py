from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
import threading
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, event, func, select
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import sessionmaker

from backend.channels.task_event_scanner import ChannelTaskEventScanner
from backend.services.channel_outbox_service import (
    TASK_EVENT_NOTIFICATION_TYPES,
    ChannelOutboxService,
)
from backend.services.errors import DomainError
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
    TaskEvent,
    User,
)


ALLOWED_EVENTS = [
    "task.started",
    "task.succeeded",
    "task.failed",
    "task.cancelled",
    "task.timed_out",
    "task.interrupted",
]
EXCLUDED_EVENTS = [
    "task.created",
    "task.policy_decision",
    "task.approval_requested",
    "task.queued",
    "task.execution_result",
    "task.validation_report",
    "agent.output",
    "task.progress",
    "task.error",
]
NOW = datetime(2026, 12, 20, 16, 0, tzinfo=UTC)


def _sqlite_engine(path: Path, *, busy_timeout_ms: int = 5000):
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


def _setup(tmp_path):
    path = tmp_path / "task-event-scanner.db"
    engine = _sqlite_engine(path)
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    with factory() as db:
        user = User(
            username=f"scanner-user-{uuid4().hex[:8]}",
            display_name="Scanner User",
            status="active",
        )
        project = Project(
            owner=user,
            name=f"scanner-project-{uuid4().hex[:8]}",
            root_path=str(tmp_path / f"project-{uuid4().hex}"),
            project_type="managed",
            status="active",
        )
        remote_session = SessionRecord(
            user=user,
            project=project,
            title="scanner",
            status="active",
        )
        connector = ChannelConnector(
            channel_type="wecom",
            enabled=True,
            bot_id=f"scanner-bot-{uuid4()}",
            secret_target=f"RemoteAgent/Channels/WeCom/{uuid4()}",
        )
        db.add_all([user, project, remote_session, connector])
        db.flush()
        identity = ChannelIdentity(
            connector_id=connector.id,
            platform_user_id=f"scanner-platform-{uuid4().hex[:8]}",
            user_id=user.id,
        )
        db.add(identity)
        db.flush()
        task = Task(
            session_id=remote_session.id,
            project_id=project.id,
            user_id=user.id,
            agent_type="codex",
            task_type="agent_task",
            description="scanner task",
            status="pending_approval",
            priority=5,
        )
        db.add(task)
        db.flush()
        inbound = ChannelInboundMessage(
            connector_id=connector.id,
            identity_id=identity.id,
            platform_message_id=f"scanner-message-{uuid4()}",
            command_status="completed",
            result_code="task_created",
        )
        db.add(inbound)
        db.flush()
        link = ChannelTaskLink(
            task_id=task.id,
            connector_id=connector.id,
            identity_id=identity.id,
            origin_inbound_message_id=inbound.id,
        )
        db.add(link)
        db.flush()
        allowed = []
        for sequence, event_type in enumerate(ALLOWED_EVENTS, start=1):
            item = TaskEvent(
                task_id=task.id,
                sequence=sequence,
                event_type=event_type,
                content="SECRET_EVENT_CONTENT_MUST_NOT_COPY",
                metadata_json={"SECRET_RAW_OUTPUT": "must not copy"},
                created_at=NOW + timedelta(seconds=sequence),
            )
            db.add(item)
            allowed.append(item)
        excluded = []
        for offset, event_type in enumerate(EXCLUDED_EVENTS, start=20):
            item = TaskEvent(
                task_id=task.id,
                sequence=offset,
                event_type=event_type,
                content="SECRET_EXCLUDED_CONTENT",
                metadata_json={"raw": "SECRET_EXCLUDED_METADATA"},
                created_at=NOW + timedelta(seconds=offset),
            )
            db.add(item)
            excluded.append(item)
        db.commit()
        ids = {
            "user_id": user.id,
            "project_id": project.id,
            "session_id": remote_session.id,
            "connector_id": connector.id,
            "identity_id": identity.id,
            "task_id": task.id,
            "allowed_ids": [item.id for item in allowed],
            "excluded_ids": [item.id for item in excluded],
        }
    return path, engine, factory, ids


def _count(factory, model):
    with factory() as db:
        return db.scalar(select(func.count()).select_from(model))


def test_scanner_enqueues_only_six_whitelisted_linked_events_without_copying_content(
    tmp_path,
):
    _path, engine, factory, ids = _setup(tmp_path)
    try:
        result = ChannelTaskEventScanner(
            factory,
            ids["connector_id"],
        ).scan_once()
        assert result.scanned_count == 6
        assert result.created_count == 6
        assert result.duplicate_count == 0
        with factory() as db:
            notices = list(
                db.scalars(
                    select(ChannelOutboxMessage).order_by(
                        ChannelOutboxMessage.created_at
                    )
                )
            )
            assert len(notices) == 6
            assert {item.message_kind for item in notices} == {
                "task_started",
                "task_succeeded",
                "task_failed",
                "task_cancelled",
                "task_timed_out",
                "task_interrupted",
            }
            assert {item.source_task_event_id for item in notices} == set(
                ids["allowed_ids"]
            )
            assert all(
                item.source_inbound_message_id is None
                and item.connector_id == ids["connector_id"]
                and item.identity_id == ids["identity_id"]
                and item.task_id == ids["task_id"]
                and item.status == "pending"
                and item.attempt_count == 0
                for item in notices
            )
            serialized = "\n".join(item.payload_summary for item in notices)
            assert "SECRET_EVENT_CONTENT" not in serialized
            assert "SECRET_RAW_OUTPUT" not in serialized

        second = ChannelTaskEventScanner(factory, ids["connector_id"]).scan_once()
        assert second.scanned_count == 0
        assert second.created_count == 0
        assert _count(factory, ChannelOutboxMessage) == 6
    finally:
        engine.dispose()


def test_scanner_skips_unlinked_events_and_is_connector_scoped(tmp_path):
    _path, engine, factory, ids = _setup(tmp_path)
    try:
        with factory() as db:
            unlinked_task = Task(
                session_id=ids["session_id"],
                project_id=ids["project_id"],
                user_id=ids["user_id"],
                agent_type="codex",
                task_type="agent_task",
                description="web task",
                status="queued",
                priority=5,
            )
            db.add(unlinked_task)
            db.flush()
            db.add(
                TaskEvent(
                    task_id=unlinked_task.id,
                    sequence=1,
                    event_type="task.started",
                    created_at=NOW,
                )
            )

            second_connector = ChannelConnector(
                channel_type="wecom",
                enabled=True,
                bot_id=f"scanner-second-bot-{uuid4()}",
                secret_target=f"RemoteAgent/Channels/WeCom/{uuid4()}",
            )
            db.add(second_connector)
            db.flush()
            second_identity = ChannelIdentity(
                connector_id=second_connector.id,
                platform_user_id=f"scanner-second-{uuid4().hex[:8]}",
                user_id=ids["user_id"],
            )
            db.add(second_identity)
            db.flush()
            second_task = Task(
                session_id=ids["session_id"],
                project_id=ids["project_id"],
                user_id=ids["user_id"],
                agent_type="codex",
                task_type="agent_task",
                description="second task",
                status="queued",
                priority=5,
            )
            db.add(second_task)
            db.flush()
            second_inbound = ChannelInboundMessage(
                connector_id=second_connector.id,
                identity_id=second_identity.id,
                platform_message_id=f"second-message-{uuid4()}",
                command_status="completed",
                result_code="task_created",
            )
            db.add(second_inbound)
            db.flush()
            db.add(
                ChannelTaskLink(
                    task_id=second_task.id,
                    connector_id=second_connector.id,
                    identity_id=second_identity.id,
                    origin_inbound_message_id=second_inbound.id,
                )
            )
            db.flush()
            db.add(
                TaskEvent(
                    task_id=second_task.id,
                    sequence=1,
                    event_type="task.started",
                    created_at=NOW,
                )
            )
            db.commit()
            second_connector_id = second_connector.id

        first_result = ChannelTaskEventScanner(
            factory,
            ids["connector_id"],
        ).scan_once()
        assert first_result.created_count == 6
        second_result = ChannelTaskEventScanner(
            factory,
            second_connector_id,
        ).scan_once()
        assert second_result.created_count == 1
        assert _count(factory, ChannelOutboxMessage) == 7
    finally:
        engine.dispose()


def test_batch_size_and_ordering_are_bounded(tmp_path):
    _path, engine, factory, ids = _setup(tmp_path)
    try:
        scanner = ChannelTaskEventScanner(
            factory,
            ids["connector_id"],
            batch_size=2,
        )
        counts = []
        for _ in range(4):
            result = scanner.scan_once()
            counts.append((result.scanned_count, result.created_count))
        assert counts == [(2, 2), (2, 2), (2, 2), (0, 0)]
        with factory() as db:
            notices = list(
                db.scalars(
                    select(ChannelOutboxMessage).order_by(
                        ChannelOutboxMessage.created_at
                    )
                )
            )
            assert [item.payload_summary for item in notices] == [
                f"任务已开始运行。Task ID: {ids['task_id']}",
                f"任务已成功完成。Task ID: {ids['task_id']}",
                f"任务执行失败。Task ID: {ids['task_id']}",
                f"任务已取消。Task ID: {ids['task_id']}",
                f"任务已超时。Task ID: {ids['task_id']}",
                f"任务已中断。Task ID: {ids['task_id']}",
            ]
    finally:
        engine.dispose()


@pytest.mark.parametrize("batch_size", [0, -1, 1001, True])
def test_invalid_batch_size_is_rejected(batch_size):
    with pytest.raises(ValueError, match="batch size"):
        ChannelTaskEventScanner(
            sessionmaker(),
            uuid4(),
            batch_size=batch_size,
        )


def test_two_scanners_on_independent_connections_do_not_duplicate_outbox(tmp_path):
    path, engine, factory, ids = _setup(tmp_path)
    barrier = threading.Barrier(2)
    try:
        def scan():
            thread_engine = _sqlite_engine(path)
            thread_factory = sessionmaker(
                bind=thread_engine,
                expire_on_commit=False,
            )
            try:
                barrier.wait(timeout=5)
                return ChannelTaskEventScanner(
                    thread_factory,
                    ids["connector_id"],
                ).scan_once()
            finally:
                thread_engine.dispose()

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(lambda _item: scan(), range(2)))
        assert sum(item.created_count for item in results) == 6
        assert sum(item.scanned_count for item in results) >= 6
        assert _count(factory, ChannelOutboxMessage) == 6
    finally:
        engine.dispose()


def test_busy_scan_rolls_back_and_can_retry(tmp_path):
    path, engine, factory, ids = _setup(tmp_path)
    blocker = _sqlite_engine(path)
    worker = _sqlite_engine(path, busy_timeout_ms=50)
    try:
        with blocker.connect() as connection:
            connection.exec_driver_sql("BEGIN IMMEDIATE")
            try:
                with pytest.raises(DomainError) as error:
                    # Scanner owns a new Session; use a factory with the short
                    # busy timeout while the other transaction holds the lock.
                    scanner = ChannelTaskEventScanner(
                        sessionmaker(bind=worker, expire_on_commit=False),
                        ids["connector_id"],
                    )
                    scanner.scan_once()
                assert error.value.status_code == 409
                causes = []
                cause = error.value.__cause__
                while cause is not None:
                    causes.append(cause)
                    cause = cause.__cause__
                assert any(isinstance(item, OperationalError) for item in causes)
            finally:
                connection.rollback()
        assert _count(factory, ChannelOutboxMessage) == 0
        result = ChannelTaskEventScanner(factory, ids["connector_id"]).scan_once()
        assert result.created_count == 6
    finally:
        worker.dispose()
        blocker.dispose()
        engine.dispose()


def test_transaction_failure_rolls_back_batch_and_next_scan_recovers(
    tmp_path, monkeypatch
):
    _path, engine, factory, ids = _setup(tmp_path)
    original = ChannelOutboxService.enqueue_task_event_notification
    calls = 0

    def fail_second(self, event_id):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RuntimeError("simulated scanner transaction failure")
        return original(self, event_id)

    try:
        monkeypatch.setattr(
            ChannelOutboxService,
            "enqueue_task_event_notification",
            fail_second,
        )
        with pytest.raises(RuntimeError, match="transaction failure"):
            ChannelTaskEventScanner(factory, ids["connector_id"]).scan_once()
        assert _count(factory, ChannelOutboxMessage) == 0

        monkeypatch.undo()
        result = ChannelTaskEventScanner(factory, ids["connector_id"]).scan_once()
        assert result.created_count == 6
        assert _count(factory, ChannelOutboxMessage) == 6
    finally:
        engine.dispose()
