from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import threading
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, event, func, select
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import sessionmaker

from backend.services.channel_inbox_service import (
    ChannelInboxService,
    ChannelTaskTemplate,
)
from backend.services.errors import DomainError
from backend.services.task_service import TaskService
from backend.settings import Settings
from backend.storage.models import (
    Base,
    ChannelConnector,
    ChannelIdentity,
    ChannelInboundMessage,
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
TEMPLATES = {
    "fixed-template": ChannelTaskTemplate(
        template_id="fixed-template",
        agent_type="codex",
        task_type="agent_task",
        description="Inspect the project using the fixed concurrency template.",
        priority=5,
        timeout_seconds=60,
    )
}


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
    path = tmp_path / "channel-inbox-concurrency.db"
    engine = _sqlite_engine(path)
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    ids = {}
    with factory() as db:
        user = User(
            username="concurrency-user",
            display_name="Concurrency User",
            status="active",
        )
        project = Project(
            owner=user,
            name="concurrency-project",
            root_path=str(tmp_path / "project"),
            project_type="managed",
            status="active",
        )
        remote_session = SessionRecord(
            user=user,
            project=project,
            title="concurrency-session",
            status="active",
        )
        connector = ChannelConnector(
            channel_type="wecom",
            enabled=True,
            bot_id="concurrency-bot",
            secret_target=f"RemoteAgent/Channels/WeCom/{uuid4()}",
        )
        db.add_all([user, project, remote_session, connector])
        db.flush()
        identity = ChannelIdentity(
            connector_id=connector.id,
            platform_user_id="concurrency-platform-user",
            user_id=user.id,
        )
        db.add(identity)
        db.commit()
        ids = {
            "user_id": user.id,
            "project_id": project.id,
            "session_id": remote_session.id,
            "connector_id": connector.id,
            "identity_id": identity.id,
            "platform_user_id": identity.platform_user_id,
        }
    return path, engine, factory, ids


def _command(ids):
    return {
        "name": "run",
        "version": 1,
        "project_id": str(ids["project_id"]),
        "session_id": str(ids["session_id"]),
        "template_id": "fixed-template",
    }


def _service(session):
    return ChannelInboxService(
        session,
        task_service=TaskService(session, SETTINGS),
        templates=TEMPLATES,
    )


def _count(factory, model):
    with factory() as db:
        return db.scalar(select(func.count()).select_from(model))


def test_two_independent_sessions_claim_one_inbound_only_once(tmp_path):
    path, engine, factory, ids = _setup(tmp_path)
    try:
        with factory() as db:
            recorded = _service(db).record_inbound(
                ids["connector_id"],
                ids["platform_user_id"],
                "concurrent-task-message",
                _command(ids),
            )
        barrier = threading.Barrier(2)

        def process_once():
            thread_engine = _sqlite_engine(path)
            thread_factory = sessionmaker(
                bind=thread_engine,
                expire_on_commit=False,
            )
            try:
                with thread_factory() as db:
                    barrier.wait(timeout=5)
                    try:
                        result = _service(db).process_task_creation(
                            ids["connector_id"],
                            recorded.inbound_id,
                        )
                        return result.outcome
                    except DomainError as exc:
                        if exc.status_code == 409:
                            return "retryable_busy"
                        raise
            finally:
                thread_engine.dispose()

        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(lambda _item: process_once(), range(2)))

        assert outcomes.count("completed") == 1
        assert set(outcomes) <= {"completed", "not_claimed", "retryable_busy"}
        with factory() as db:
            inbound = db.get(ChannelInboundMessage, recorded.inbound_id)
            assert inbound.command_status == "completed"
            assert db.scalar(select(func.count()).select_from(Task)) == 1
            assert db.scalar(select(func.count()).select_from(ChannelTaskLink)) == 1
            task = db.scalar(select(Task))
            link = db.scalar(select(ChannelTaskLink))
            assert task.user_id == ids["user_id"]
            assert link.task_id == task.id
            assert link.origin_inbound_message_id == recorded.inbound_id
    finally:
        engine.dispose()


def test_two_independent_sessions_record_same_message_id_once(tmp_path):
    path, engine, factory, ids = _setup(tmp_path)
    try:
        barrier = threading.Barrier(2)

        def record_once():
            thread_engine = _sqlite_engine(path)
            thread_factory = sessionmaker(
                bind=thread_engine,
                expire_on_commit=False,
            )
            try:
                with thread_factory() as db:
                    barrier.wait(timeout=5)
                    result = _service(db).record_inbound(
                        ids["connector_id"],
                        ids["platform_user_id"],
                        "concurrent-record-message",
                        _command(ids),
                    )
                    return result.outcome
            finally:
                thread_engine.dispose()

        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(lambda _item: record_once(), range(2)))

        assert sorted(outcomes) == ["created", "duplicate"]
        assert _count(factory, ChannelInboundMessage) == 1
    finally:
        engine.dispose()


def test_busy_claim_rolls_back_to_received_and_can_be_retried(tmp_path):
    path, engine, factory, ids = _setup(tmp_path)
    blocker = _sqlite_engine(path)
    worker = _sqlite_engine(path, busy_timeout_ms=50)
    try:
        with factory() as db:
            recorded = _service(db).record_inbound(
                ids["connector_id"],
                ids["platform_user_id"],
                "busy-message",
                _command(ids),
            )

        with blocker.connect() as connection:
            connection.exec_driver_sql("BEGIN IMMEDIATE")
            try:
                with sessionmaker(bind=worker, expire_on_commit=False)() as db:
                    with pytest.raises(DomainError) as error:
                        _service(db).process_task_creation(
                            ids["connector_id"],
                            recorded.inbound_id,
                        )
                    assert error.value.status_code == 409
                    causes = []
                    cause = error.value.__cause__
                    while cause is not None:
                        causes.append(cause)
                        cause = cause.__cause__
                    assert any(isinstance(item, OperationalError) for item in causes)
            finally:
                connection.rollback()

        with factory() as db:
            inbound = db.get(ChannelInboundMessage, recorded.inbound_id)
            assert inbound.command_status == "received"
            assert inbound.result_code is None
            assert db.scalar(select(func.count()).select_from(Task)) == 0
            assert db.scalar(select(func.count()).select_from(ChannelTaskLink)) == 0

            retried = _service(db).process_task_creation(
                ids["connector_id"],
                recorded.inbound_id,
            )
            assert retried.outcome == "completed"
            assert db.get(ChannelInboundMessage, recorded.inbound_id).command_status == "completed"
    finally:
        worker.dispose()
        blocker.dispose()
        engine.dispose()
