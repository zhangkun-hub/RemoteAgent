from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import threading
from uuid import uuid4

from sqlalchemy import create_engine, event, func, select
from sqlalchemy.orm import sessionmaker

from backend.services.conversation_message_service import (
    ConversationMessageService,
)
from backend.services.conversation_service import ConversationService
from backend.services.errors import DomainError
from backend.settings import Settings
from backend.storage.models import (
    Base,
    Conversation,
    ConversationMessage,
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
    path = tmp_path / "conversation-concurrency.db"
    engine = _sqlite_engine(path)
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    with factory() as db:
        user = User(
            username="conversation-user",
            display_name="Conversation User",
            status="active",
        )
        project = Project(
            owner=user,
            name="conversation-project",
            root_path=str(tmp_path / "project"),
            project_type="managed",
            status="active",
        )
        db.add_all([user, project])
        db.flush()
        sessions = [
            SessionRecord(
                user_id=user.id,
                project_id=project.id,
                title=f"Session {index}",
                status="active",
            )
            for index in range(3)
        ]
        db.add_all(sessions)
        db.flush()
        conversations = [
            Conversation(user_id=user.id, title=f"Conversation {index}")
            for index in range(3)
        ]
        db.add_all(conversations)
        db.commit()
        ids = {
            "user_id": user.id,
            "project_id": project.id,
            "session_ids": [item.id for item in sessions],
            "conversation_ids": [item.id for item in conversations],
        }
    return engine, factory, ids


def _thread_factory(path):
    engine = _sqlite_engine(path)
    return engine, sessionmaker(bind=engine, expire_on_commit=False)


def _count(factory, model):
    with factory() as db:
        return db.scalar(select(func.count()).select_from(model))


def test_concurrent_turns_do_not_duplicate_sequence_or_active_turn(tmp_path):
    path = tmp_path / "conversation-sequence.db"
    main_engine = _sqlite_engine(path)
    Base.metadata.create_all(main_engine)
    main_factory = sessionmaker(bind=main_engine, expire_on_commit=False)
    with main_factory() as db:
        user = User(
            username="sequence-user",
            display_name="Sequence User",
            status="active",
        )
        project = Project(
            owner=user,
            name="sequence-project",
            root_path=str(tmp_path / "project"),
            project_type="managed",
            status="active",
        )
        db.add_all([user, project])
        db.flush()
        remote_session = SessionRecord(
            user_id=user.id,
            project_id=project.id,
            status="active",
        )
        conversation = Conversation(user_id=user.id)
        db.add_all([remote_session, conversation])
        db.commit()
        ids = {
            "user_id": user.id,
            "project_id": project.id,
            "session_id": remote_session.id,
            "conversation_id": conversation.id,
        }

    barrier = threading.Barrier(2)

    def submit(index):
        engine, factory = _thread_factory(path)
        try:
            with factory() as db:
                user = db.get(User, ids["user_id"])
                barrier.wait(timeout=5)
                try:
                    result = ConversationMessageService(
                        db,
                        settings=SETTINGS,
                    ).append_user_message(
                        user,
                        ids["conversation_id"],
                        project_id=ids["project_id"],
                        session_id=ids["session_id"],
                        content=f"concurrent turn {index}",
                        client_message_id=f"concurrent-{index}",
                    )
                    return "created" if result.created else "replay"
                except DomainError as exc:
                    return exc.detail
        finally:
            engine.dispose()

    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(submit, range(2)))

        assert sorted(outcomes) == ["conversation_busy", "created"]
        with main_factory() as db:
            messages = list(
                db.scalars(
                    select(ConversationMessage).order_by(
                        ConversationMessage.sequence
                    )
                )
            )
            assert [item.sequence for item in messages] == [1, 2]
            assert db.scalar(select(func.count()).select_from(Task)) == 1
    finally:
        main_engine.dispose()


def test_concurrent_same_client_message_id_creates_one_task(tmp_path):
    path = tmp_path / "conversation-idempotency.db"
    main_engine = _sqlite_engine(path)
    Base.metadata.create_all(main_engine)
    main_factory = sessionmaker(bind=main_engine, expire_on_commit=False)
    with main_factory() as db:
        user = User(
            username="idempotency-user",
            display_name="Idempotency User",
            status="active",
        )
        project = Project(
            owner=user,
            name="idempotency-project",
            root_path=str(tmp_path / "project"),
            project_type="managed",
            status="active",
        )
        db.add_all([user, project])
        db.flush()
        remote_session = SessionRecord(
            user_id=user.id,
            project_id=project.id,
            status="active",
        )
        conversation = Conversation(user_id=user.id)
        db.add_all([remote_session, conversation])
        db.commit()
        ids = {
            "user_id": user.id,
            "project_id": project.id,
            "session_id": remote_session.id,
            "conversation_id": conversation.id,
        }

    barrier = threading.Barrier(2)

    def submit(_index):
        engine, factory = _thread_factory(path)
        try:
            with factory() as db:
                user = db.get(User, ids["user_id"])
                barrier.wait(timeout=5)
                result = ConversationMessageService(
                    db,
                    settings=SETTINGS,
                ).append_user_message(
                    user,
                    ids["conversation_id"],
                    project_id=ids["project_id"],
                    session_id=ids["session_id"],
                    content="same request",
                    client_message_id="same-client-id",
                )
                return result.task_id
        finally:
            engine.dispose()

    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            task_ids = list(pool.map(submit, range(2)))

        assert task_ids[0] == task_ids[1]
        assert _count(main_factory, Task) == 1
        assert _count(main_factory, ConversationMessage) == 2
    finally:
        main_engine.dispose()


def test_concurrent_turns_in_different_conversations_both_succeed(tmp_path):
    main_engine, main_factory, ids = _setup(tmp_path)
    barrier = threading.Barrier(2)

    def submit(index):
        engine, factory = _thread_factory(tmp_path / "conversation-concurrency.db")
        try:
            with factory() as db:
                user = db.get(User, ids["user_id"])
                barrier.wait(timeout=5)
                result = ConversationMessageService(
                    db,
                    settings=SETTINGS,
                ).append_user_message(
                    user,
                    ids["conversation_ids"][index],
                    project_id=ids["project_id"],
                    session_id=ids["session_ids"][index],
                    content=f"independent {index}",
                    client_message_id=f"independent-{index}",
                )
                return result.user_message.sequence
        finally:
            engine.dispose()

    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            sequences = list(pool.map(submit, range(2)))

        assert sequences == [1, 1]
        assert _count(main_factory, Task) == 2
        assert _count(main_factory, ConversationMessage) == 4
    finally:
        main_engine.dispose()


def test_archive_and_append_are_serialized(tmp_path):
    main_engine, main_factory, ids = _setup(tmp_path)
    barrier = threading.Barrier(2)

    def append():
        engine, factory = _thread_factory(tmp_path / "conversation-concurrency.db")
        try:
            with factory() as db:
                user = db.get(User, ids["user_id"])
                barrier.wait(timeout=5)
                try:
                    ConversationMessageService(
                        db,
                        settings=SETTINGS,
                    ).append_user_message(
                        user,
                        ids["conversation_ids"][0],
                        project_id=ids["project_id"],
                        session_id=ids["session_ids"][0],
                        content="race with archive",
                        client_message_id=str(uuid4()),
                    )
                    return "appended"
                except DomainError as exc:
                    return exc.detail
        finally:
            engine.dispose()

    def archive():
        engine, factory = _thread_factory(tmp_path / "conversation-concurrency.db")
        try:
            with factory() as db:
                user = db.get(User, ids["user_id"])
                barrier.wait(timeout=5)
                try:
                    ConversationService(db).archive(
                        user,
                        ids["conversation_ids"][0],
                    )
                    return "archived"
                except DomainError as exc:
                    return exc.detail
        finally:
            engine.dispose()

    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            append_future = pool.submit(append)
            archive_future = pool.submit(archive)
            outcomes = (append_future.result(), archive_future.result())

        with main_factory() as db:
            conversation = db.get(Conversation, ids["conversation_ids"][0])
            task_count = db.scalar(select(func.count()).select_from(Task))
            if outcomes == ("appended", "conversation_busy"):
                assert conversation.status == "active"
                assert task_count == 1
            else:
                assert outcomes == ("conversation_archived", "archived")
                assert conversation.status == "archived"
                assert task_count == 0
    finally:
        main_engine.dispose()


def test_concurrent_projectless_turns_create_one_session_and_workspace(
    tmp_path,
):
    main_engine, main_factory, ids = _setup(tmp_path)
    path = tmp_path / "conversation-concurrency.db"
    settings = Settings(
        app_env="development",
        worker_adapter="codex",
        codex_sandbox="read-only",
        conversation_workspace_root=str(tmp_path / "workspaces"),
    )
    barrier = threading.Barrier(2)

    def submit(index):
        engine, factory = _thread_factory(path)
        try:
            with factory() as db:
                user = db.get(User, ids["user_id"])
                barrier.wait(timeout=5)
                try:
                    result = ConversationMessageService(
                        db,
                        settings=settings,
                    ).append_user_message(
                        user,
                        ids["conversation_ids"][0],
                        content=f"projectless concurrent {index}",
                        client_message_id=f"projectless-{index}",
                    )
                    return "created" if result.created else "replay"
                except DomainError as exc:
                    return exc.detail
        finally:
            engine.dispose()

    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(submit, range(2)))

        assert sorted(outcomes) == ["conversation_busy", "created"]
        with main_factory() as db:
            sessions = list(
                db.scalars(
                    select(SessionRecord).where(
                        SessionRecord.conversation_id
                        == ids["conversation_ids"][0],
                        SessionRecord.project_id.is_(None),
                    )
                )
            )
            assert len(sessions) == 1
            assert sessions[0].status == "active"
            assert sessions[0].workspace_root == str(
                (
                    tmp_path
                    / "workspaces"
                    / str(ids["conversation_ids"][0])
                ).resolve()
            )
            assert db.scalar(select(func.count()).select_from(Task)) == 1
            assert db.scalar(
                select(func.count()).select_from(ConversationMessage)
            ) == 2
    finally:
        main_engine.dispose()
