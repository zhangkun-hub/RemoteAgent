import threading
import time

import pytest
from sqlalchemy import create_engine, event, update
from sqlalchemy.orm import sessionmaker

from backend.services.errors import DomainError
from backend.services.project_service import ProjectService
from backend.services.session_service import SessionService
from backend.services.task_service import TaskService
from backend.storage.models import Base, Project, SessionRecord, Task, User


@pytest.mark.parametrize(
    ("status", "blocked"),
    [
        ("pending_approval", True),
        ("queued", True),
        ("running", True),
        ("unknown_future_state", True),
        ("succeeded", False),
        ("failed", False),
        ("cancelled", False),
        ("timed_out", False),
        ("interrupted", False),
    ],
)
def test_archive_uses_terminal_state_allowlist(
    db,
    user,
    settings,
    status,
    blocked,
):
    project = ProjectService(db, settings).create(
        user,
        name=f"Archive-{status}",
        project_type="managed",
        root_path=None,
        description=None,
    )
    session = SessionService(db, settings).create(
        user,
        project_id=project.id,
        title="session",
    )
    db.add(
        Task(
            session_id=session.id,
            project_id=project.id,
            user_id=user.id,
            task_type="agent_task",
            description="lifecycle",
            status=status,
            policy_decision_required=True,
        )
    )
    db.commit()
    if blocked:
        with pytest.raises(DomainError) as error:
            ProjectService(db, settings).deactivate(user, project.id)
        assert error.value.detail == "Project has non-terminal tasks"
    else:
        assert ProjectService(db, settings).deactivate(
            user,
            project.id,
        ).status == "archived"


def _file_engine(tmp_path):
    engine = create_engine(
        f"sqlite:///{(tmp_path / 'archive-concurrency.db').as_posix()}",
        connect_args={"check_same_thread": False, "timeout": 5},
    )

    @event.listens_for(engine, "connect")
    def pragmas(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("PRAGMA busy_timeout=5000")

    Base.metadata.create_all(engine)
    return engine


def test_real_sqlite_task_first_blocks_archive(tmp_path, settings, project_roots):
    engine = _file_engine(tmp_path)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    with factory() as seed:
        owner = User(username="owner", display_name="Owner", status="active")
        seed.add(owner)
        seed.commit()
        project = ProjectService(seed, settings).create(
            owner,
            name="TaskFirst",
            project_type="managed",
            root_path=None,
            description=None,
        )
        session = SessionService(seed, settings).create(
            owner,
            project_id=project.id,
            title="task-session",
        )
        owner_id, project_id, session_id = owner.id, project.id, session.id

    archive_result = {}
    started = threading.Event()

    def archive():
        with factory() as db:
            owner = db.get(User, owner_id)
            started.set()
            try:
                ProjectService(db, settings).deactivate(owner, project_id)
            except Exception as exc:  # captured for assertion
                archive_result["error"] = exc

    with factory() as first:
        owner = first.get(User, owner_id)
        first.execute(
            update(Project)
            .where(Project.id == project_id)
            .values(updated_at=Project.updated_at)
        )
        thread = threading.Thread(target=archive)
        thread.start()
        assert started.wait(2)
        time.sleep(0.1)
        TaskService(first, settings).create(
            owner,
            project_id=project_id,
            session_id=session_id,
            agent_type="codex",
            task_type="agent_task",
            description="first writer wins",
            priority=5,
            timeout_seconds=60,
        )
        first.commit()
    thread.join(5)
    assert not thread.is_alive()
    assert isinstance(archive_result.get("error"), DomainError)
    assert archive_result["error"].detail == "Project has non-terminal tasks"
    engine.dispose()


def test_real_sqlite_archive_first_rejects_new_task(tmp_path, settings):
    engine = _file_engine(tmp_path)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    with factory() as seed:
        owner = User(username="owner2", display_name="Owner", status="active")
        seed.add(owner)
        seed.commit()
        project = ProjectService(seed, settings).create(
            owner,
            name="ArchiveFirst",
            project_type="managed",
            root_path=None,
            description=None,
        )
        session = SessionService(seed, settings).create(
            owner,
            project_id=project.id,
            title="task-session",
        )
        owner_id, project_id, session_id = owner.id, project.id, session.id

    task_result = {}
    task_started = threading.Event()

    def create_task():
        with factory() as db:
            owner = db.get(User, owner_id)
            task_started.set()
            try:
                TaskService(db, settings).create(
                    owner,
                    project_id=project_id,
                    session_id=session_id,
                    agent_type="codex",
                    task_type="agent_task",
                    description="must wait",
                    priority=5,
                    timeout_seconds=60,
                )
            except Exception as exc:
                task_result["error"] = exc

    with factory() as archive_db:
        owner = archive_db.get(User, owner_id)
        paused = threading.Event()
        release = threading.Event()

        def pause_before_commit(_session):
            paused.set()
            assert release.wait(5)

        event.listen(archive_db, "before_commit", pause_before_commit)
        result = {}

        def archive():
            result["project"] = ProjectService(
                archive_db,
                settings,
            ).deactivate(owner, project_id)

        archive_thread = threading.Thread(target=archive)
        archive_thread.start()
        assert paused.wait(2)
        task_thread = threading.Thread(target=create_task)
        task_thread.start()
        assert task_started.wait(2)
        time.sleep(0.1)
        release.set()
        archive_thread.join(5)
        assert not archive_thread.is_alive()
        event.remove(archive_db, "before_commit", pause_before_commit)
    task_thread.join(5)
    assert not task_thread.is_alive()
    assert result["project"].status == "archived"
    assert isinstance(task_result.get("error"), DomainError)
    assert task_result["error"].detail == "Project is inactive"
    engine.dispose()
