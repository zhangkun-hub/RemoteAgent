from collections.abc import Generator
import logging
import os
import tempfile
from pathlib import Path

import pytest
from sqlalchemy import create_engine, event
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from backend.logging_config import DEFAULT_LOG_PATH
from backend.settings import Settings, get_settings
from backend.storage.models import Base, Project, User
from backend.storage.models.base import utc_now


_MISSING = object()


def pytest_configure(config: pytest.Config) -> None:
    production_log_path = DEFAULT_LOG_PATH.resolve()
    for handler in logging.getLogger().handlers:
        if not isinstance(handler, logging.FileHandler):
            continue
        try:
            handler_path = Path(handler.baseFilename).resolve()
        except (OSError, ValueError):
            continue
        if handler_path == production_log_path:
            raise pytest.UsageError(
                "Root logger already targets the production log before "
                "RemoteAgent test logging isolation is initialized."
            )

    test_log_dir = Path(tempfile.mkdtemp(prefix="RemoteAgent-pytest-"))
    log_template = test_log_dir / "remote_agent-{pid}.log"
    config._remoteagent_original_log_file = os.environ.get(
        "REMOTE_AGENT_LOG_FILE",
        _MISSING,
    )
    config._remoteagent_test_log_dir = test_log_dir
    os.environ["REMOTE_AGENT_LOG_FILE"] = str(log_template)
    get_settings.cache_clear()


def pytest_unconfigure(config: pytest.Config) -> None:
    original_log_file = getattr(
        config,
        "_remoteagent_original_log_file",
        _MISSING,
    )
    if original_log_file is _MISSING:
        os.environ.pop("REMOTE_AGENT_LOG_FILE", None)
    else:
        os.environ["REMOTE_AGENT_LOG_FILE"] = original_log_file
    get_settings.cache_clear()


@pytest.fixture
def engine():
    engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)

    @event.listens_for(engine, "connect")
    def sqlite_pragmas(connection, _record):
        cursor = connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.execute("PRAGMA busy_timeout=5000")
        cursor.close()

    Base.metadata.create_all(engine)
    yield engine
    Base.metadata.drop_all(engine)
    engine.dispose()


@pytest.fixture
def db(engine) -> Generator[Session, None, None]:
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    session = factory()
    yield session
    session.rollback()
    session.close()


@pytest.fixture
def user(db):
    item = User(username="alice", display_name="Alice", status="active")
    db.add(item)
    db.commit()
    return item


@pytest.fixture
def other_user(db):
    item = User(username="bob", display_name="Bob", status="active")
    db.add(item)
    db.commit()
    return item


@pytest.fixture
def project_roots(tmp_path):
    allow = tmp_path / "allowed"
    allow.mkdir()
    existing = allow / "research"
    existing.mkdir()
    managed = tmp_path / "managed"
    managed.mkdir()
    return allow, existing, managed


@pytest.fixture
def settings(project_roots):
    allow, _existing, managed = project_roots
    return Settings(allowed_project_roots=[str(allow)], managed_projects_root=str(managed))


@pytest.fixture
def project(db, user, settings, project_roots):
    from backend.services.project_service import ProjectService
    _allow, existing, _managed = project_roots
    return ProjectService(db, settings).create(user, name="Research", project_type="existing", root_path=str(existing), description=None)


@pytest.fixture
def remote_session(db, user, project):
    from backend.services.session_service import SessionService
    return SessionService(db).create(user, project_id=project.id, title="Work")
