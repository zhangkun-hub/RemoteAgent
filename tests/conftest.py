from collections.abc import Generator

import pytest
from sqlalchemy import create_engine, event
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from backend.settings import Settings
from backend.storage.models import Base, Project, User
from backend.storage.models.base import utc_now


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
