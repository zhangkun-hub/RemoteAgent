from backend.services.errors import DomainError
from backend.services.session_service import SessionService


def test_create_update_close_session_and_keep_history(db, user, project, other_user):
    service = SessionService(db)
    item = service.create(user, project_id=project.id, title="Initial")
    assert (
        service.patch(user, item.id, changes={"title": "Updated"}).title
        == "Updated"
    )
    assert service.close(user, item.id).status == "closed"
    assert service.get(user, item.id).status == "closed"
    try:
        service.get(other_user, item.id)
    except DomainError as error:
        assert error.status_code == 404
    else:
        raise AssertionError("Another user accessed a session")


def test_inactive_project_cannot_create_session(db, user, project):
    project.status = "archived"
    db.commit()
    try:
        SessionService(db).create(user, project_id=project.id, title=None)
    except DomainError as error:
        assert error.status_code == 409
    else:
        raise AssertionError("Session created for inactive project")


def test_codex_and_claude_native_sessions_are_separate(db, user, project, remote_session, tmp_path):
    service = SessionService(db)
    codex = service.create_agent_session(user, remote_session.id, agent_type="codex", working_directory=str(project.root_path), native_session_id="codex-thread")
    claude = service.create_agent_session(user, remote_session.id, agent_type="claude_code", working_directory=str(project.root_path), native_session_id="claude-session")
    assert {x.agent_type for x in service.list_agent_sessions(user, remote_session.id)} == {"codex", "claude_code"}
    updated = service.patch_agent_session(user, remote_session.id, codex.id, native_session_id="codex-resumed", status="active")
    assert updated.native_session_id == "codex-resumed"
    assert claude.native_session_id == "claude-session"


def test_agent_workdir_must_be_under_project(db, user, project, remote_session, tmp_path):
    outside = tmp_path / "outside"
    outside.mkdir()
    try:
        SessionService(db).create_agent_session(user, remote_session.id, agent_type="codex", working_directory=str(outside), native_session_id=None)
    except DomainError as error:
        assert error.status_code == 403
    else:
        raise AssertionError("Outside working directory accepted")


def test_closed_session_cannot_link_new_agent_session(db, user, project, remote_session):
    service = SessionService(db)
    service.close(user, remote_session.id)
    try:
        service.create_agent_session(user, remote_session.id, agent_type="codex", working_directory=project.root_path, native_session_id=None)
    except DomainError as error:
        assert error.status_code == 409
    else:
        raise AssertionError("Agent session linked to closed session")
