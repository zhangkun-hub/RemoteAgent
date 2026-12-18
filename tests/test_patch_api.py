import asyncio

import pytest
from httpx import ASGITransport, AsyncClient

from backend.api import csrf as csrf_module
from backend.api import dependencies
from backend.main import app
from backend.services.auth_service import AuthService
from backend.services.errors import DomainError
from backend.services.project_service import ProjectService
from backend.services.session_service import SessionService
from backend.settings import Settings
from backend.storage.database import get_db
from backend.storage.models import (
    AgentSession,
    Project,
    SessionRecord,
    User,
)
from backend.storage.models.user import Role


def make_settings():
    return Settings(
        app_env="development",
        development_auth_enabled=False,
        auth_cookie_secure=False,
        auth_cookie_samesite="lax",
        auth_session_ttl_hours=12.0,
        auth_session_idle_timeout_minutes=60.0,
        auth_last_seen_update_seconds=300.0,
    )


def patch_settings(monkeypatch, settings):
    monkeypatch.setattr(dependencies, "get_settings", lambda: settings)
    monkeypatch.setattr(csrf_module, "get_settings", lambda: settings)


def use_db(db):
    def override_db():
        try:
            yield db
            db.commit()
        except Exception:
            db.rollback()
            raise

    app.dependency_overrides[get_db] = override_db


def create_login(db, user, settings):
    token, auth_session = AuthService(db, settings).create_session(user)
    db.commit()
    return token, auth_session.csrf_token


def headers(token=None, csrf=None, **extra):
    values = dict(extra)
    if token is not None:
        values["Cookie"] = f"remoteagent_session={token}"
    if csrf is not None:
        values["X-CSRF-Token"] = csrf
    return values


def make_resources(db, owner, label):
    project = Project(
        owner_id=owner.id,
        name=f"{label} project",
        description=f"{label} description",
        root_path=f"D:/RemoteAgent/tests/{label}",
        project_type="mapped",
        status="active",
    )
    remote_session = SessionRecord(
        user_id=owner.id,
        project=project,
        title=f"{label} title",
        status="active",
    )
    agent_session = AgentSession(
        session=remote_session,
        agent_type="codex",
        native_session_id=f"{label}-native",
        working_directory=project.root_path,
        status="active",
    )
    db.add_all([project, remote_session, agent_session])
    db.commit()
    return project, remote_session, agent_session


def test_project_patch_supports_partial_update_and_explicit_clear(
    db, user, monkeypatch
):
    settings = make_settings()
    patch_settings(monkeypatch, settings)
    project, _session, _agent = make_resources(db, user, "project-patch")
    token, csrf = create_login(db, user, settings)
    use_db(db)

    try:
        async def scenario():
            async with AsyncClient(
                transport=ASGITransport(app=app), base_url="http://test"
            ) as client:
                auth = headers(token, csrf)
                original_name = project.name
                original_root = project.root_path
                original_status = project.status
                original_owner = project.owner_id

                description_only = await client.patch(
                    f"/api/projects/{project.id}",
                    json={"description": "updated description"},
                    headers=auth,
                )
                assert description_only.status_code == 200
                assert description_only.json()["description"] == "updated description"
                assert description_only.json()["name"] == original_name

                name_only = await client.patch(
                    f"/api/projects/{project.id}",
                    json={"name": "renamed project"},
                    headers=auth,
                )
                assert name_only.status_code == 200
                assert name_only.json()["name"] == "renamed project"
                assert name_only.json()["description"] == "updated description"

                cleared = await client.patch(
                    f"/api/projects/{project.id}",
                    json={"description": None},
                    headers=auth,
                )
                assert cleared.status_code == 200
                assert cleared.json()["description"] is None
                assert cleared.json()["name"] == "renamed project"
                assert cleared.json()["root_path"] == original_root
                assert cleared.json()["status"] == original_status
                assert cleared.json()["owner_id"] == str(original_owner)

                null_name = await client.patch(
                    f"/api/projects/{project.id}",
                    json={"name": None},
                    headers=auth,
                )
                assert null_name.status_code == 422
                empty = await client.patch(
                    f"/api/projects/{project.id}", json={}, headers=auth
                )
                assert empty.status_code == 422
                unknown = await client.patch(
                    f"/api/projects/{project.id}",
                    json={"owner_id": user.id.hex},
                    headers=auth,
                )
                assert unknown.status_code == 422
                wrong_field = await client.patch(
                    f"/api/projects/{project.id}",
                    json={"display_name": "not a project field"},
                    headers=auth,
                )
                assert wrong_field.status_code == 422

        asyncio.run(scenario())
    finally:
        app.dependency_overrides.clear()

    db.refresh(project)
    assert project.name == "renamed project"
    assert project.description is None


def test_session_patch_supports_partial_update_and_explicit_clear(
    db, user, monkeypatch
):
    settings = make_settings()
    patch_settings(monkeypatch, settings)
    _project, remote_session, _agent = make_resources(db, user, "session-patch")
    token, csrf = create_login(db, user, settings)
    use_db(db)

    try:
        async def scenario():
            async with AsyncClient(
                transport=ASGITransport(app=app), base_url="http://test"
            ) as client:
                auth = headers(token, csrf)
                original_status = remote_session.status
                original_project = remote_session.project_id
                original_owner = remote_session.user_id

                changed = await client.patch(
                    f"/api/sessions/{remote_session.id}",
                    json={"title": "updated title"},
                    headers=auth,
                )
                assert changed.status_code == 200
                assert changed.json()["title"] == "updated title"
                assert changed.json()["status"] == original_status
                assert changed.json()["project_id"] == str(original_project)
                assert changed.json()["user_id"] == str(original_owner)

                cleared = await client.patch(
                    f"/api/sessions/{remote_session.id}",
                    json={"title": None},
                    headers=auth,
                )
                assert cleared.status_code == 200
                assert cleared.json()["title"] is None
                assert cleared.json()["status"] == original_status

                assert (
                    await client.patch(
                        f"/api/sessions/{remote_session.id}",
                        json={},
                        headers=auth,
                    )
                ).status_code == 422
                for body in (
                    {"status": "closed"},
                    {"user_id": user.id.hex},
                    {"project_id": remote_session.project_id.hex},
                ):
                    response = await client.patch(
                        f"/api/sessions/{remote_session.id}",
                        json=body,
                        headers=auth,
                    )
                    assert response.status_code == 422

        asyncio.run(scenario())
    finally:
        app.dependency_overrides.clear()

    db.refresh(remote_session)
    assert remote_session.title is None
    assert remote_session.status == "active"


def test_agent_session_patch_only_exposes_status_and_preserves_native_id(
    db, user, monkeypatch
):
    settings = make_settings()
    patch_settings(monkeypatch, settings)
    _project, remote_session, agent_session = make_resources(
        db, user, "agent-session-patch"
    )
    token, csrf = create_login(db, user, settings)
    use_db(db)

    try:
        async def scenario():
            async with AsyncClient(
                transport=ASGITransport(app=app), base_url="http://test"
            ) as client:
                auth = headers(token, csrf)
                original_native = agent_session.native_session_id
                original_workdir = agent_session.working_directory
                original_session = agent_session.session_id
                updated = await client.patch(
                    f"/api/sessions/{remote_session.id}/agent-sessions/"
                    f"{agent_session.id}",
                    json={"status": "ended"},
                    headers=auth,
                )
                assert updated.status_code == 200
                assert updated.json()["status"] == "ended"
                assert updated.json()["native_session_id"] == original_native
                assert updated.json()["working_directory"] == original_workdir
                assert updated.json()["session_id"] == str(original_session)

                for body in (
                    {},
                    {"status": None},
                    {"status": "unknown"},
                    {"native_session_id": "client-controlled-native"},
                    {"user_id": user.id.hex},
                    {"project_id": remote_session.project_id.hex},
                    {"session_id": remote_session.id.hex},
                ):
                    response = await client.patch(
                        f"/api/sessions/{remote_session.id}/agent-sessions/"
                        f"{agent_session.id}",
                        json=body,
                        headers=auth,
                    )
                    assert response.status_code == 422

        asyncio.run(scenario())
    finally:
        app.dependency_overrides.clear()

    db.refresh(agent_session)
    assert agent_session.status == "ended"
    assert agent_session.native_session_id == "agent-session-patch-native"


def test_patch_routes_require_authentication_csrf_and_valid_origin(
    db, user, monkeypatch
):
    settings = make_settings()
    patch_settings(monkeypatch, settings)
    project, remote_session, agent_session = make_resources(
        db, user, "patch-security"
    )
    token, csrf = create_login(db, user, settings)
    use_db(db)

    try:
        async def scenario():
            async with AsyncClient(
                transport=ASGITransport(app=app), base_url="http://test"
            ) as client:
                requests = (
                    (
                        f"/api/projects/{project.id}",
                        {"description": "blocked"},
                    ),
                    (
                        f"/api/sessions/{remote_session.id}",
                        {"title": "blocked"},
                    ),
                    (
                        f"/api/sessions/{remote_session.id}/agent-sessions/"
                        f"{agent_session.id}",
                        {"status": "ended"},
                    ),
                )
                for path, body in requests:
                    assert (
                        await client.patch(path, json=body)
                    ).status_code == 401
                    assert (
                        await client.patch(
                            path,
                            json=body,
                            headers=headers(token),
                        )
                    ).status_code == 403
                    assert (
                        await client.patch(
                            path,
                            json=body,
                            headers=headers(
                                token,
                                "wrong-csrf",
                            ),
                        )
                    ).status_code == 403
                    assert (
                        await client.patch(
                            path,
                            json=body,
                            headers=headers(
                                token,
                                csrf,
                                Origin="http://evil.example",
                            ),
                        )
                    ).status_code == 403

        asyncio.run(scenario())
    finally:
        app.dependency_overrides.clear()

    db.refresh(project)
    db.refresh(remote_session)
    db.refresh(agent_session)
    assert project.description == "patch-security description"
    assert remote_session.title == "patch-security title"
    assert agent_session.status == "active"


def test_patch_owner_isolation_remains_enforced_for_admin(
    db, user, other_user, monkeypatch
):
    settings = make_settings()
    patch_settings(monkeypatch, settings)
    other_user.role = Role.ADMIN.value
    db.commit()
    user_resources = make_resources(db, user, "regular-owner")
    admin_resources = make_resources(db, other_user, "admin-owner")
    user_token, user_csrf = create_login(db, user, settings)
    admin_token, admin_csrf = create_login(db, other_user, settings)
    use_db(db)

    try:
        async def scenario():
            async with AsyncClient(
                transport=ASGITransport(app=app), base_url="http://test"
            ) as client:
                user_auth = headers(user_token, user_csrf)
                admin_auth = headers(admin_token, admin_csrf)
                user_project, user_session, user_agent = user_resources
                admin_project, admin_session, admin_agent = admin_resources

                assert (
                    await client.patch(
                        f"/api/projects/{admin_project.id}",
                        json={"description": "user-cross-owner"},
                        headers=user_auth,
                    )
                ).status_code == 404
                assert (
                    await client.patch(
                        f"/api/projects/{user_project.id}",
                        json={"description": "admin-cross-owner"},
                        headers=admin_auth,
                    )
                ).status_code == 404
                assert (
                    await client.patch(
                        f"/api/sessions/{admin_session.id}",
                        json={"title": "user-cross-owner"},
                        headers=user_auth,
                    )
                ).status_code == 404
                assert (
                    await client.patch(
                        f"/api/sessions/{user_session.id}",
                        json={"title": "admin-cross-owner"},
                        headers=admin_auth,
                    )
                ).status_code == 404
                assert (
                    await client.patch(
                        f"/api/sessions/{admin_session.id}/agent-sessions/"
                        f"{admin_agent.id}",
                        json={"status": "ended"},
                        headers=user_auth,
                    )
                ).status_code == 404
                assert (
                    await client.patch(
                        f"/api/sessions/{user_session.id}/agent-sessions/"
                        f"{user_agent.id}",
                        json={"status": "ended"},
                        headers=admin_auth,
                    )
                ).status_code == 404

        asyncio.run(scenario())
    finally:
        app.dependency_overrides.clear()

    user_project, user_session, user_agent = user_resources
    admin_project, admin_session, admin_agent = admin_resources
    for item in (
        user_project,
        user_session,
        user_agent,
        admin_project,
        admin_session,
        admin_agent,
    ):
        db.refresh(item)
    assert user_project.description == "regular-owner description"
    assert admin_project.description == "admin-owner description"
    assert user_session.title == "regular-owner title"
    assert admin_session.title == "admin-owner title"
    assert user_agent.status == "active"
    assert admin_agent.status == "active"


def test_patch_services_reject_empty_unknown_and_invalid_changes(db, user):
    project, remote_session, agent_session = make_resources(
        db, user, "service-contract"
    )
    project_service = ProjectService(db, Settings())
    session_service = SessionService(db)

    invalid_calls = (
        lambda: project_service.patch(
            user, project.id, changes={}
        ),
        lambda: project_service.patch(
            user, project.id, changes={"owner_id": user.id}
        ),
        lambda: project_service.patch(
            user, project.id, changes={"name": None}
        ),
        lambda: session_service.patch(
            user, remote_session.id, changes={}
        ),
        lambda: session_service.patch(
            user, remote_session.id, changes={"status": "closed"}
        ),
        lambda: session_service.patch_agent_session(
            user, remote_session.id, agent_session.id
        ),
        lambda: session_service.patch_agent_session(
            user,
            remote_session.id,
            agent_session.id,
            status=None,
        ),
    )
    for call in invalid_calls:
        with pytest.raises(DomainError) as error:
            call()
        assert error.value.status_code == 422
