import asyncio
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from uuid import UUID

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import func, select
from sqlalchemy.orm import sessionmaker

from backend import cli
from backend.api import csrf as csrf_module
from backend.api import dependencies
from backend.api.routes import admin as admin_routes
from backend.api.routes import auth as auth_routes
from backend.main import app
from backend.services.admin_service import AdminBootstrapError, bootstrap_first_admin
from backend.services.auth_service import AuthService, hash_session_token
from backend.settings import Settings
from backend.storage.database import get_db
from backend.storage.models import (
    AgentSession,
    Approval,
    AuthEvent,
    Project,
    SessionRecord,
    Task,
    TaskEvent,
    User,
)
from backend.storage.models.base import utc_now
from backend.storage.models.user import Role


def make_settings(**overrides):
    values = {
        "app_env": "development",
        "development_auth_enabled": False,
        "auth_cookie_secure": False,
        "auth_cookie_samesite": "lax",
        "auth_session_ttl_hours": 12.0,
        "auth_session_idle_timeout_minutes": 60.0,
        "auth_last_seen_update_seconds": 300.0,
    }
    values.update(overrides)
    return Settings(**values)


def patch_settings(monkeypatch, settings):
    for module in (dependencies, csrf_module, auth_routes, admin_routes):
        monkeypatch.setattr(module, "get_settings", lambda: settings)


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


def headers(token, csrf=None, **extra):
    values = {"Cookie": f"remoteagent_session={token}", **extra}
    if csrf is not None:
        values["X-CSRF-Token"] = csrf
    return values


def test_admin_user_list_filters_pagination_and_response_security(
    db, monkeypatch
):
    settings = make_settings()
    patch_settings(monkeypatch, settings)
    base = datetime(2026, 1, 1, tzinfo=UTC)
    root = User(
        username="root-account",
        display_name="Root",
        status="active",
        role=Role.ADMIN.value,
        created_at=base,
        updated_at=base,
        password_hash="must-not-leak",
    )
    beta = User(
        username="beta-user",
        display_name="Beta",
        status="disabled",
        created_at=base + timedelta(days=1),
        updated_at=base + timedelta(days=1),
    )
    alberta = User(
        username="alberta",
        display_name="Alberta",
        status="active",
        created_at=base + timedelta(days=2),
        updated_at=base + timedelta(days=2),
    )
    alpha = User(
        username="alpha",
        display_name="Alpha",
        status="active",
        created_at=base + timedelta(days=3),
        updated_at=base + timedelta(days=3),
    )
    db.add_all([root, beta, alberta, alpha])
    db.commit()
    token, _ = create_login(db, root, settings)
    use_db(db)

    try:
        async def scenario():
            async with AsyncClient(
                transport=ASGITransport(app=app), base_url="http://test"
            ) as client:
                auth = headers(token)
                page = await client.get(
                    "/api/admin/users?offset=1&limit=2", headers=auth
                )
                assert page.status_code == 200
                assert [item["username"] for item in page.json()] == [
                    "beta-user",
                    "alberta",
                ]
                expected_keys = {
                    "id",
                    "username",
                    "display_name",
                    "role",
                    "status",
                    "created_at",
                    "last_login_at",
                }
                assert all(set(item) == expected_keys for item in page.json())
                assert "password" not in page.text.lower()

                searched = await client.get(
                    "/api/admin/users?username=ALB", headers=auth
                )
                assert [item["username"] for item in searched.json()] == [
                    "alberta"
                ]
                administrators = await client.get(
                    "/api/admin/users?role=admin", headers=auth
                )
                assert [item["username"] for item in administrators.json()] == [
                    "root-account"
                ]
                disabled = await client.get(
                    "/api/admin/users?status=disabled", headers=auth
                )
                assert [item["username"] for item in disabled.json()] == [
                    "beta-user"
                ]

                assert (
                    await client.get(
                        "/api/admin/users?limit=101", headers=auth
                    )
                ).status_code == 422
                assert (
                    await client.get(
                        "/api/admin/users?offset=-1", headers=auth
                    )
                ).status_code == 422
                assert (
                    await client.get(
                        "/api/admin/users?role=owner", headers=auth
                    )
                ).status_code == 422

        asyncio.run(scenario())
    finally:
        app.dependency_overrides.clear()


def test_admin_user_updates_csrf_and_structured_audit(
    db, user, other_user, monkeypatch
):
    settings = make_settings()
    patch_settings(monkeypatch, settings)
    other_user.role = Role.ADMIN.value
    db.commit()
    admin_token, admin_csrf = create_login(db, other_user, settings)
    user_token, user_csrf = create_login(db, user, settings)
    use_db(db)

    try:
        async def scenario():
            async with AsyncClient(
                transport=ASGITransport(app=app), base_url="http://test"
            ) as client:
                regular_get = await client.get(
                    "/api/admin/users", headers=headers(user_token)
                )
                assert regular_get.status_code == 403
                regular_patch = await client.patch(
                    f"/api/admin/users/{user.id}",
                    json={"role": "admin"},
                    headers=headers(user_token, user_csrf),
                )
                assert regular_patch.status_code == 403

                detail = await client.get(
                    f"/api/admin/users/{user.id}",
                    headers=headers(admin_token),
                )
                assert detail.status_code == 200
                assert detail.json()["role"] == "user"
                assert "password_hash" not in detail.text

                no_csrf = await client.patch(
                    f"/api/admin/users/{user.id}",
                    json={"display_name": "Alice Updated"},
                    headers=headers(admin_token),
                )
                assert no_csrf.status_code == 403
                wrong_csrf = await client.patch(
                    f"/api/admin/users/{user.id}",
                    json={"display_name": "Alice Updated"},
                    headers=headers(admin_token, "wrong-token"),
                )
                assert wrong_csrf.status_code == 403
                bad_origin = await client.patch(
                    f"/api/admin/users/{user.id}",
                    json={"display_name": "Alice Updated"},
                    headers=headers(
                        admin_token,
                        admin_csrf,
                        Origin="http://evil.example",
                    ),
                )
                assert bad_origin.status_code == 403

                profile = await client.patch(
                    f"/api/admin/users/{user.id}",
                    json={"display_name": "Alice Updated"},
                    headers=headers(admin_token, admin_csrf),
                )
                assert profile.status_code == 200
                assert profile.json()["display_name"] == "Alice Updated"

                unknown = await client.patch(
                    f"/api/admin/users/{user.id}",
                    json={"password_hash": "not-allowed"},
                    headers=headers(admin_token, admin_csrf),
                )
                assert unknown.status_code == 422
                empty = await client.patch(
                    f"/api/admin/users/{user.id}",
                    json={},
                    headers=headers(admin_token, admin_csrf),
                )
                assert empty.status_code == 422
                invalid_status = await client.patch(
                    f"/api/admin/users/{user.id}",
                    json={"status": "locked"},
                    headers=headers(admin_token, admin_csrf),
                )
                assert invalid_status.status_code == 422

                promoted = await client.patch(
                    f"/api/admin/users/{user.id}",
                    json={"role": "admin"},
                    headers=headers(admin_token, admin_csrf),
                )
                assert promoted.status_code == 200
                assert promoted.json()["role"] == "admin"
                demoted = await client.patch(
                    f"/api/admin/users/{user.id}",
                    json={"role": "user"},
                    headers=headers(admin_token, admin_csrf),
                )
                assert demoted.status_code == 200
                assert demoted.json()["role"] == "user"

                disabled = await client.patch(
                    f"/api/admin/users/{user.id}",
                    json={"status": "disabled"},
                    headers=headers(admin_token, admin_csrf),
                )
                assert disabled.status_code == 200
                assert disabled.json()["status"] == "disabled"
                assert disabled.json()["active_session_count"] == 0
                revoked_cookie = await client.get(
                    "/api/auth/me", headers=headers(user_token)
                )
                assert revoked_cookie.status_code == 401

                enabled = await client.patch(
                    f"/api/admin/users/{user.id}",
                    json={"status": "active"},
                    headers=headers(admin_token, admin_csrf),
                )
                assert enabled.status_code == 200
                assert enabled.json()["status"] == "active"
                still_revoked = await client.get(
                    "/api/auth/me", headers=headers(user_token)
                )
                assert still_revoked.status_code == 401

                self_role = await client.patch(
                    f"/api/admin/users/{other_user.id}",
                    json={"role": "user"},
                    headers=headers(admin_token, admin_csrf),
                )
                assert self_role.status_code == 403
                self_status = await client.patch(
                    f"/api/admin/users/{other_user.id}",
                    json={"status": "disabled"},
                    headers=headers(admin_token, admin_csrf),
                )
                assert self_status.status_code == 403
                missing = await client.patch(
                    f"/api/admin/users/{UUID(int=0)}",
                    json={"display_name": "Missing"},
                    headers=headers(admin_token, admin_csrf),
                )
                assert missing.status_code == 404

        asyncio.run(scenario())
    finally:
        app.dependency_overrides.clear()

    events = list(
        db.scalars(
            select(AuthEvent)
            .where(
                AuthEvent.event_type.in_(
                    {
                        "user_profile_updated",
                        "user_role_changed",
                        "user_status_changed",
                        "admin_sessions_revoked",
                    }
                )
            )
            .order_by(AuthEvent.created_at, AuthEvent.id)
        )
    )
    assert {
        event.event_type for event in events
    } >= {
        "user_profile_updated",
        "user_role_changed",
        "user_status_changed",
        "admin_sessions_revoked",
    }
    for event in events:
        assert event.actor_user_id == other_user.id
        assert event.user_id == user.id
    role_events = [
        event for event in events if event.event_type == "user_role_changed"
    ]
    assert [event.detail_json for event in role_events] == [
        {"old_role": "user", "new_role": "admin"},
        {"old_role": "admin", "new_role": "user"},
    ]
    status_events = [
        event for event in events if event.event_type == "user_status_changed"
    ]
    assert [event.detail_json for event in status_events] == [
        {
            "old_status": "active",
            "new_status": "disabled",
            "revoked_sessions": 1,
        },
        {"old_status": "disabled", "new_status": "active"},
    ]
    serialized = str([event.detail_json for event in events])
    assert admin_token not in serialized
    assert admin_csrf not in serialized
    assert user_token not in serialized
    assert user_csrf not in serialized


def test_admin_session_metadata_revoke_and_zero_count_audit(
    db, user, other_user, monkeypatch
):
    settings = make_settings()
    patch_settings(monkeypatch, settings)
    other_user.role = Role.ADMIN.value
    db.commit()
    admin_token, admin_csrf = create_login(db, other_user, settings)
    token_one, _ = create_login(db, user, settings)
    token_two, _ = create_login(db, user, settings)
    use_db(db)

    try:
        async def scenario():
            async with AsyncClient(
                transport=ASGITransport(app=app), base_url="http://test"
            ) as client:
                listed = await client.get(
                    f"/api/admin/users/{user.id}/sessions",
                    headers=headers(admin_token),
                )
                assert listed.status_code == 200
                assert len(listed.json()) == 2
                allowed = {
                    "id",
                    "created_at",
                    "last_seen_at",
                    "expires_at",
                    "revoked_at",
                    "ip_address",
                    "user_agent",
                }
                assert all(set(item) == allowed for item in listed.json())
                assert "token_hash" not in listed.text
                assert "csrf_token" not in listed.text

                missing_csrf = await client.post(
                    f"/api/admin/users/{user.id}/revoke-sessions",
                    headers=headers(admin_token),
                )
                assert missing_csrf.status_code == 403
                wrong_csrf = await client.post(
                    f"/api/admin/users/{user.id}/revoke-sessions",
                    headers=headers(admin_token, "wrong-token"),
                )
                assert wrong_csrf.status_code == 403
                revoked = await client.post(
                    f"/api/admin/users/{user.id}/revoke-sessions",
                    headers=headers(admin_token, admin_csrf),
                )
                assert revoked.status_code == 200
                assert revoked.json() == {"revoked_count": 2}
                for token in (token_one, token_two):
                    replay = await client.get(
                        "/api/auth/me", headers=headers(token)
                    )
                    assert replay.status_code == 401

                again = await client.post(
                    f"/api/admin/users/{user.id}/revoke-sessions",
                    headers=headers(admin_token, admin_csrf),
                )
                assert again.status_code == 200
                assert again.json() == {"revoked_count": 0}

                self_revoke = await client.post(
                    f"/api/admin/users/{other_user.id}/revoke-sessions",
                    headers=headers(admin_token, admin_csrf),
                )
                assert self_revoke.status_code == 403
                still_admin = await client.get(
                    "/api/admin/users", headers=headers(admin_token)
                )
                assert still_admin.status_code == 200

                fresh_user_token, fresh_user_csrf = create_login(
                    db, user, settings
                )
                forbidden = await client.post(
                    f"/api/admin/users/{user.id}/revoke-sessions",
                    headers=headers(fresh_user_token, fresh_user_csrf),
                )
                assert forbidden.status_code == 403

        asyncio.run(scenario())
    finally:
        app.dependency_overrides.clear()

    viewed = db.scalar(
        select(AuthEvent).where(
            AuthEvent.event_type == "admin_user_sessions_viewed"
        )
    )
    assert viewed is not None
    assert viewed.actor_user_id == other_user.id
    assert viewed.user_id == user.id
    assert viewed.detail_json == {"count": 2}

    revocations = list(
        db.scalars(
            select(AuthEvent)
            .where(AuthEvent.event_type == "admin_sessions_revoked")
            .order_by(AuthEvent.created_at)
        )
    )
    assert [event.detail_json for event in revocations] == [
        {"revoked_count": 2},
        {"revoked_count": 0},
    ]
    assert all(
        event.actor_user_id == other_user.id and event.user_id == user.id
        for event in revocations
    )
    for event in revocations:
        serialized = str(event.detail_json)
        for secret in (
            token_one,
            token_two,
            admin_token,
            hash_session_token(token_one),
            admin_csrf,
        ):
            assert secret not in serialized


def test_two_active_admins_allow_disabling_one_without_losing_admin_capacity(
    db, other_user, monkeypatch
):
    settings = make_settings()
    patch_settings(monkeypatch, settings)
    other_user.role = Role.ADMIN.value
    second = User(
        username="second-admin",
        display_name="Second Admin",
        status="active",
        role=Role.ADMIN.value,
    )
    db.add(second)
    db.commit()
    first_token, first_csrf = create_login(db, other_user, settings)
    second_token, _ = create_login(db, second, settings)
    use_db(db)

    try:
        async def scenario():
            async with AsyncClient(
                transport=ASGITransport(app=app), base_url="http://test"
            ) as client:
                disabled = await client.patch(
                    f"/api/admin/users/{second.id}",
                    json={"status": "disabled"},
                    headers=headers(first_token, first_csrf),
                )
                assert disabled.status_code == 200
                assert disabled.json()["status"] == "disabled"
                assert (
                    await client.get(
                        "/api/admin/users", headers=headers(second_token)
                    )
                ).status_code == 401

        asyncio.run(scenario())
    finally:
        app.dependency_overrides.clear()
    db.refresh(other_user)
    db.refresh(second)
    assert other_user.status == "active" and other_user.role == "admin"
    assert second.status == "disabled" and second.role == "admin"


def test_cli_bootstrap_admin_confirmation_and_no_password_argument(
    engine, monkeypatch, capsys
):
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    with factory() as db:
        target = User(
            username="cli-admin",
            display_name="CLI Admin",
            status="active",
        )
        second = User(
            username="cli-second",
            display_name="CLI Second",
            status="active",
        )
        db.add_all([target, second])
        db.commit()

    monkeypatch.setattr(cli, "SessionLocal", factory)
    monkeypatch.setattr(
        cli,
        "get_settings",
        lambda: Settings(database_url="sqlite:///D:/RemoteAgent/test.sqlite"),
    )
    monkeypatch.setattr("builtins.input", lambda _prompt: "wrong-name")
    with pytest.raises(SystemExit, match="Confirmation did not match"):
        cli.bootstrap_admin(target.username)
    with factory() as db:
        assert db.get(User, target.id).role == Role.USER.value

    monkeypatch.setattr("builtins.input", lambda _prompt: target.username)
    cli.bootstrap_admin(target.username)
    with factory() as db:
        promoted = db.get(User, target.id)
        assert promoted.role == Role.ADMIN.value
        event = db.scalar(
            select(AuthEvent).where(
                AuthEvent.event_type == "admin_bootstrap_completed"
            )
        )
        assert event.user_id == target.id
        assert event.actor_user_id is None

    monkeypatch.setattr("builtins.input", lambda _prompt: second.username)
    with pytest.raises(SystemExit, match="already exists"):
        cli.bootstrap_admin(second.username)
    output = capsys.readouterr().out
    assert "Database:" in output
    assert "Planned change: role -> 'admin'" in output

    with pytest.raises(SystemExit) as error:
        cli.main(
            [
                "auth",
                "bootstrap-admin",
                "--username",
                second.username,
                "--password",
                "must-not-be-accepted",
            ]
        )
    assert error.value.code == 2


def _make_owned_resources(db, owner, label):
    project = Project(
        owner_id=owner.id,
        name=f"{label} project",
        root_path=f"D:/RemoteAgent/tests/{label}",
        project_type="mapped",
        status="active",
    )
    remote_session = SessionRecord(
        user_id=owner.id,
        project=project,
        title=f"{label} session",
        status="active",
    )
    task = Task(
        user_id=owner.id,
        project=project,
        session=remote_session,
        task_type="agent_task",
        description=f"{label} task",
        status="pending_approval",
        priority=5,
        policy_decision_required=False,
    )
    approval = Approval(
        task=task,
        approval_type="task_execution",
        status="pending",
        requested_by=owner.id,
        request_details={"task_id": str(task.id)},
    )
    event = TaskEvent(
        task=task,
        sequence=1,
        event_type="task.created",
        content="Task created",
        created_at=utc_now(),
    )
    agent_session = AgentSession(
        session=remote_session,
        agent_type="codex",
        native_session_id=f"{label}-native",
        working_directory=project.root_path,
        status="active",
    )
    db.add_all(
        [project, remote_session, task, approval, event, agent_session]
    )
    db.flush()
    return SimpleNamespace(
        project=project,
        session=remote_session,
        task=task,
        approval=approval,
        event=event,
        agent_session=agent_session,
    )


def test_admin_role_never_bypasses_business_resource_owner_isolation(
    db, user, other_user, monkeypatch
):
    settings = make_settings()
    patch_settings(monkeypatch, settings)
    other_user.role = Role.ADMIN.value
    db.commit()
    regular = _make_owned_resources(db, user, "regular")
    administrator = _make_owned_resources(db, other_user, "administrator")
    db.commit()
    user_token, user_csrf = create_login(db, user, settings)
    admin_token, admin_csrf = create_login(db, other_user, settings)
    use_db(db)

    try:
        async def scenario():
            async with AsyncClient(
                transport=ASGITransport(app=app), base_url="http://test"
            ) as client:
                async def assert_owned(token, resources):
                    auth = headers(token)
                    assert (
                        await client.get(
                            f"/api/projects/{resources.project.id}",
                            headers=auth,
                        )
                    ).status_code == 200
                    assert (
                        await client.get(
                            f"/api/sessions/{resources.session.id}",
                            headers=auth,
                        )
                    ).status_code == 200
                    assert (
                        await client.get(
                            f"/api/tasks/{resources.task.id}", headers=auth
                        )
                    ).status_code == 200
                    assert (
                        await client.get(
                            f"/api/tasks/{resources.task.id}/events",
                            headers=auth,
                        )
                    ).status_code == 200
                    assert (
                        await client.get(
                            f"/api/approvals/{resources.approval.id}",
                            headers=auth,
                        )
                    ).status_code == 200
                    assert (
                        await client.get(
                            f"/api/sessions/{resources.session.id}/agent-sessions",
                            headers=auth,
                        )
                    ).status_code == 200

                async def assert_cross_owner_404(token, resources):
                    auth = headers(token)
                    for path in (
                        f"/api/projects/{resources.project.id}",
                        f"/api/sessions/{resources.session.id}",
                        f"/api/tasks/{resources.task.id}",
                        f"/api/tasks/{resources.task.id}/events",
                        f"/api/approvals/{resources.approval.id}",
                        f"/api/sessions/{resources.session.id}/agent-sessions",
                    ):
                        response = await client.get(path, headers=auth)
                        assert response.status_code == 404, path

                await assert_owned(user_token, regular)
                await assert_owned(admin_token, administrator)
                await assert_cross_owner_404(admin_token, regular)
                await assert_cross_owner_404(user_token, administrator)

                admin_mutation = headers(admin_token, admin_csrf)
                assert (
                    await client.patch(
                        f"/api/projects/{regular.project.id}",
                        json={
                            "name": regular.project.name,
                            "description": "cross-owner",
                        },
                        headers=admin_mutation,
                    )
                ).status_code == 404
                assert (
                    await client.patch(
                        f"/api/sessions/{regular.session.id}",
                        json={"title": "cross-owner"},
                        headers=admin_mutation,
                    )
                ).status_code == 404
                assert (
                    await client.post(
                        f"/api/tasks/{regular.task.id}/cancel",
                        headers=admin_mutation,
                    )
                ).status_code == 404
                assert (
                    await client.post(
                        f"/api/approvals/{regular.approval.id}/approve",
                        json={"reason": "cross-owner"},
                        headers=admin_mutation,
                    )
                ).status_code == 404
                assert (
                    await client.patch(
                        f"/api/sessions/{regular.session.id}/agent-sessions/"
                        f"{regular.agent_session.id}",
                        json={"status": "ended"},
                        headers=admin_mutation,
                    )
                ).status_code == 404
                assert (
                    await client.post(
                        "/api/sessions",
                        json={
                            "project_id": str(regular.project.id),
                            "title": "cross-owner",
                            "user_id": str(user.id),
                        },
                        headers=admin_mutation,
                    )
                ).status_code == 404
                owner_override = await client.post(
                    "/api/tasks",
                    json={
                        "project_id": str(regular.project.id),
                        "session_id": str(regular.session.id),
                        "agent_type": "codex",
                        "task_type": "agent_task",
                        "description": "cross-owner",
                        "user_id": str(user.id),
                    },
                    headers=admin_mutation,
                )
                assert owner_override.status_code == 422

                projects = await client.get(
                    f"/api/projects?user_id={user.id}",
                    headers=headers(admin_token),
                )
                assert [item["id"] for item in projects.json()] == [
                    str(administrator.project.id)
                ]
                sessions = await client.get(
                    f"/api/sessions?user_id={user.id}",
                    headers=headers(admin_token),
                )
                assert [item["id"] for item in sessions.json()] == [
                    str(administrator.session.id)
                ]
                tasks = await client.get(
                    f"/api/tasks?user_id={user.id}",
                    headers=headers(admin_token),
                )
                assert [item["id"] for item in tasks.json()] == [
                    str(administrator.task.id)
                ]

                # A valid regular-user CSRF token still cannot invoke admin APIs.
                forbidden = await client.post(
                    f"/api/admin/users/{user.id}/revoke-sessions",
                    headers=headers(user_token, user_csrf),
                )
                assert forbidden.status_code == 403

        asyncio.run(scenario())
    finally:
        app.dependency_overrides.clear()
