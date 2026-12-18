import asyncio
import hashlib
from datetime import timedelta
from uuid import UUID, uuid4

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import select
from sqlalchemy.orm import sessionmaker

from backend.api import csrf as csrf_module
from backend.api import dependencies
from backend.api.routes import auth as auth_routes
from backend.main import app
from backend.security.login_rate_limit import LoginRateLimiter, login_rate_limiter
from backend.security.password import hash_password, verify_password
from backend.settings import Settings, validate_auth_settings
from backend.storage.database import get_db
from backend.storage.models import (
    Approval,
    AuthEvent,
    AuthSession,
    Project,
    SessionRecord,
    Task,
    User,
)
from backend.storage.models.base import utc_now

PASSWORD = "correct horse battery staple"
NEW_PASSWORD = "another correct battery staple"
PASSWORD_HASH = hash_password(PASSWORD)


@pytest.fixture(autouse=True)
def _reset_login_rate_limiter():
    login_rate_limiter.clear()
    yield
    login_rate_limiter.clear()


def make_settings(**overrides):
    values = {
        "app_env": "development",
        "development_auth_enabled": False,
        "auth_cookie_secure": False,
        "auth_cookie_samesite": "lax",
        "auth_login_max_failures": 5,
        "auth_login_window_seconds": 900.0,
        "auth_session_ttl_hours": 12.0,
        "auth_session_idle_timeout_minutes": 60.0,
        "auth_last_seen_update_seconds": 0.0,
    }
    values.update(overrides)
    return Settings(**values)


def patch_settings(monkeypatch, settings):
    monkeypatch.setattr(dependencies, "get_settings", lambda: settings)
    monkeypatch.setattr(csrf_module, "get_settings", lambda: settings)
    monkeypatch.setattr(auth_routes, "get_settings", lambda: settings)


def use_db(db):
    def override_db():
        yield db
        db.commit()

    app.dependency_overrides[get_db] = override_db


def set_password(db, user, password_hash=PASSWORD_HASH, *, status="active"):
    user.password_hash = password_hash
    user.status = status
    db.commit()


def login_headers(csrf_token):
    return {"X-CSRF-Token": csrf_token}


def test_login_success_creates_hashed_session_and_cookie(db, user, monkeypatch):
    set_password(db, user)
    patch_settings(monkeypatch, make_settings())
    use_db(db)
    try:
        async def scenario():
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
                response = await client.post(
                    "/api/auth/login",
                    json={"username": user.username, "password": PASSWORD},
                )
                assert response.status_code == 200
                body = response.json()
                assert body["user"]["username"] == user.username
                assert "password" not in str(body).lower()
                cookie_header = response.headers["set-cookie"].lower()
                assert "remoteagent_session=" in cookie_header
                assert "httponly" in cookie_header
                assert "samesite=lax" in cookie_header
                assert "path=/" in cookie_header
                assert "secure" not in cookie_header
                token = response.cookies.get("remoteagent_session")
                assert token
                sessions = list(db.scalars(select(AuthSession)))
                assert len(sessions) == 1
                assert sessions[0].token_hash == hashlib.sha256(token.encode()).hexdigest()
                assert token not in (sessions[0].token_hash, sessions[0].csrf_token)
                assert sessions[0].csrf_token == body["csrf_token"]
                events = list(db.scalars(select(AuthEvent).where(AuthEvent.event_type == "login_success")))
                assert len(events) == 1 and events[0].user_id == user.id
                me = await client.get("/api/auth/me")
                assert me.status_code == 200
                assert me.json()["auth_mode"] == "session"
                assert me.json()["csrf_token"] == body["csrf_token"]
                assert token not in str(me.json())

        asyncio.run(scenario())
    finally:
        app.dependency_overrides.clear()


def test_login_failures_are_uniform_and_audited(db, user, monkeypatch):
    set_password(db, user)
    patch_settings(monkeypatch, make_settings())
    use_db(db)
    try:
        async def scenario():
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
                wrong_password = await client.post(
                    "/api/auth/login",
                    json={"username": user.username, "password": "wrong password value"},
                )
                unknown_user = await client.post(
                    "/api/auth/login",
                    json={"username": "no-such-user", "password": PASSWORD},
                )
                for response in (wrong_password, unknown_user):
                    assert response.status_code == 401
                    assert response.json() == {"detail": "Invalid username or password"}

                user.status = "disabled"
                db.commit()
                disabled = await client.post(
                    "/api/auth/login",
                    json={"username": user.username, "password": PASSWORD},
                )
                assert disabled.status_code == 401
                assert disabled.json() == {"detail": "Invalid username or password"}

                user.status = "active"
                user.password_hash = None
                db.commit()
                no_password = await client.post(
                    "/api/auth/login",
                    json={"username": user.username, "password": PASSWORD},
                )
                assert no_password.status_code == 401
                assert no_password.json() == {"detail": "Invalid username or password"}

                assert list(db.scalars(select(AuthSession))) == []
                events = list(db.scalars(select(AuthEvent).where(AuthEvent.event_type == "login_failed")))
                assert len(events) == 4
                assert all(event.user_id is None for event in events)
                assert PASSWORD not in str([event.detail_json for event in events])

        asyncio.run(scenario())
    finally:
        app.dependency_overrides.clear()


def test_login_rotates_session_token(db, user, monkeypatch):
    set_password(db, user)
    patch_settings(monkeypatch, make_settings())
    use_db(db)
    try:
        async def scenario():
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
                first = await client.post("/api/auth/login", json={"username": user.username, "password": PASSWORD})
                token1 = first.cookies.get("remoteagent_session")
                second = await client.post("/api/auth/login", json={"username": user.username, "password": PASSWORD})
                token2 = second.cookies.get("remoteagent_session")
                assert token1 and token2 and token1 != token2
                assert first.json()["csrf_token"] != second.json()["csrf_token"]
                assert len(list(db.scalars(select(AuthSession)))) == 2

        asyncio.run(scenario())
    finally:
        app.dependency_overrides.clear()


def test_production_login_cookie_attributes(db, user, monkeypatch):
    set_password(db, user)
    settings = make_settings(app_env="production", auth_cookie_secure=True)
    patch_settings(monkeypatch, settings)
    use_db(db)
    try:
        async def scenario():
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
                response = await client.post(
                    "/api/auth/login",
                    json={"username": user.username, "password": PASSWORD},
                )
                assert response.status_code == 200
                cookie_header = response.headers["set-cookie"].lower()
                assert "__host-remoteagent_session=" in cookie_header
                assert "secure" in cookie_header
                assert "httponly" in cookie_header
                assert "samesite=lax" in cookie_header

        asyncio.run(scenario())
    finally:
        app.dependency_overrides.clear()


def test_login_requires_json_and_checks_origin(db, user, monkeypatch):
    set_password(db, user)
    patch_settings(monkeypatch, make_settings())
    use_db(db)
    try:
        async def scenario():
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
                non_json = await client.post(
                    "/api/auth/login",
                    content='{"username":"x","password":"y"}',
                    headers={"Content-Type": "text/plain"},
                )
                assert non_json.status_code == 415
                evil_origin = await client.post(
                    "/api/auth/login",
                    json={"username": user.username, "password": PASSWORD},
                    headers={"Origin": "http://evil.example"},
                )
                assert evil_origin.status_code == 403
                same_origin = await client.post(
                    "/api/auth/login",
                    json={"username": user.username, "password": PASSWORD},
                    headers={"Origin": "http://test"},
                )
                assert same_origin.status_code == 200

        asyncio.run(scenario())
    finally:
        app.dependency_overrides.clear()


def test_session_expiry_idle_and_token_location(db, user, monkeypatch):
    set_password(db, user)
    patch_settings(monkeypatch, make_settings())
    use_db(db)
    try:
        async def scenario():
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
                response = await client.post("/api/auth/login", json={"username": user.username, "password": PASSWORD})
                token = response.cookies.get("remoteagent_session")
                session = db.scalar(select(AuthSession))
                assert session is not None
                client.cookies.clear()

                # Session token is only accepted from the AuthSession cookie.
                query_only = await client.get(f"/api/sessions?session_token={token}")
                assert query_only.status_code == 401
                header_only = await client.get(
                    "/api/sessions",
                    headers={"Authorization": f"Bearer {token}"},
                )
                assert header_only.status_code == 401
                bad_cookie = await client.get(
                    "/api/auth/me", headers={"Cookie": "remoteagent_session=not-a-real-token"}
                )
                assert bad_cookie.status_code == 401
                valid = await client.get(
                    "/api/auth/me", headers={"Cookie": f"remoteagent_session={token}"}
                )
                assert valid.status_code == 200

                session.expires_at = utc_now() - timedelta(seconds=1)
                db.commit()
                expired = await client.get(
                    "/api/auth/me", headers={"Cookie": f"remoteagent_session={token}"}
                )
                assert expired.status_code == 401

                fresh = await client.post("/api/auth/login", json={"username": user.username, "password": PASSWORD})
                token2 = fresh.cookies.get("remoteagent_session")
                client.cookies.clear()
                row = db.scalar(
                    select(AuthSession).where(
                        AuthSession.token_hash == hashlib.sha256(token2.encode()).hexdigest()
                    )
                )
                assert row is not None
                row.last_seen_at = utc_now() - timedelta(hours=2)
                db.commit()
                idle = await client.get(
                    "/api/auth/me", headers={"Cookie": f"remoteagent_session={token2}"}
                )
                assert idle.status_code == 401

        asyncio.run(scenario())
    finally:
        app.dependency_overrides.clear()


def test_logout_revokes_session_and_disabled_user_rejected(db, user, monkeypatch):
    set_password(db, user)
    patch_settings(monkeypatch, make_settings())
    use_db(db)
    try:
        async def scenario():
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
                login = await client.post("/api/auth/login", json={"username": user.username, "password": PASSWORD})
                token = login.cookies.get("remoteagent_session")
                csrf = login.json()["csrf_token"]
                assert (await client.get("/api/auth/me")).status_code == 200
                illegal_logout = await client.post("/api/auth/logout")
                assert illegal_logout.status_code == 403
                logout = await client.post("/api/auth/logout", headers=login_headers(csrf))
                assert logout.status_code == 200
                replay = await client.get(
                    "/api/auth/me", headers={"Cookie": f"remoteagent_session={token}"}
                )
                assert replay.status_code == 401
                logout_events = list(db.scalars(select(AuthEvent).where(AuthEvent.event_type == "logout")))
                assert len(logout_events) == 1

                login2 = await client.post("/api/auth/login", json={"username": user.username, "password": PASSWORD})
                token2 = login2.cookies.get("remoteagent_session")
                user.status = "disabled"
                db.commit()
                disabled = await client.get(
                    "/api/auth/me", headers={"Cookie": f"remoteagent_session={token2}"}
                )
                assert disabled.status_code == 401

        asyncio.run(scenario())
    finally:
        app.dependency_overrides.clear()


def test_csrf_protects_all_mutating_routes(db, user, project, remote_session, monkeypatch):
    set_password(db, user)
    patch_settings(monkeypatch, make_settings())
    use_db(db)
    try:
        async def scenario():
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
                login = await client.post("/api/auth/login", json={"username": user.username, "password": PASSWORD})
                csrf = login.json()["csrf_token"]
                headers = login_headers(csrf)

                async def other_client():
                    return AsyncClient(transport=ASGITransport(app=app), base_url="http://test")

                # Safe GET does not need CSRF.
                assert (await client.get("/api/sessions")).status_code == 200

                # Projects: PATCH without/with CSRF and with cross-origin.
                project_patch = {"name": project.name, "description": "x"}
                assert (await client.patch(f"/api/projects/{project.id}", json=project_patch)).status_code == 403
                assert (await client.patch(f"/api/projects/{project.id}", json=project_patch, headers=headers)).status_code == 200
                assert (
                    await client.patch(
                        f"/api/projects/{project.id}",
                        json={"name": project.name, "description": "y"},
                        headers={**headers, "Origin": "http://evil.example"},
                    )
                ).status_code == 403

                # Sessions create requires CSRF.
                session_body = {"project_id": str(project.id), "title": "csrf-session"}
                assert (await client.post("/api/sessions", json=session_body)).status_code == 403
                created_session = await client.post("/api/sessions", json=session_body, headers=headers)
                assert created_session.status_code == 201

                # Tasks + approvals require CSRF.
                task_body = {
                    "project_id": str(project.id),
                    "session_id": str(remote_session.id),
                    "agent_type": "codex",
                    "task_type": "analysis",
                    "description": "csrf task",
                }
                assert (await client.post("/api/tasks", json=task_body)).status_code == 403
                created_task = await client.post("/api/tasks", json=task_body, headers=headers)
                assert created_task.status_code == 201
                task_id = UUID(created_task.json()["id"])
                approval = db.scalar(select(Approval).where(Approval.task_id == task_id))
                assert approval is not None
                assert (
                    await client.post(f"/api/approvals/{approval.id}/approve", json={"reason": "ok"})
                ).status_code == 403
                assert (
                    await client.post(f"/api/approvals/{approval.id}/approve", json={"reason": "ok"}, headers=headers)
                ).status_code == 200

                # Auth mutating routes require CSRF.
                assert (await client.post("/api/auth/password", json={"current_password": PASSWORD, "new_password": NEW_PASSWORD})).status_code == 403
                session_rows = list(db.scalars(select(AuthSession)))
                assert (await client.delete(f"/api/auth/sessions/{session_rows[0].id}")).status_code == 403

                # A CSRF token from another session is rejected.
                async with await other_client() as second:
                    login2 = await second.post("/api/auth/login", json={"username": user.username, "password": PASSWORD})
                    csrf2 = login2.json()["csrf_token"]
                    assert csrf2 != csrf
                cross = await client.post("/api/sessions", json=session_body, headers=login_headers(csrf2))
                assert cross.status_code == 403
                wrong = await client.post("/api/sessions", json=session_body, headers=login_headers("wrong-token"))
                assert wrong.status_code == 403

        asyncio.run(scenario())
    finally:
        app.dependency_overrides.clear()


def test_development_identity_loopback_and_csrf_isolation(db, user, monkeypatch):
    settings = make_settings(
        development_auth_enabled=True, development_user_id=str(user.id)
    )
    patch_settings(monkeypatch, settings)
    use_db(db)
    try:
        async def scenario():
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
                me = await client.get("/api/auth/me")
                assert me.status_code == 200
                assert me.json()["auth_mode"] == "development"
                csrf = me.json()["csrf_token"]
                assert len(csrf) >= 32
                again = await client.get("/api/auth/me")
                assert again.json()["csrf_token"] == csrf
                body = {"project_id": str(uuid4()), "title": "x"}
                assert (await client.post("/api/sessions", json=body)).status_code == 403
                # Invalid cookie must not fall back to the development identity.
                invalid_cookie = await client.get(
                    "/api/auth/me", headers={"Cookie": "remoteagent_session=bogus"}
                )
                assert invalid_cookie.status_code == 401

            remote = AsyncClient(
                transport=ASGITransport(app=app, client=("203.0.113.9", 4444)),
                base_url="http://test",
            )
            async with remote as client:
                response = await client.get("/api/sessions")
                assert response.status_code == 403

        asyncio.run(scenario())
    finally:
        app.dependency_overrides.clear()


def test_production_settings_fail_fast_and_reject_development_identity(monkeypatch):
    with pytest.raises(ValueError, match="DEVELOPMENT_AUTH"):
        validate_auth_settings(
            Settings(
                app_env="production",
                development_auth_enabled=True,
                auth_cookie_secure=True,
            )
        )
    with pytest.raises(ValueError, match="COOKIE_SECURE"):
        validate_auth_settings(
            Settings(app_env="production", development_auth_enabled=False)
        )
    settings = make_settings(app_env="production", auth_cookie_secure=True)
    patch_settings(monkeypatch, settings)
    try:
        async def scenario():
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
                response = await client.get("/api/sessions")
                assert response.status_code == 401

        asyncio.run(scenario())
    finally:
        app.dependency_overrides.clear()


def test_sessions_list_and_revoke_ownership(db, user, other_user, monkeypatch):
    set_password(db, user)
    set_password(db, other_user)
    patch_settings(monkeypatch, make_settings())
    use_db(db)
    try:
        async def scenario():
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
                login1 = await client.post("/api/auth/login", json={"username": user.username, "password": PASSWORD})
                csrf1 = login1.json()["csrf_token"]
                login2 = await client.post("/api/auth/login", json={"username": user.username, "password": PASSWORD})
                token2 = login2.cookies.get("remoteagent_session")
                csrf2 = login2.json()["csrf_token"]
                assert csrf2 != csrf1
                listed = await client.get("/api/auth/sessions")
                assert listed.status_code == 200
                assert len(listed.json()) == 2
                assert sum(item["current"] for item in listed.json()) == 1
                assert all("token_hash" not in item and "csrf_token" not in item for item in listed.json())
                other_id = next(item["id"] for item in listed.json() if not item["current"])

                async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as other_client:
                    other_login = await other_client.post(
                        "/api/auth/login",
                        json={"username": other_user.username, "password": PASSWORD},
                    )
                    other_session_id = other_login.cookies.get("remoteagent_session")
                    other_row = db.scalar(
                        select(AuthSession).where(AuthSession.user_id == other_user.id)
                    )
                    assert other_row is not None
                    cross = await client.delete(
                        f"/api/auth/sessions/{other_row.id}", headers=login_headers(csrf2)
                    )
                    assert cross.status_code == 404
                    assert other_session_id

                revoked_other = await client.delete(
                    f"/api/auth/sessions/{other_id}", headers=login_headers(csrf2)
                )
                assert revoked_other.status_code == 200
                assert revoked_other.json() == {"status": "revoked", "current": False}
                token1 = login1.cookies.get("remoteagent_session")
                replay = await client.get(
                    "/api/auth/me", headers={"Cookie": f"remoteagent_session={token1}"}
                )
                assert replay.status_code == 401

                current_id = next(item["id"] for item in listed.json() if item["current"])
                revoked_current = await client.delete(
                    f"/api/auth/sessions/{current_id}", headers=login_headers(csrf2)
                )
                assert revoked_current.status_code == 200
                assert revoked_current.json() == {"status": "revoked", "current": True}
                assert "remoteagent_session=" in revoked_current.headers.get("set-cookie", "")
                current_replay = await client.get(
                    "/api/auth/me", headers={"Cookie": f"remoteagent_session={token2}"}
                )
                assert current_replay.status_code == 401

        asyncio.run(scenario())
    finally:
        app.dependency_overrides.clear()


def test_password_change_revokes_all_sessions(db, user, monkeypatch):
    set_password(db, user)
    patch_settings(monkeypatch, make_settings())
    use_db(db)
    try:
        async def scenario():
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
                login1 = await client.post("/api/auth/login", json={"username": user.username, "password": PASSWORD})
                token1 = login1.cookies.get("remoteagent_session")
                login2 = await client.post("/api/auth/login", json={"username": user.username, "password": PASSWORD})
                token2 = login2.cookies.get("remoteagent_session")
                csrf = login2.json()["csrf_token"]

                wrong_current = await client.post(
                    "/api/auth/password",
                    json={"current_password": "wrong current password", "new_password": NEW_PASSWORD},
                    headers=login_headers(csrf),
                )
                assert wrong_current.status_code == 400
                short_new = await client.post(
                    "/api/auth/password",
                    json={"current_password": PASSWORD, "new_password": "short"},
                    headers=login_headers(csrf),
                )
                assert short_new.status_code == 422
                changed = await client.post(
                    "/api/auth/password",
                    json={"current_password": PASSWORD, "new_password": NEW_PASSWORD},
                    headers=login_headers(csrf),
                )
                assert changed.status_code == 200
                assert "hash" not in str(changed.json()).lower()
                assert (await client.get("/api/auth/me", headers={"Cookie": f"remoteagent_session={token1}"})).status_code == 401
                assert (await client.get("/api/auth/me", headers={"Cookie": f"remoteagent_session={token2}"})).status_code == 401

                old_login = await client.post("/api/auth/login", json={"username": user.username, "password": PASSWORD})
                assert old_login.status_code == 401
                new_login = await client.post("/api/auth/login", json={"username": user.username, "password": NEW_PASSWORD})
                assert new_login.status_code == 200

                db.refresh(user)
                assert verify_password(NEW_PASSWORD, user.password_hash)
                events = [event.event_type for event in db.scalars(select(AuthEvent))]
                assert "password_changed" in events
                assert "sessions_revoked" in events

        asyncio.run(scenario())
    finally:
        app.dependency_overrides.clear()


def test_login_rate_limit_and_reset_on_success(db, user, monkeypatch):
    set_password(db, user)
    patch_settings(monkeypatch, make_settings(auth_login_max_failures=3))
    use_db(db)
    try:
        async def scenario():
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
                for _ in range(3):
                    response = await client.post(
                        "/api/auth/login",
                        json={"username": user.username, "password": "wrong password value"},
                    )
                    assert response.status_code == 401
                limited = await client.post(
                    "/api/auth/login",
                    json={"username": user.username, "password": PASSWORD},
                )
                assert limited.status_code == 429

                login_rate_limiter.clear()
                for _ in range(2):
                    assert (
                        await client.post(
                            "/api/auth/login",
                            json={"username": user.username, "password": "wrong password value"},
                        )
                    ).status_code == 401
                success = await client.post(
                    "/api/auth/login",
                    json={"username": user.username, "password": PASSWORD},
                )
                assert success.status_code == 200
                # Counter was reset; three more failures are 401, the next is 429.
                for _ in range(3):
                    assert (
                        await client.post(
                            "/api/auth/login",
                            json={"username": user.username, "password": "wrong password value"},
                        )
                    ).status_code == 401
                assert (
                    await client.post(
                        "/api/auth/login",
                        json={"username": user.username, "password": PASSWORD},
                    )
                ).status_code == 429

        asyncio.run(scenario())
    finally:
        app.dependency_overrides.clear()


def test_login_rate_limiter_is_bounded_and_expires():
    limiter = LoginRateLimiter(max_entries=3)
    now = 1000.0
    for index in range(10):
        limiter.record_failure(("u" + str(index), "127.0.0.1"), window_seconds=60.0, now=now)
    assert limiter.entry_count <= 3
    limiter.clear()
    key = ("alice", "127.0.0.1")
    limiter.record_failure(key, window_seconds=60.0, now=1000.0)
    limiter.record_failure(key, window_seconds=60.0, now=1001.0)
    assert limiter.is_limited(key, max_failures=2, window_seconds=60.0, now=1002.0) is True
    assert limiter.is_limited(key, max_failures=2, window_seconds=60.0, now=1100.0) is False
    limiter.reset(key)
    assert limiter.is_limited(key, max_failures=2, window_seconds=60.0, now=1003.0) is False


def test_cli_create_user_and_set_password(engine, monkeypatch):
    import backend.cli as cli
    from backend.storage.models import Base

    factory = sessionmaker(bind=engine, expire_on_commit=False)
    monkeypatch.setattr(cli, "SessionLocal", factory)
    prompts = iter([PASSWORD, PASSWORD])
    monkeypatch.setattr(cli.getpass, "getpass", lambda _prompt: next(prompts))
    cli.create_user("cli-user", "CLI User")
    with factory() as db:
        user = db.scalar(select(User).where(User.username == "cli-user"))
        assert user is not None and user.status == "active"
        assert user.role == "user"
        assert user.password_hash and user.password_hash != PASSWORD
        assert verify_password(PASSWORD, user.password_hash)
        db.add(
            AuthSession(
                user_id=user.id,
                token_hash="a" * 64,
                csrf_token="csrf",
                created_at=utc_now(),
                last_seen_at=utc_now(),
                expires_at=utc_now() + timedelta(hours=1),
            )
        )
        db.commit()

    prompts = iter([NEW_PASSWORD, NEW_PASSWORD])
    monkeypatch.setattr(cli.getpass, "getpass", lambda _prompt: next(prompts))
    cli.set_password("cli-user")
    with factory() as db:
        user = db.scalar(select(User).where(User.username == "cli-user"))
        db.refresh(user)
        assert verify_password(NEW_PASSWORD, user.password_hash)
        assert verify_password(PASSWORD, user.password_hash) is False
        session = db.scalar(select(AuthSession).where(AuthSession.user_id == user.id))
        assert session.revoked_at is not None
        events = [event for event in db.scalars(select(AuthEvent).where(AuthEvent.user_id == user.id))]
        assert any(event.event_type == "password_changed" for event in events)


def test_cli_rejects_configuration_errors(engine, monkeypatch):
    import backend.cli as cli

    factory = sessionmaker(bind=engine, expire_on_commit=False)
    monkeypatch.setattr(cli, "SessionLocal", factory)

    monkeypatch.setattr(cli.getpass, "getpass", lambda _prompt: "short")
    with pytest.raises(SystemExit):
        cli.create_user("short-password-user")

    prompts = iter([PASSWORD, "different confirmation"])
    monkeypatch.setattr(cli.getpass, "getpass", lambda _prompt: next(prompts))
    with pytest.raises(SystemExit):
        cli.create_user("mismatch-user")

    prompts = iter([PASSWORD, PASSWORD])
    monkeypatch.setattr(cli.getpass, "getpass", lambda _prompt: next(prompts))
    cli.create_user("unique-user")
    prompts = iter([PASSWORD, PASSWORD])
    monkeypatch.setattr(cli.getpass, "getpass", lambda _prompt: next(prompts))
    with pytest.raises(SystemExit):
        cli.create_user("unique-user")

    with pytest.raises(SystemExit):
        cli.set_password("missing-user")
