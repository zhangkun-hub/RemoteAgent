import asyncio
import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import create_engine, event, func, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import QueuePool

from backend.api import csrf as csrf_module
from backend.api import dependencies
from backend.api.routes import admin as admin_routes
from backend.api.routes import auth as auth_routes
from backend.main import app
from backend.services.admin_service import (
    AdminBootstrapError,
    AdminService,
    bootstrap_first_admin,
)
from backend.services.auth_service import AuthService
from backend.services.errors import DomainError
from backend.settings import Settings
from backend.storage.database import get_db
from backend.storage.models import AuthEvent, Base, User, UserIdentity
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


def cookie_header(token):
    return {"Cookie": f"remoteagent_session={token}"}


def make_concurrent_engine():
    uri = f"file:authz_{uuid4().hex}?mode=memory&cache=shared"
    engine = create_engine(
        "sqlite://",
        creator=lambda: sqlite3.connect(
            uri, uri=True, check_same_thread=False
        ),
        poolclass=QueuePool,
        pool_size=8,
        max_overflow=8,
    )

    @event.listens_for(engine, "connect")
    def sqlite_pragmas(dbapi_connection, _connection_record):
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.execute("PRAGMA busy_timeout=10000")
        cursor.close()

    anchor = engine.connect()
    anchor.execute(text("SELECT 1"))
    Base.metadata.create_all(engine)
    return engine, anchor


def test_role_defaults_python_validation_and_database_constraints(db):
    item = User(
        username="role-default",
        display_name="Role Default",
        status="active",
    )
    admin = User(
        username="role-admin",
        display_name="Role Admin",
        status="active",
        role=Role.ADMIN.value,
    )
    db.add_all([item, admin])
    db.commit()
    assert item.role == Role.USER.value
    assert admin.role == Role.ADMIN.value

    with pytest.raises(ValueError, match="Invalid role"):
        User(
            username="role-invalid",
            display_name="Invalid",
            status="active",
            role="owner",
        )

    with pytest.raises(IntegrityError):
        db.execute(
            text("UPDATE users SET role='owner' WHERE id=:user_id"),
            {"user_id": item.id.hex},
        )
        db.commit()
    db.rollback()

    with pytest.raises(IntegrityError):
        db.execute(
            text("UPDATE users SET role=NULL WHERE id=:user_id"),
            {"user_id": item.id.hex},
        )
        db.commit()
    db.rollback()


def test_admin_dependency_uses_live_role_and_rejects_invalid_auth(
    db, user, other_user, monkeypatch
):
    settings = make_settings()
    patch_settings(monkeypatch, settings)
    db.add(
        UserIdentity(
            user_id=user.id,
            provider="qq",
            provider_user_id="identity-role-spoof",
            metadata_json={"role": "admin"},
        )
    )
    db.commit()
    regular_token, _ = create_login(db, user, settings)
    admin_token, _ = create_login(db, other_user, settings)
    other_user.role = Role.ADMIN.value
    db.commit()
    demoted = User(
        username="demoted-admin",
        display_name="Demoted Admin",
        status="active",
        role=Role.ADMIN.value,
    )
    disabled = User(
        username="disabled-admin",
        display_name="Disabled Admin",
        status="active",
        role=Role.ADMIN.value,
    )
    db.add_all([demoted, disabled])
    db.commit()
    demoted_token, _ = create_login(db, demoted, settings)
    disabled_token, _ = create_login(db, disabled, settings)
    disabled.status = "disabled"
    db.commit()
    use_db(db)

    try:
        async def scenario():
            async with AsyncClient(
                transport=ASGITransport(app=app), base_url="http://test"
            ) as client:
                assert (await client.get("/api/admin/users")).status_code == 401
                invalid_cookie = await client.get(
                    "/api/admin/users",
                    headers={"Cookie": "remoteagent_session=invalid"},
                )
                assert invalid_cookie.status_code == 401

                regular = await client.get(
                    "/api/admin/users",
                    headers={
                        **cookie_header(regular_token),
                        "X-Role": "admin",
                    },
                )
                assert regular.status_code == 403
                query_spoof = await client.get(
                    "/api/admin/users?role=admin&user_id=" + str(other_user.id),
                    headers=cookie_header(regular_token),
                )
                assert query_spoof.status_code == 403

                allowed = await client.get(
                    "/api/admin/users", headers=cookie_header(admin_token)
                )
                assert allowed.status_code == 200

                was_admin = await client.get(
                    "/api/admin/users", headers=cookie_header(demoted_token)
                )
                assert was_admin.status_code == 200
                demoted.role = Role.USER.value
                db.commit()
                after_demotion = await client.get(
                    "/api/admin/users", headers=cookie_header(demoted_token)
                )
                assert after_demotion.status_code == 403

                disabled_response = await client.get(
                    "/api/admin/users", headers=cookie_header(disabled_token)
                )
                assert disabled_response.status_code == 401

        asyncio.run(scenario())
    finally:
        app.dependency_overrides.clear()


def test_bootstrap_requires_existing_active_user_and_records_cli_audit(engine):
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    with factory() as db:
        target = User(
            username="first-admin",
            display_name="First Admin",
            status="active",
        )
        second = User(
            username="second-admin",
            display_name="Second Admin",
            status="active",
        )
        db.add_all([target, second])
        db.commit()

        promoted = bootstrap_first_admin(factory, target.username)
        assert promoted.role == Role.ADMIN.value
        event = db.scalar(
            select(AuthEvent).where(
                AuthEvent.event_type == "admin_bootstrap_completed"
            )
        )
        assert event is not None
        assert event.user_id == target.id
        assert event.actor_user_id is None
        assert event.detail_json == {
            "username": target.username,
            "old_role": "user",
            "new_role": "admin",
            "via": "cli",
        }

        with pytest.raises(AdminBootstrapError, match="already exists"):
            bootstrap_first_admin(factory, second.username)
        db.refresh(second)
        assert second.role == Role.USER.value
        assert (
            db.scalar(
                select(func.count())
                .select_from(AuthEvent)
                .where(AuthEvent.event_type == "admin_bootstrap_completed")
            )
            == 1
        )


def test_bootstrap_rejects_missing_user_and_never_creates_default_admin(db):
    factory = sessionmaker(bind=db.get_bind(), expire_on_commit=False)
    with pytest.raises(AdminBootstrapError, match="not found"):
        bootstrap_first_admin(factory, "missing-user")
    assert db.scalar(select(func.count()).select_from(User)) == 0

    inactive = User(
        username="inactive-user",
        display_name="Inactive",
        status="disabled",
    )
    db.add(inactive)
    db.commit()
    with pytest.raises(AdminBootstrapError, match="not active"):
        bootstrap_first_admin(factory, inactive.username)
    db.refresh(inactive)
    assert inactive.role == Role.USER.value
    assert db.scalar(select(func.count()).select_from(AuthEvent)) == 0


def test_concurrent_bootstrap_allows_at_most_one_administrator():
    engine, anchor = make_concurrent_engine()
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    usernames = [f"bootstrap-{index}" for index in range(6)]
    with factory() as db:
        db.add_all(
            [
                User(
                    username=username,
                    display_name=username,
                    status="active",
                )
                for username in usernames
            ]
        )
        db.commit()

    start = threading.Barrier(len(usernames))

    def attempt(username):
        start.wait()
        try:
            bootstrap_first_admin(factory, username)
            return True, None
        except (AdminBootstrapError, DomainError) as exc:
            return False, str(exc)
        except Exception as exc:  # pragma: no cover - assertion reports details
            return False, f"unexpected: {type(exc).__name__}: {exc}"

    try:
        with ThreadPoolExecutor(max_workers=len(usernames)) as pool:
            results = list(pool.map(attempt, usernames))
        assert sum(success for success, _error in results) == 1, results
        with factory() as db:
            assert (
                db.scalar(
                    select(func.count())
                    .select_from(User)
                    .where(User.role == Role.ADMIN.value)
                )
                == 1
            )
            assert (
                db.scalar(
                    select(func.count())
                    .select_from(AuthEvent)
                    .where(AuthEvent.event_type == "admin_bootstrap_completed")
                )
                == 1
            )
    finally:
        anchor.close()
        engine.dispose()


def test_concurrent_admin_demotion_preserves_one_active_admin():
    engine, anchor = make_concurrent_engine()
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    with factory() as db:
        first = User(
            username="admin-a",
            display_name="Admin A",
            status="active",
            role=Role.ADMIN.value,
        )
        second = User(
            username="admin-b",
            display_name="Admin B",
            status="active",
            role=Role.ADMIN.value,
        )
        db.add_all([first, second])
        db.commit()
        first_id, second_id = first.id, second.id

    start = threading.Barrier(2)

    def demote(actor_id, target_id):
        with factory() as db:
            actor = db.get(User, actor_id)
            assert actor is not None
            start.wait()
            try:
                AdminService(db).update_user(
                    actor, target_id, role=Role.USER.value
                )
                db.commit()
                return True, None
            except (DomainError, AdminBootstrapError) as exc:
                db.rollback()
                return False, str(exc)
            except Exception as exc:  # pragma: no cover - assertion reports details
                db.rollback()
                return False, f"unexpected: {type(exc).__name__}: {exc}"

    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = [
                pool.submit(demote, first_id, second_id),
                pool.submit(demote, second_id, first_id),
            ]
            outcomes = [result.result() for result in results]
        assert sum(success for success, _error in outcomes) == 1, outcomes
        with factory() as db:
            assert (
                db.scalar(
                    select(func.count())
                    .select_from(User)
                    .where(
                        User.role == Role.ADMIN.value,
                        User.status == "active",
                    )
                )
                == 1
            )
            event = db.scalar(
                select(AuthEvent).where(
                    AuthEvent.event_type == "user_role_changed"
                )
            )
            assert event is not None
            assert event.actor_user_id != event.user_id
            assert event.detail_json == {
                "old_role": "admin",
                "new_role": "user",
            }
    finally:
        anchor.close()
        engine.dispose()
