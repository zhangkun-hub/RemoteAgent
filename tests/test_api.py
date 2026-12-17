import asyncio
from uuid import uuid4

from httpx import ASGITransport, AsyncClient

from backend.api.dependencies import get_current_user
from backend.main import app
from backend.settings import Settings
from backend.storage.database import get_db
from backend.storage.models import User


def test_api_rejects_requests_when_auth_is_not_configured(db, monkeypatch):
    from backend.api import dependencies
    monkeypatch.setattr(dependencies, "get_settings", lambda: Settings(development_auth_enabled=False))

    def override_db():
        yield db
        db.commit()

    app.dependency_overrides[get_db] = override_db
    try:
        async def request():
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
                return await client.get("/api/sessions")
        response = asyncio.run(request())
        assert response.status_code == 401
        assert response.json() == {"detail": "Authentication is not configured"}
    finally:
        app.dependency_overrides.clear()


def test_api_uses_fixed_development_identity_and_validates_input(db, user, monkeypatch):
    from backend.api import dependencies
    monkeypatch.setattr(dependencies, "get_settings", lambda: Settings(development_auth_enabled=True, development_user_id=str(user.id), app_env="development"))

    def override_db():
        yield db
        db.commit()

    app.dependency_overrides[get_db] = override_db
    try:
        async def request():
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
                sessions = await client.get("/api/sessions")
                invalid_task = await client.post("/api/tasks", json={"project_id": str(uuid4()), "session_id": str(uuid4()), "agent_type": "shell", "task_type": "x", "description": "bad"})
                return sessions, invalid_task
        sessions, invalid_task = asyncio.run(request())
        assert sessions.status_code == 200 and sessions.json() == []
        assert invalid_task.status_code == 422
    finally:
        app.dependency_overrides.clear()


def test_task_and_approval_api_flow(db, user, project, remote_session, monkeypatch):
    from backend.api import dependencies
    monkeypatch.setattr(dependencies, "get_settings", lambda: Settings(development_auth_enabled=True, development_user_id=str(user.id), app_env="development"))

    def override_db():
        yield db
        db.commit()

    app.dependency_overrides[get_db] = override_db
    try:
        async def request():
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
                created = await client.post("/api/tasks", json={"project_id": str(project.id), "session_id": str(remote_session.id), "agent_type": "claude_code", "task_type": "analysis", "description": "Review project"})
                task = created.json()
                events = await client.get(f"/api/tasks/{task['id']}/events?after_sequence=0")
                approvals = await client.get("/api/approvals?status=pending")
                decided = await client.post(f"/api/approvals/{approvals.json()[0]['id']}/approve", json={"reason": "Reviewed"})
                final_task = await client.get(f"/api/tasks/{task['id']}")
                return created, events, approvals, decided, final_task
        created, events, approvals, decided, final_task = asyncio.run(request())
        assert created.status_code == 201 and created.json()["status"] == "pending_approval"
        assert [event["sequence"] for event in events.json()] == [1, 2]
        assert approvals.status_code == 200 and len(approvals.json()) == 1
        assert decided.status_code == 200 and decided.json()["status"] == "approved"
        assert final_task.json()["status"] == "queued"
    finally:
        app.dependency_overrides.clear()
