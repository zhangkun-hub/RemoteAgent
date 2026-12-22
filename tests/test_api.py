import asyncio
import hashlib
from uuid import uuid4

from httpx import ASGITransport, AsyncClient

from backend.api.dependencies import get_current_user
from backend.main import app
from backend.services.task_state_machine import append_event
from backend.settings import Settings
from backend.storage.database import get_db
from backend.storage.models import Task, User
from backend.storage.models.base import utc_now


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
                me = await client.get("/api/auth/me")
                headers = {"X-CSRF-Token": me.json()["csrf_token"]}
                sessions = await client.get("/api/sessions")
                invalid_task = await client.post("/api/tasks", json={"project_id": str(uuid4()), "session_id": str(uuid4()), "agent_type": "shell", "task_type": "x", "description": "bad"}, headers=headers)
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
                me = await client.get("/api/auth/me")
                headers = {"X-CSRF-Token": me.json()["csrf_token"]}
                created = await client.post("/api/tasks", json={"project_id": str(project.id), "session_id": str(remote_session.id), "agent_type": "claude_code", "task_type": "analysis", "description": "Review project"}, headers=headers)
                task = created.json()
                events = await client.get(f"/api/tasks/{task['id']}/events?after_sequence=0")
                approvals = await client.get("/api/approvals?status=pending")
                decided = await client.post(f"/api/approvals/{approvals.json()[0]['id']}/approve", json={"reason": "Reviewed"}, headers=headers)
                final_task = await client.get(f"/api/tasks/{task['id']}")
                return created, events, approvals, decided, final_task
        created, events, approvals, decided, final_task = asyncio.run(request())
        assert created.status_code == 201 and created.json()["status"] == "pending_approval"
        assert "final_answer" not in created.json()
        assert "final_answer_truncated" not in created.json()
        assert [event["sequence"] for event in events.json()] == [1, 2, 3]
        assert approvals.status_code == 200 and len(approvals.json()) == 1
        assert decided.status_code == 200 and decided.json()["status"] == "approved"
        assert final_task.json()["status"] == "queued"
        assert final_task.json()["final_answer"] is None
        assert final_task.json()["final_answer_truncated"] is False
    finally:
        app.dependency_overrides.clear()


def _development_override(user, db, monkeypatch):
    from backend.api import dependencies

    monkeypatch.setattr(
        dependencies,
        "get_settings",
        lambda: Settings(
            development_auth_enabled=True,
            development_user_id=str(user.id),
            app_env="development",
        ),
    )

    def override_db():
        yield db
        db.commit()

    app.dependency_overrides[get_db] = override_db


def test_task_detail_returns_final_answer_but_list_omits_it(
    db, user, project, remote_session, monkeypatch
):
    _development_override(user, db, monkeypatch)
    task = Task(
        user=user,
        project=project,
        session=remote_session,
        task_type="agent_task",
        description="Persist answer",
        status="succeeded",
        priority=5,
        queued_at=utc_now(),
        started_at=utc_now(),
        finished_at=utc_now(),
        result_summary="compact summary",
        final_answer="complete " * 500,
        final_answer_truncated=True,
        policy_decision_required=False,
    )
    historical = Task(
        user=user,
        project=project,
        session=remote_session,
        task_type="agent_task",
        description="Historical task",
        status="failed",
        priority=5,
        queued_at=utc_now(),
        started_at=utc_now(),
        finished_at=utc_now(),
        result_summary="historical summary",
        policy_decision_required=False,
    )
    running = Task(
        user=user,
        project=project,
        session=remote_session,
        task_type="agent_task",
        description="Running cancel response",
        status="running",
        priority=5,
        queued_at=utc_now(),
        started_at=utc_now(),
        final_answer="not returned by compact cancel response",
        policy_decision_required=False,
    )
    db.add_all([task, historical, running])
    db.commit()
    try:
        async def request():
            async with AsyncClient(
                transport=ASGITransport(app=app),
                base_url="http://test",
            ) as client:
                me = await client.get("/api/auth/me")
                headers = {"X-CSRF-Token": me.json()["csrf_token"]}
                detail = await client.get(f"/api/tasks/{task.id}")
                history = await client.get(f"/api/tasks/{historical.id}")
                listed = await client.get("/api/tasks?limit=100")
                cancelled = await client.post(
                    f"/api/tasks/{running.id}/cancel",
                    headers=headers,
                )
                return detail, history, listed, cancelled

        detail, history, listed, cancelled = asyncio.run(request())
        assert detail.status_code == 200
        assert detail.json()["final_answer"] == task.final_answer
        assert detail.json()["final_answer_truncated"] is True
        assert history.status_code == 200
        assert history.json()["final_answer"] is None
        assert history.json()["final_answer_truncated"] is False
        assert history.json()["result_summary"] == "historical summary"
        assert listed.status_code == 200
        assert all(
            "final_answer" not in item
            and "final_answer_truncated" not in item
            for item in listed.json()
        )
        assert cancelled.status_code == 200
        assert cancelled.json()["status"] == "running"
        assert "final_answer" not in cancelled.json()
        assert "final_answer_truncated" not in cancelled.json()
    finally:
        app.dependency_overrides.clear()


def test_task_detail_final_answer_preserves_owner_isolation(
    db, user, other_user, project, remote_session, monkeypatch
):
    _development_override(user, db, monkeypatch)
    task = Task(
        user=user,
        project=project,
        session=remote_session,
        task_type="agent_task",
        description="Private answer",
        status="succeeded",
        priority=5,
        queued_at=utc_now(),
        started_at=utc_now(),
        finished_at=utc_now(),
        final_answer="private final answer",
        policy_decision_required=False,
    )
    db.add(task)
    db.commit()
    app.dependency_overrides[get_current_user] = lambda: other_user
    try:
        async def request():
            async with AsyncClient(
                transport=ASGITransport(app=app),
                base_url="http://test",
            ) as client:
                return await client.get(f"/api/tasks/{task.id}")

        response = asyncio.run(request())
        assert response.status_code == 404
        assert "private final answer" not in response.text
    finally:
        app.dependency_overrides.clear()


def test_events_api_returns_validation_spec_metadata(db, user, project, remote_session, monkeypatch):
    _development_override(user, db, monkeypatch)
    try:
        async def request():
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
                me = await client.get("/api/auth/me")
                headers = {"X-CSRF-Token": me.json()["csrf_token"]}
                created = await client.post(
                    "/api/tasks",
                    json={
                        "project_id": str(project.id),
                        "session_id": str(remote_session.id),
                        "agent_type": "codex",
                        "task_type": "agent_task",
                        "description": "Inspect",
                        "validation": {
                            "version": 1,
                            "mode": "all",
                            "rules": [
                                {"id": "probe_id", "type": "contains", "value": "RA-2026-001"}
                            ],
                        },
                    },
                    headers=headers,
                )
                events = await client.get(
                    f"/api/tasks/{created.json()['id']}/events?after_sequence=0&limit=200"
                )
                return created, events

        created, events = asyncio.run(request())
        assert created.status_code == 201
        payload = events.json()
        assert [event["event_type"] for event in payload] == [
            "task.created",
            "task.policy_decision",
            "task.approval_requested",
            "task.validation_spec",
        ]
        assert [event["sequence"] for event in payload] == [1, 2, 3, 4]
        spec = payload[-1]["metadata_json"]
        assert spec["version"] == 1
        assert spec["validator_version"] == "r5-1"
        assert spec["rules"][0] == {
            "id": "probe_id",
            "type": "contains",
            "value": "RA-2026-001",
            "case_sensitive": True,
            "normalize_whitespace": False,
        }
    finally:
        app.dependency_overrides.clear()


def test_events_api_omits_validation_spec_when_not_requested(
    db, user, project, remote_session, monkeypatch
):
    _development_override(user, db, monkeypatch)
    try:
        async def request():
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
                me = await client.get("/api/auth/me")
                headers = {"X-CSRF-Token": me.json()["csrf_token"]}
                created = await client.post(
                    "/api/tasks",
                    json={
                        "project_id": str(project.id),
                        "session_id": str(remote_session.id),
                        "agent_type": "codex",
                        "task_type": "agent_task",
                        "description": "Inspect",
                    },
                    headers=headers,
                )
                events = await client.get(
                    f"/api/tasks/{created.json()['id']}/events?after_sequence=0&limit=200"
                )
                return events

        events = asyncio.run(request())
        assert events.status_code == 200
        assert all(event["event_type"] != "task.validation_spec" for event in events.json())
    finally:
        app.dependency_overrides.clear()


def test_events_api_exposes_execution_and_validation_reports(
    db, user, project, remote_session, monkeypatch
):
    execution_id = uuid4()
    job_id = uuid4()
    answer = "Probe ID is RA-2026-001"
    digest = "sha256:" + hashlib.sha256(answer.encode("utf-8")).hexdigest()

    task = Task(
        user=user,
        project=project,
        session=remote_session,
        task_type="agent_task",
        description="Inspect",
        status="failed",
        priority=5,
        queued_at=utc_now(),
        started_at=utc_now(),
        finished_at=utc_now(),
        policy_decision_required=False,
    )
    db.add(task)
    db.flush()
    append_event(
        db,
        task,
        "task.execution_result",
        "done",
        {
            "execution_id": str(execution_id),
            "job_id": str(job_id),
            "exit_code": 0,
            "succeeded": True,
            "final_answer_truncated": False,
            "final_answer_digest": digest,
        },
    )
    append_event(
        db,
        task,
        "task.validation_report",
        "Business validation failed",
        {
            "execution_id": str(execution_id),
            "job_id": str(job_id),
            "validator_version": "r5-1",
            "validation_status": "failed",
            "answer_digest": digest,
            "rule_results": [
                {"id": "probe_id", "status": "failed", "reason": "required text not found"}
            ],
            "error_code": None,
        },
    )
    db.commit()

    _development_override(user, db, monkeypatch)
    try:
        async def request():
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
                return await client.get(f"/api/tasks/{task.id}/events?after_sequence=0&limit=200")

        response = asyncio.run(request())
        assert response.status_code == 200
        payload = response.json()
        execution = next(e for e in payload if e["event_type"] == "task.execution_result")
        report = next(e for e in payload if e["event_type"] == "task.validation_report")
        assert execution["metadata_json"]["execution_id"] == str(execution_id)
        assert execution["metadata_json"]["job_id"] == str(job_id)
        assert execution["metadata_json"]["final_answer_digest"] == digest
        assert "final_answer" not in execution["metadata_json"]
        assert report["metadata_json"]["validation_status"] == "failed"
        assert report["metadata_json"]["rule_results"][0]["status"] == "failed"
        assert answer not in str(payload)
    finally:
        app.dependency_overrides.clear()


def test_events_api_enforces_owner_isolation(
    db, user, other_user, project, remote_session, monkeypatch
):
    _development_override(user, db, monkeypatch)
    try:
        async def create():
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
                me = await client.get("/api/auth/me")
                headers = {"X-CSRF-Token": me.json()["csrf_token"]}
                created = await client.post(
                    "/api/tasks",
                    json={
                        "project_id": str(project.id),
                        "session_id": str(remote_session.id),
                        "agent_type": "codex",
                        "task_type": "agent_task",
                        "description": "Inspect",
                    },
                    headers=headers,
                )
                return created.json()["id"]

        created_id = asyncio.run(create())
        app.dependency_overrides[get_current_user] = lambda: other_user

        async def request():
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
                return await client.get(f"/api/tasks/{created_id}/events?after_sequence=0")

        response = asyncio.run(request())
        assert response.status_code == 404
    finally:
        app.dependency_overrides.clear()


def test_events_api_missing_task_returns_404(db, user, monkeypatch):
    _development_override(user, db, monkeypatch)
    try:
        async def request():
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
                return await client.get(f"/api/tasks/{uuid4()}/events?after_sequence=0")

        response = asyncio.run(request())
        assert response.status_code == 404
    finally:
        app.dependency_overrides.clear()
