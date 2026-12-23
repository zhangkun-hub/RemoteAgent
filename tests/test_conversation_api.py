import asyncio
from datetime import timedelta
from uuid import UUID, uuid4

from httpx import ASGITransport, AsyncClient
import pytest
from sqlalchemy import func, select, update
from sqlalchemy.orm import Session

from backend.main import app
from backend.services.auth_service import AuthService
from backend.services.conversation_message_service import (
    ConversationMessageService,
)
from backend.services.conversation_service import ConversationService
from backend.services.conversation_workspace_service import (
    ConversationWorkspaceService,
)
from backend.services.errors import DomainError
from backend.settings import Settings
from backend.storage.database import get_db
from backend.storage.models import (
    Approval,
    AuthSession,
    ChannelConnector,
    ChannelIdentity,
    ConversationMessage,
    SessionRecord,
    Task,
)
from backend.storage.models.base import utc_now


def _install_api(db, monkeypatch, user_id):
    from backend.api import dependencies

    monkeypatch.setattr(
        dependencies,
        "get_settings",
        lambda: Settings(
            development_auth_enabled=True,
            development_user_id=str(user_id),
            app_env="development",
        ),
    )

    def override_db():
        yield db
        db.commit()

    app.dependency_overrides[get_db] = override_db


def _request(callback):
    async def run():
        async with AsyncClient(
            transport=ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            return await callback(client)

    return asyncio.run(run())


def test_conversation_api_requires_authentication(db, monkeypatch):
    from backend.api import dependencies

    monkeypatch.setattr(
        dependencies,
        "get_settings",
        lambda: Settings(development_auth_enabled=False),
    )

    def override_db():
        yield db
        db.commit()

    app.dependency_overrides[get_db] = override_db
    try:
        response = _request(
            lambda client: client.get("/api/conversations")
        )
        assert response.status_code == 401
    finally:
        app.dependency_overrides.clear()


def test_conversation_api_write_endpoints_require_csrf(
    db,
    user,
    monkeypatch,
):
    _install_api(db, monkeypatch, user.id)
    try:
        response = _request(
            lambda client: client.post(
                "/api/conversations",
                json={"title": "No token"},
            )
        )
        assert response.status_code == 403
        assert response.json() == {
            "detail": "CSRF token missing or invalid"
        }
    finally:
        app.dependency_overrides.clear()


def test_conversation_api_crud_and_message_flow(
    db,
    user,
    project,
    remote_session,
    monkeypatch,
):
    _install_api(db, monkeypatch, user.id)
    try:
        async def flow(client):
            me = await client.get("/api/auth/me")
            headers = {"X-CSRF-Token": me.json()["csrf_token"]}
            created = await client.post(
                "/api/conversations",
                json={"title": "API Conversation"},
                headers=headers,
            )
            conversation = created.json()
            listed = await client.get("/api/conversations")
            detail = await client.get(
                f"/api/conversations/{conversation['id']}"
            )
            payload = {
                "project_id": str(project.id),
                "session_id": str(remote_session.id),
                "content": "Inspect the architecture read-only",
                "client_message_id": "api-client-1",
            }
            sent = await client.post(
                f"/api/conversations/{conversation['id']}/messages",
                json=payload,
                headers=headers,
            )
            messages = await client.get(
                f"/api/conversations/{conversation['id']}/messages"
                "?after_sequence=0&limit=200"
            )
            replay = await client.post(
                f"/api/conversations/{conversation['id']}/messages",
                json=payload,
                headers=headers,
            )
            conflict = await client.post(
                f"/api/conversations/{conversation['id']}/messages",
                json={**payload, "content": "changed content"},
                headers=headers,
            )
            busy = await client.post(
                f"/api/conversations/{conversation['id']}/messages",
                json={
                    **payload,
                    "content": "another turn",
                    "client_message_id": "api-client-2",
                },
                headers=headers,
            )
            busy_archive = await client.post(
                f"/api/conversations/{conversation['id']}/archive",
                headers=headers,
            )
            return (
                created,
                listed,
                detail,
                sent,
                messages,
                replay,
                conflict,
                busy,
                busy_archive,
            )

        (
            created,
            listed,
            detail,
            sent,
            messages,
            replay,
            conflict,
            busy,
            busy_archive,
        ) = _request(flow)
        assert created.status_code == 201
        conversation = created.json()
        assert conversation["status"] == "active"
        assert listed.status_code == 200
        assert [item["id"] for item in listed.json()] == [
            conversation["id"]
        ]
        assert detail.status_code == 200
        assert detail.json()["id"] == conversation["id"]

        assert sent.status_code == 201
        turn = sent.json()
        assert turn["conversation_id"] == conversation["id"]
        assert turn["user_message"]["sequence"] == 1
        assert turn["assistant_message"]["sequence"] == 2
        assert turn["assistant_message"]["status"] == "pending"
        assert turn["task_status"] == "pending_approval"
        assert turn["approval_status"] == "pending"
        assert turn["user_message"]["task_id"] == turn["task_id"]
        assert "metadata" in turn["user_message"]

        assert messages.status_code == 200
        assert [item["sequence"] for item in messages.json()] == [1, 2]
        assert replay.status_code == 200
        assert replay.json()["task_id"] == turn["task_id"]
        assert conflict.status_code == 409
        assert conflict.json() == {"detail": "idempotency_conflict"}
        assert busy.status_code == 409
        assert busy.json() == {"detail": "conversation_busy"}
        assert busy_archive.status_code == 409
        assert busy_archive.json() == {"detail": "conversation_busy"}
        assert db.scalar(select(func.count()).select_from(Task)) == 1
        assert db.scalar(select(func.count()).select_from(Approval)) == 1
        assert db.scalar(
            select(func.count()).select_from(ConversationMessage)
        ) == 2
    finally:
        app.dependency_overrides.clear()


def test_conversation_api_channel_binding_lifecycle(
    db,
    user,
    monkeypatch,
):
    connector = ChannelConnector(
        channel_type="wecom",
        enabled=True,
        bot_id=f"api-bot-{uuid4().hex}",
        secret_target=f"RemoteAgent/Channels/WeCom/{uuid4()}",
    )
    db.add(connector)
    db.flush()
    identity = ChannelIdentity(
        connector_id=connector.id,
        platform_user_id=f"api-platform-{uuid4().hex}",
        user_id=user.id,
    )
    db.add(identity)
    db.commit()
    _install_api(db, monkeypatch, user.id)
    try:
        async def flow(client):
            me = await client.get("/api/auth/me")
            headers = {"X-CSRF-Token": me.json()["csrf_token"]}
            conversation = await client.post(
                "/api/conversations",
                json={"title": "Bound API conversation"},
                headers=headers,
            )
            conversation_id = conversation.json()["id"]
            created = await client.post(
                (
                    f"/api/conversations/{conversation_id}"
                    "/channel-bindings"
                ),
                json={
                    "connector_id": str(connector.id),
                    "identity_id": str(identity.id),
                },
                headers=headers,
            )
            assert created.status_code == 201
            binding = created.json()
            assert binding["status"] == "active"
            assert binding["conversation_type"] == "direct"
            assert binding["identity_id"] == str(identity.id)
            listed = await client.get(
                f"/api/conversations/{conversation_id}/channel-bindings"
            )
            assert listed.status_code == 200
            assert [item["id"] for item in listed.json()] == [
                binding["id"]
            ]
            revoked = await client.post(
                (
                    f"/api/conversations/{conversation_id}"
                    f"/channel-bindings/{binding['id']}/revoke"
                ),
                headers=headers,
            )
            assert revoked.status_code == 200
            assert revoked.json()["status"] == "archived"

        _request(flow)
    finally:
        app.dependency_overrides.clear()


def test_conversation_api_archive_and_archived_append_rejection(
    db,
    user,
    project,
    remote_session,
    monkeypatch,
):
    _install_api(db, monkeypatch, user.id)
    try:
        async def flow(client):
            me = await client.get("/api/auth/me")
            headers = {"X-CSRF-Token": me.json()["csrf_token"]}
            created = await client.post(
                "/api/conversations",
                json={"title": "Empty conversation"},
                headers=headers,
            )
            conversation_id = created.json()["id"]
            archived = await client.post(
                f"/api/conversations/{conversation_id}/archive",
                headers=headers,
            )
            append = await client.post(
                f"/api/conversations/{conversation_id}/messages",
                json={
                    "project_id": str(project.id),
                    "session_id": str(remote_session.id),
                    "content": "Should fail",
                    "client_message_id": "archived",
                },
                headers=headers,
            )
            return archived, append

        archived, append = _request(flow)
        assert archived.status_code == 200
        assert archived.json()["status"] == "archived"
        assert append.status_code == 409
        assert append.json() == {"detail": "conversation_archived"}
        assert db.scalar(
            select(func.count()).select_from(ConversationMessage)
        ) == 0
        assert db.scalar(select(func.count()).select_from(Task)) == 0
    finally:
        app.dependency_overrides.clear()


def test_conversation_api_owner_isolation_uses_404(
    db,
    user,
    other_user,
    project,
    remote_session,
    monkeypatch,
):
    created = ConversationService(db).create(user, title="Private")
    _install_api(db, monkeypatch, other_user.id)
    try:
        async def flow(client):
            me = await client.get("/api/auth/me")
            headers = {"X-CSRF-Token": me.json()["csrf_token"]}
            detail = await client.get(
                f"/api/conversations/{created.id}"
            )
            listed = await client.get("/api/conversations")
            messages = await client.get(
                f"/api/conversations/{created.id}/messages"
            )
            append = await client.post(
                f"/api/conversations/{created.id}/messages",
                json={
                    "project_id": str(project.id),
                    "session_id": str(remote_session.id),
                    "content": "unauthorized",
                    "client_message_id": "unauthorized",
                },
                headers=headers,
            )
            archive = await client.post(
                f"/api/conversations/{created.id}/archive",
                headers=headers,
            )
            return detail, listed, messages, append, archive

        detail, listed, messages, append, archive = _request(flow)
        assert detail.status_code == 404
        assert listed.status_code == 200
        assert listed.json() == []
        assert messages.status_code == 404
        assert append.status_code == 404
        assert archive.status_code == 404
        assert append.json() == {"detail": "Conversation not found"}
    finally:
        app.dependency_overrides.clear()


def test_conversation_api_validates_pagination_and_session_match(
    db,
    user,
    project,
    remote_session,
    monkeypatch,
):
    created = ConversationService(db).create(user)
    _install_api(db, monkeypatch, user.id)
    try:
        async def flow(client):
            me = await client.get("/api/auth/me")
            headers = {"X-CSRF-Token": me.json()["csrf_token"]}
            bad_page = await client.get(
                "/api/conversations?limit=0"
            )
            bad_messages_page = await client.get(
                f"/api/conversations/{created.id}/messages?limit=201"
            )
            mismatch = await client.post(
                f"/api/conversations/{created.id}/messages",
                json={
                    "project_id": str(uuid4()),
                    "session_id": str(remote_session.id),
                    "content": "bad target",
                    "client_message_id": "bad-target",
                },
                headers=headers,
            )
            return bad_page, bad_messages_page, mismatch

        bad_page, bad_messages_page, mismatch = _request(flow)
        assert bad_page.status_code == 422
        assert bad_messages_page.status_code == 422
        assert mismatch.status_code == 404
        assert db.scalar(
            select(func.count()).select_from(ConversationMessage)
        ) == 0
    finally:
        app.dependency_overrides.clear()


def test_conversation_messages_get_is_strictly_read_only(
    db,
    user,
    other_user,
    project,
    remote_session,
    monkeypatch,
):
    _install_api(db, monkeypatch, user.id)

    def snapshots(conversation_id):
        db.expire_all()
        messages = list(
            db.scalars(
                select(ConversationMessage)
                .where(
                    ConversationMessage.conversation_id
                    == conversation_id
                )
                .order_by(ConversationMessage.sequence)
                .execution_options(populate_existing=True)
            )
        )
        task = db.scalar(
            select(Task)
            .where(Task.id == turn_task_id)
            .execution_options(populate_existing=True)
        )
        return (
            [
                (
                    item.id,
                    item.sequence,
                    item.role,
                    item.status,
                    item.content,
                    item.metadata_json,
                    item.updated_at,
                )
                for item in messages
            ],
            (
                task.status,
                task.final_answer,
                task.result_summary,
                task.updated_at,
            ),
        )

    turn_task_id = None
    try:
        async def create_turn(client):
            me = await client.get("/api/auth/me")
            headers = {"X-CSRF-Token": me.json()["csrf_token"]}
            created = await client.post(
                "/api/conversations",
                json={"title": "Read only GET"},
                headers=headers,
            )
            conversation_id = created.json()["id"]
            sent = await client.post(
                f"/api/conversations/{conversation_id}/messages",
                json={
                    "project_id": str(project.id),
                    "session_id": str(remote_session.id),
                    "content": "Active turn",
                    "client_message_id": "read-only-get",
                },
                headers=headers,
            )
            return conversation_id, sent.json()["task_id"]

        conversation_id_text, task_id_text = _request(create_turn)
        conversation_id = UUID(conversation_id_text)
        turn_task_id = UUID(task_id_text)
        db.expire_all()

        def unexpected_reconciliation(*_args, **_kwargs):
            raise AssertionError("GET invoked reconciliation")

        monkeypatch.setattr(
            ConversationMessageService,
            "reconcile_pending_assistant_messages",
            unexpected_reconciliation,
        )
        monkeypatch.setattr(
            ConversationMessageService,
            "_reconcile_pending_for_conversation",
            unexpected_reconciliation,
        )

        active_before = snapshots(conversation_id)
        active_get = _request(
            lambda client: client.get(
                f"/api/conversations/{conversation_id}/messages"
            )
        )
        assert active_get.status_code == 200
        assert [item["status"] for item in active_get.json()] == [
            "completed",
            "pending",
        ]
        assert snapshots(conversation_id) == active_before

        db.execute(
            update(Task)
            .where(Task.id == turn_task_id)
            .values(status="failed")
        )
        db.commit()
        inconsistent_before = snapshots(conversation_id)
        assert inconsistent_before[0][1][3] == "pending"
        assert inconsistent_before[1][0] == "failed"

        inconsistent_get = _request(
            lambda client: client.get(
                f"/api/conversations/{conversation_id}/messages"
            )
        )
        assert inconsistent_get.status_code == 200
        assert inconsistent_get.json()[1]["status"] == "pending"
        assert inconsistent_get.json()[1]["content"] == ""
        assert snapshots(conversation_id) == inconsistent_before

        _install_api(db, monkeypatch, other_user.id)
        unauthorized_get = _request(
            lambda client: client.get(
                f"/api/conversations/{conversation_id}/messages"
            )
        )
        assert unauthorized_get.status_code == 404
    finally:
        app.dependency_overrides.clear()


def test_conversation_api_creates_projectless_turn_without_project_parameters(
    db,
    user,
    tmp_path,
    monkeypatch,
):
    from backend.services import conversation_message_service as message_module

    workspace_root = tmp_path / "workspaces"
    monkeypatch.setattr(
        message_module,
        "get_settings",
        lambda: Settings(
            app_env="development",
            worker_adapter="codex",
            codex_sandbox="read-only",
            conversation_workspace_root=str(workspace_root),
        ),
    )
    _install_api(db, monkeypatch, user.id)
    try:
        async def flow(client):
            me = await client.get("/api/auth/me")
            headers = {"X-CSRF-Token": me.json()["csrf_token"]}
            created = await client.post(
                "/api/conversations",
                json={"title": "Projectless API"},
                headers=headers,
            )
            conversation_id = created.json()["id"]
            sent = await client.post(
                f"/api/conversations/{conversation_id}/messages",
                json={
                    "content": "Inspect the workspace",
                    "client_message_id": "projectless-api",
                },
                headers=headers,
            )
            partial = await client.post(
                f"/api/conversations/{conversation_id}/messages",
                json={
                    "project_id": str(uuid4()),
                    "content": "Missing session id",
                    "client_message_id": "partial-context",
                },
                headers=headers,
            )
            task_detail = await client.get(
                f"/api/tasks/{sent.json()['task_id']}"
            )
            sessions = await client.get("/api/sessions?limit=100")
            projectless_session = next(
                item
                for item in sessions.json()
                if item["project_id"] is None
            )
            session_detail = await client.get(
                f"/api/sessions/{projectless_session['id']}"
            )
            return (
                UUID(conversation_id),
                sent,
                partial,
                task_detail,
                session_detail,
            )

        (
            conversation_id,
            sent,
            partial,
            task_detail,
            session_detail,
        ) = _request(flow)
        assert sent.status_code == 201
        assert partial.status_code == 422
        assert task_detail.status_code == 200
        assert task_detail.json()["project_id"] is None
        assert session_detail.status_code == 200
        assert session_detail.json()["project_id"] is None
        db.expire_all()
        session = db.scalar(
            select(SessionRecord).where(
                SessionRecord.conversation_id == conversation_id
            )
        )
        assert session is not None
        assert session.project_id is None
        assert session.workspace_root == str(
            (workspace_root / str(conversation_id)).resolve()
        )
        task = db.get(Task, UUID(sent.json()["task_id"]))
        assert task.project_id is None
        assert task.session_id == session.id
        assert db.scalar(
            select(func.count()).select_from(SessionRecord)
        ) == 1
    finally:
        app.dependency_overrides.clear()


def test_cookie_auth_touch_is_committed_before_workspace_filesystem_io(
    db,
    user,
    tmp_path,
    monkeypatch,
):
    from backend.api import csrf as csrf_module
    from backend.api import dependencies
    from backend.services import conversation_message_service as message_module

    settings = Settings(
        app_env="development",
        development_auth_enabled=False,
        auth_cookie_secure=False,
        auth_last_seen_update_seconds=0.0,
        conversation_workspace_root=str(tmp_path / "workspaces"),
    )
    monkeypatch.setattr(dependencies, "get_settings", lambda: settings)
    monkeypatch.setattr(csrf_module, "get_settings", lambda: settings)
    monkeypatch.setattr(message_module, "get_settings", lambda: settings)

    auth = AuthService(db, settings)
    token, auth_session = auth.create_session(user)
    auth_session_id = auth_session.id
    csrf_token = auth_session.csrf_token
    row = db.get(AuthSession, auth_session_id)
    old_last_seen = utc_now() - timedelta(minutes=10)
    row.last_seen_at = old_last_seen
    db.commit()
    first_conversation = ConversationService(db).create(user)
    failed_conversation = ConversationService(db).create(user)
    db.commit()

    observations = []
    observed_last_seen = []
    fail_workspace = [False]
    original_ensure = ConversationWorkspaceService.ensure_workspace
    original_preflight = (
        ConversationMessageService._preflight_projectless_turn
    )

    def persisted_last_seen():
        with Session(
            bind=db.get_bind(),
            autoflush=False,
            expire_on_commit=False,
        ) as check_db:
            return check_db.get(
                AuthSession,
                auth_session_id,
            ).last_seen_at

    def probing_preflight(service, *args, **kwargs):
        observations.append(service.db.in_transaction())
        observed_last_seen.append(persisted_last_seen())
        return original_preflight(service, *args, **kwargs)

    def controlled_ensure(service, conversation_id):
        if fail_workspace[0]:
            raise DomainError(503, "workspace_unavailable")
        return original_ensure(service, conversation_id)

    monkeypatch.setattr(
        ConversationWorkspaceService,
        "ensure_workspace",
        controlled_ensure,
    )
    monkeypatch.setattr(
        ConversationMessageService,
        "_preflight_projectless_turn",
        probing_preflight,
    )

    def override_db():
        request_db = Session(
            bind=db.get_bind(),
            autoflush=False,
            expire_on_commit=False,
        )
        try:
            yield request_db
            request_db.commit()
        except Exception:
            request_db.rollback()
            raise
        finally:
            request_db.close()

    app.dependency_overrides[get_db] = override_db
    try:
        async def request(conversation_id, client_message_id):
            async with AsyncClient(
                transport=ASGITransport(app=app),
                base_url="http://test",
            ) as client:
                return await client.post(
                    f"/api/conversations/{conversation_id}/messages",
                    json={
                        "content": "Inspect this workspace",
                        "client_message_id": client_message_id,
                    },
                    headers={
                        "Cookie": f"remoteagent_session={token}",
                        "X-CSRF-Token": csrf_token,
                    },
                )

        created = asyncio.run(
            request(first_conversation.id, "cookie-projectless")
        )
        assert created.status_code == 201
        assert observations == [False]
        assert observed_last_seen[0] > old_last_seen
        db.expire_all()
        assert db.scalar(
            select(func.count())
            .select_from(SessionRecord)
            .where(
                SessionRecord.conversation_id
                == first_conversation.id
            )
        ) == 1
        assert db.scalar(
            select(func.count())
            .select_from(Task)
            .join(
                SessionRecord,
                Task.session_id == SessionRecord.id,
            )
            .where(
                SessionRecord.conversation_id
                == first_conversation.id
            )
        ) == 1
        assert db.scalar(
            select(func.count())
            .select_from(ConversationMessage)
            .where(
                ConversationMessage.conversation_id
                == first_conversation.id
            )
        ) == 2
        assert db.scalar(
            select(func.count())
            .select_from(Approval)
            .join(Task, Approval.task_id == Task.id)
            .join(
                SessionRecord,
                Task.session_id == SessionRecord.id,
            )
            .where(
                SessionRecord.conversation_id
                == first_conversation.id
            )
        ) == 1

        row = db.get(AuthSession, auth_session_id)
        old_last_seen = utc_now() - timedelta(minutes=10)
        row.last_seen_at = old_last_seen
        db.commit()
        observations.clear()
        observed_last_seen.clear()
        fail_workspace[0] = True

        failed = asyncio.run(
            request(failed_conversation.id, "cookie-workspace-failure")
        )
        assert failed.status_code == 503
        assert failed.json() == {"detail": "workspace_unavailable"}
        assert observations == [False]
        assert observed_last_seen[0] > old_last_seen
        db.expire_all()
        assert db.scalar(
            select(func.count())
            .select_from(SessionRecord)
            .where(
                SessionRecord.conversation_id
                == failed_conversation.id
            )
        ) == 0
        assert db.scalar(
            select(func.count())
            .select_from(ConversationMessage)
            .where(
                ConversationMessage.conversation_id
                == failed_conversation.id
            )
        ) == 0
        assert db.scalar(
            select(func.count())
            .select_from(Task)
            .join(
                SessionRecord,
                Task.session_id == SessionRecord.id,
            )
            .where(
                SessionRecord.conversation_id
                == failed_conversation.id
            )
        ) == 0
        assert db.scalar(
            select(func.count())
            .select_from(Approval)
            .join(Task, Approval.task_id == Task.id)
            .join(
                SessionRecord,
                Task.session_id == SessionRecord.id,
            )
            .where(
                SessionRecord.conversation_id
                == failed_conversation.id
            )
        ) == 0
    finally:
        app.dependency_overrides.clear()


def test_cookie_auth_touch_failure_is_explicit_and_does_not_authenticate(
    tmp_path,
    monkeypatch,
):
    from types import SimpleNamespace

    from sqlalchemy import create_engine, event
    from sqlalchemy.orm import sessionmaker

    from backend.api import dependencies
    from backend.storage.models import AuthSession, Base, User

    engine = create_engine(
        f"sqlite:///{(tmp_path / 'auth-touch-failure.db').as_posix()}",
        connect_args={"check_same_thread": False},
    )

    @event.listens_for(engine, "connect")
    def configure(connection, _record):
        cursor = connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.execute("PRAGMA busy_timeout=50")
        cursor.close()

    Base.metadata.create_all(engine)
    factory = sessionmaker(
        bind=engine,
        autoflush=False,
        expire_on_commit=False,
    )
    settings = Settings(
        app_env="development",
        development_auth_enabled=False,
        auth_cookie_secure=False,
        auth_last_seen_update_seconds=0.0,
    )
    monkeypatch.setattr(dependencies, "get_settings", lambda: settings)
    try:
        with factory() as setup_db:
            user = User(
                username=f"locked-{uuid4().hex}",
                display_name="Locked Auth",
                status="active",
            )
            setup_db.add(user)
            setup_db.commit()
            token, auth_session = AuthService(
                setup_db,
                settings,
            ).create_session(user)
            setup_db.commit()
            auth_session_id = auth_session.id
            original_last_seen = auth_session.last_seen_at

        with engine.connect() as blocker:
            blocker.exec_driver_sql("BEGIN IMMEDIATE")
            try:
                with factory() as request_db:
                    request = SimpleNamespace(
                        cookies={
                            settings.auth_cookie_name: token,
                        }
                    )
                    with pytest.raises(DomainError) as error:
                        dependencies.get_current_auth_context(
                            request,
                            request_db,
                        )
                    assert error.value.status_code == 503
                    assert (
                        error.value.detail
                        == "Authentication state unavailable"
                    )
            finally:
                blocker.rollback()

        with factory() as check_db:
            row = check_db.get(AuthSession, auth_session_id)
            assert row.last_seen_at == original_last_seen
    finally:
        engine.dispose()
