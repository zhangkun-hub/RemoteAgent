from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import pytest
from alembic import command
from alembic.autogenerate import compare_metadata
from alembic.config import Config
from alembic.migration import MigrationContext
from sqlalchemy import create_engine, event, inspect, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from backend.storage.models import (
    Base,
    ChannelConnector,
    ChannelIdentity,
    ChannelInboundMessage,
    Conversation,
    ConversationChannelBinding,
    ConversationMessage,
    Project,
    SessionRecord,
    Task,
    User,
)
from backend.storage.models.base import utc_now


PREVIOUS_REVISION = "2f6b9c4d8e1a"
CONVERSATION_REVISION = "9c6a4e2b7d10"

_LEGACY_TABLES = (
    "users",
    "projects",
    "sessions",
    "tasks",
    "approvals",
    "task_events",
)


def _engine(path: Path):
    engine = create_engine(f"sqlite:///{path.as_posix()}")

    @event.listens_for(engine, "connect")
    def configure(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("PRAGMA busy_timeout=5000")

    return engine


def _configure_migration(connection):
    config = Config("alembic.ini")
    config.set_main_option("path_separator", "os")
    config.attributes["connection"] = connection
    return config


def _migrate(engine, revision: str, *, downgrade: bool = False) -> None:
    with engine.connect() as connection:
        config = _configure_migration(connection)
        if downgrade:
            command.downgrade(config, revision)
        else:
            command.upgrade(config, revision)
        assert (
            connection.execute(text("PRAGMA foreign_keys")).scalar_one() == 1
        )
        assert (
            connection.execute(text("PRAGMA foreign_key_check")).fetchall()
            == []
        )


def _timestamp() -> str:
    return datetime.now(UTC).replace(tzinfo=None).isoformat(sep=" ")


def _seed_legacy_rows(engine):
    now = _timestamp()
    ids = {
        "user": uuid4().hex,
        "project": uuid4().hex,
        "session": uuid4().hex,
        "task": uuid4().hex,
        "approval": uuid4().hex,
        "event": uuid4().hex,
    }
    with engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO users "
                "(id, username, display_name, password_hash, status, role, "
                "created_at, updated_at) "
                "VALUES (:id, :username, 'Legacy User', NULL, 'active', "
                "'user', :now, :now)"
            ),
            {
                "id": ids["user"],
                "username": f"legacy-{uuid4().hex[:8]}",
                "now": now,
            },
        )
        connection.execute(
            text(
                "INSERT INTO projects "
                "(id, owner_id, name, description, root_path, project_type, "
                "status, created_at, updated_at) "
                "VALUES (:id, :owner_id, :name, 'legacy project', "
                ":root_path, 'mapped', 'active', :now, :now)"
            ),
            {
                "id": ids["project"],
                "owner_id": ids["user"],
                "name": f"legacy-project-{uuid4().hex[:8]}",
                "root_path": f"D:/RemoteAgentData/legacy/{uuid4().hex}",
                "now": now,
            },
        )
        connection.execute(
            text(
                "INSERT INTO sessions "
                "(id, user_id, project_id, title, status, created_at, "
                "updated_at) "
                "VALUES (:id, :user_id, :project_id, 'legacy-session', "
                "'active', :now, :now)"
            ),
            {
                "id": ids["session"],
                "user_id": ids["user"],
                "project_id": ids["project"],
                "now": now,
            },
        )
        connection.execute(
            text(
                "INSERT INTO tasks "
                "(id, session_id, project_id, user_id, agent_type, task_type, "
                "description, status, priority, final_answer, "
                "final_answer_truncated, created_at, updated_at) "
                "VALUES (:id, :session_id, :project_id, :user_id, 'codex', "
                "'agent_task', 'legacy task', 'succeeded', 5, "
                "'legacy answer', 0, :now, :now)"
            ),
            {
                "id": ids["task"],
                "session_id": ids["session"],
                "project_id": ids["project"],
                "user_id": ids["user"],
                "now": now,
            },
        )
        connection.execute(
            text(
                "INSERT INTO approvals "
                "(id, task_id, approval_type, status, requested_by, "
                "request_details, created_at) "
                "VALUES (:id, :task_id, 'task_execution', 'approved', "
                ":requested_by, '{}', :now)"
            ),
            {
                "id": ids["approval"],
                "task_id": ids["task"],
                "requested_by": ids["user"],
                "now": now,
            },
        )
        connection.execute(
            text(
                "INSERT INTO task_events "
                "(id, task_id, sequence, event_type, content, created_at) "
                "VALUES (:id, :task_id, 1, 'task.created', "
                "'legacy event', :now)"
            ),
            {
                "id": ids["event"],
                "task_id": ids["task"],
                "now": now,
            },
        )
    return ids


def _legacy_snapshot(engine):
    inspector = inspect(engine)
    columns = {
        table: [item["name"] for item in inspector.get_columns(table)]
        for table in _LEGACY_TABLES
    }
    rows = {}
    with engine.connect() as connection:
        for table, names in columns.items():
            sql = (
                f"SELECT {', '.join(names)} FROM {table} ORDER BY id"
            )
            rows[table] = [
                dict(row._mapping)
                for row in connection.execute(text(sql))
            ]
    return columns, rows


def _seed_m4_basics(engine):
    suffix = uuid4().hex[:8]
    with Session(engine, expire_on_commit=False) as db:
        user = User(
            username=f"m4-user-{suffix}",
            display_name="M4 User",
            status="active",
        )
        project = Project(
            owner=user,
            name=f"m4-project-{suffix}",
            root_path=f"D:/RemoteAgentData/m4/{suffix}",
            project_type="mapped",
            status="active",
        )
        connector = ChannelConnector(
            channel_type="wecom",
            enabled=True,
            bot_id=f"m4-bot-{suffix}",
            secret_target=f"RemoteAgent/Channels/WeCom/{suffix}",
        )
        connector_other = ChannelConnector(
            channel_type="wecom",
            enabled=True,
            bot_id=f"m4-bot-other-{suffix}",
            secret_target=f"RemoteAgent/Channels/WeCom/{suffix}-other",
        )
        db.add_all([user, project, connector, connector_other])
        db.flush()
        identity = ChannelIdentity(
            connector_id=connector.id,
            platform_user_id=f"m4-platform-{suffix}",
            user_id=user.id,
        )
        identity_other = ChannelIdentity(
            connector_id=connector.id,
            platform_user_id=f"m4-platform-other-{suffix}",
            user_id=user.id,
        )
        identity_third = ChannelIdentity(
            connector_id=connector.id,
            platform_user_id=f"m4-platform-third-{suffix}",
            user_id=user.id,
        )
        db.add_all([identity, identity_other, identity_third])
        db.flush()
        inbound = ChannelInboundMessage(
            connector_id=connector.id,
            identity_id=identity.id,
            platform_message_id=f"m4-message-{suffix}",
            command_status="completed",
        )
        db.add(inbound)
        db.flush()
        conversation = Conversation(
            user_id=user.id,
            title="Conversation one",
            status="active",
        )
        conversation_two = Conversation(
            user_id=user.id,
            title="Conversation two",
            status="active",
        )
        db.add_all([conversation, conversation_two])
        db.flush()
        session = SessionRecord(
            user_id=user.id,
            project_id=None,
            conversation_id=conversation.id,
            workspace_root=f"D:/RemoteAgentData/Workspace/{conversation.id}",
            title="Projectless session",
            status="active",
        )
        db.add(session)
        db.flush()
        task_id = uuid4()
        db.execute(
            text(
                "INSERT INTO tasks "
                "(id, session_id, project_id, user_id, agent_type, task_type, "
                "description, status, priority, policy_decision_json, "
                "policy_decision_required, final_answer_truncated, "
                "created_at, updated_at) "
                "VALUES (:id, :session_id, NULL, :user_id, 'codex', "
                "'agent_task', 'M4 message task', 'queued', 5, NULL, 1, 0, "
                ":now, :now)"
            ),
            {
                "id": task_id.hex,
                "session_id": session.id.hex,
                "user_id": user.id.hex,
                "now": utc_now().replace(tzinfo=None),
            },
        )
        user_message = ConversationMessage(
            conversation_id=conversation.id,
            sequence=1,
            role="user",
            content="hello",
            status="completed",
            task_id=task_id,
            client_message_id="client-1",
            source_inbound_message_id=inbound.id,
        )
        assistant_message = ConversationMessage(
            conversation_id=conversation.id,
            sequence=2,
            role="assistant",
            content="",
            status="pending",
            task_id=task_id,
        )
        binding = ConversationChannelBinding(
            conversation_id=conversation.id,
            connector_id=connector.id,
            identity_id=identity.id,
            external_conversation_id=None,
            conversation_type="direct",
            status="active",
        )
        db.add_all([user_message, assistant_message, binding])
        db.commit()
        return {
            "user_id": user.id,
            "project_id": project.id,
            "connector_id": connector.id,
            "connector_other_id": connector_other.id,
            "identity_id": identity.id,
            "identity_other_id": identity_other.id,
            "identity_third_id": identity_third.id,
            "inbound_id": inbound.id,
            "conversation_id": conversation.id,
            "conversation_two_id": conversation_two.id,
            "session_id": session.id,
            "task_id": task_id,
            "binding_id": binding.id,
        }


def _expect_integrity(engine, factory, expected: str) -> None:
    with Session(engine) as db:
        db.add(factory())
        with pytest.raises(IntegrityError) as error:
            db.flush()
        assert expected in str(error.value.orig)
        db.rollback()


def _index_sql(engine, index_name: str) -> str:
    with engine.connect() as connection:
        sql = connection.execute(
            text(
                "SELECT sql FROM sqlite_master "
                "WHERE type='index' AND name=:name"
            ),
            {"name": index_name},
        ).scalar_one()
    assert isinstance(sql, str)
    return sql.lower()


def _conversation_metadata_context(connection):
    """Compare the historical M4 schema while ignoring the later HPC revision."""

    def include_object(_object, name, _type, _reflected, _compare_to):
        if _type == "table" and name == "hpc_jobs":
            return False
        if _type == "index" and name == "ix_tasks_execution_backend_status_created":
            return False
        if _type == "column" and name == "execution_backend":
            table = getattr(_object, "table", None)
            if getattr(table, "name", None) == "tasks":
                return False
        if _type in {"check_constraint", "constraint"} and name == "ck_tasks_execution_backend":
            return False
        return True

    return MigrationContext.configure(
        connection,
        opts={"include_object": include_object},
    )


def test_m4_upgrade_preserves_legacy_data_and_matches_orm(tmp_path: Path):
    engine = _engine(tmp_path / "m4-upgrade.db")
    try:
        _migrate(engine, PREVIOUS_REVISION)
        ids = _seed_legacy_rows(engine)
        old_columns, old_rows = _legacy_snapshot(engine)

        _migrate(engine, CONVERSATION_REVISION)

        inspector = inspect(engine)
        tables = set(inspector.get_table_names())
        assert {
            "conversations",
            "conversation_messages",
            "conversation_channel_bindings",
        } <= tables

        session_columns = {
            column["name"]: column
            for column in inspector.get_columns("sessions")
        }
        assert session_columns["project_id"]["nullable"] is True
        assert session_columns["conversation_id"]["nullable"] is True
        assert session_columns["workspace_root"]["nullable"] is True
        task_columns = {
            column["name"]: column for column in inspector.get_columns("tasks")
        }
        assert task_columns["project_id"]["nullable"] is True
        assert task_columns["session_id"]["nullable"] is False
        assert task_columns["user_id"]["nullable"] is False

        check_names = {
            table: {
                item["name"]
                for item in inspector.get_check_constraints(table)
            }
            for table in (
                "conversations",
                "conversation_messages",
                "conversation_channel_bindings",
                "sessions",
            )
        }
        assert "ck_conversations_status" in check_names["conversations"]
        assert {
            "ck_conversation_messages_role",
            "ck_conversation_messages_status",
            "ck_conversation_messages_content_shape",
            "ck_conversation_messages_source_role",
            "ck_conversation_messages_client_id_nonblank",
        } <= check_names["conversation_messages"]
        assert {
            "ck_conversation_channel_bindings_type",
            "ck_conversation_channel_bindings_status",
            "ck_conversation_channel_bindings_external_nonblank",
        } <= check_names["conversation_channel_bindings"]
        assert "ck_sessions_execution_context" in check_names["sessions"]

        session_fks = inspector.get_foreign_keys("sessions")
        assert any(
            fk["constrained_columns"] == ["conversation_id"]
            and fk["referred_table"] == "conversations"
            and fk["referred_columns"] == ["id"]
            and fk["options"].get("ondelete") == "RESTRICT"
            for fk in session_fks
        )
        binding_fks = inspector.get_foreign_keys(
            "conversation_channel_bindings"
        )
        assert any(
            fk["constrained_columns"] == ["identity_id", "connector_id"]
            and fk["referred_table"] == "channel_identities"
            and fk["referred_columns"] == ["id", "connector_id"]
            and fk["options"].get("ondelete") == "RESTRICT"
            for fk in binding_fks
        )

        with engine.connect() as connection:
            assert not compare_metadata(
                _conversation_metadata_context(connection),
                Base.metadata,
            )
            assert (
                connection.execute(
                    text("SELECT version_num FROM alembic_version")
                ).scalar_one()
                == CONVERSATION_REVISION
            )

        new_columns, new_rows = _legacy_snapshot(engine)
        for table in _LEGACY_TABLES:
            old_names = old_columns[table]
            projected = [
                {name: row[name] for name in old_names}
                for row in new_rows[table]
            ]
            assert projected == old_rows[table]
            assert set(old_names) <= set(new_columns[table])

        with engine.connect() as connection:
            sessions_new = connection.execute(
                text(
                    "SELECT project_id, conversation_id, workspace_root "
                    "FROM sessions WHERE id=:id"
                ),
                {"id": ids["session"]},
            ).one()
            assert sessions_new.project_id == ids["project"]
            assert sessions_new.conversation_id is None
            assert sessions_new.workspace_root is None
            task_project = connection.execute(
                text("SELECT project_id FROM tasks WHERE id=:id"),
                {"id": ids["task"]},
            ).scalar_one()
            assert task_project == ids["project"]
    finally:
        engine.dispose()


def test_m4_constraints_nullability_and_partial_unique_indexes(tmp_path: Path):
    engine = _engine(tmp_path / "m4-constraints.db")
    try:
        _migrate(engine, CONVERSATION_REVISION)
        ids = _seed_m4_basics(engine)

        assert _index_sql(
            engine, "uq_conversation_messages_client_id"
        ).startswith("create unique index")
        assert "where client_message_id is not null" in _index_sql(
            engine, "uq_conversation_messages_client_id"
        )
        assert "where source_inbound_message_id is not null" in _index_sql(
            engine, "uq_conversation_messages_source_inbound"
        )
        assert "where task_id is not null" in _index_sql(
            engine, "uq_conversation_messages_task_role"
        )
        assert "where status = 'active'" in _index_sql(
            engine, "uq_conversation_channel_direct_active"
        )
        assert "conversation_type = 'direct'" in _index_sql(
            engine, "uq_conversation_channel_direct_active"
        )
        external_index_sql = _index_sql(
            engine, "uq_conversation_channel_external_active"
        )
        assert "status = 'active'" in external_index_sql
        assert (
            "external_conversation_id is not null"
            in external_index_sql
        )

        with Session(engine, expire_on_commit=False) as db:
            project_session = SessionRecord(
                user_id=ids["user_id"],
                project_id=ids["project_id"],
                conversation_id=None,
                workspace_root=None,
                status="active",
            )
            db.add(project_session)
            db.commit()

        _expect_integrity(
            engine,
            lambda: SessionRecord(
                user_id=ids["user_id"],
                project_id=ids["project_id"],
                conversation_id=ids["conversation_id"],
                workspace_root="D:/RemoteAgentData/Workspace/invalid",
                status="active",
            ),
            "ck_sessions_execution_context",
        )
        _expect_integrity(
            engine,
            lambda: SessionRecord(
                user_id=ids["user_id"],
                project_id=None,
                conversation_id=None,
                workspace_root="D:/RemoteAgentData/Workspace/invalid",
                status="active",
            ),
            "ck_sessions_execution_context",
        )

        _expect_integrity(
            engine,
            lambda: ConversationMessage(
                conversation_id=ids["conversation_id"],
                sequence=1,
                role="assistant",
                content="duplicate sequence",
                status="completed",
            ),
            "conversation_messages.conversation_id, "
            "conversation_messages.sequence",
        )
        _expect_integrity(
            engine,
            lambda: ConversationMessage(
                conversation_id=ids["conversation_id"],
                sequence=10,
                role="user",
                content="duplicate client id",
                status="completed",
                client_message_id="client-1",
            ),
            "conversation_messages.conversation_id, "
            "conversation_messages.client_message_id",
        )
        _expect_integrity(
            engine,
            lambda: ConversationMessage(
                conversation_id=ids["conversation_id"],
                sequence=11,
                role="user",
                content="duplicate inbound",
                status="completed",
                source_inbound_message_id=ids["inbound_id"],
            ),
            "conversation_messages.source_inbound_message_id",
        )
        _expect_integrity(
            engine,
            lambda: ConversationMessage(
                conversation_id=ids["conversation_two_id"],
                sequence=1,
                role="user",
                content="duplicate task role",
                status="completed",
                task_id=ids["task_id"],
            ),
            "conversation_messages.task_id, conversation_messages.role",
        )
        _expect_integrity(
            engine,
            lambda: ConversationMessage(
                conversation_id=ids["conversation_two_id"],
                sequence=1,
                role="tool",
                content="unsupported role",
                status="completed",
            ),
            "ck_conversation_messages_role",
        )
        _expect_integrity(
            engine,
            lambda: ConversationChannelBinding(
                conversation_id=ids["conversation_two_id"],
                connector_id=ids["connector_id"],
                identity_id=ids["identity_id"],
                conversation_type="direct",
                status="active",
            ),
            "conversation_channel_bindings.connector_id, "
            "conversation_channel_bindings.identity_id",
        )

        with Session(engine, expire_on_commit=False) as db:
            binding = db.get(
                ConversationChannelBinding,
                ids["binding_id"],
            )
            assert binding is not None
            binding.status = "archived"
            db.commit()

        with Session(engine, expire_on_commit=False) as db:
            db.add(
                ConversationChannelBinding(
                    conversation_id=ids["conversation_two_id"],
                    connector_id=ids["connector_id"],
                    identity_id=ids["identity_id"],
                    conversation_type="direct",
                    status="active",
                )
            )
            db.flush()

            # Multiple NULL values do not collide in the partial unique indexes.
            db.add_all(
                [
                    ConversationMessage(
                        conversation_id=ids["conversation_two_id"],
                        sequence=2,
                        role="user",
                        content="first nullable key",
                        status="completed",
                    ),
                    ConversationMessage(
                        conversation_id=ids["conversation_two_id"],
                        sequence=3,
                        role="user",
                        content="second nullable key",
                        status="completed",
                    ),
                    ConversationMessage(
                        conversation_id=ids["conversation_two_id"],
                        sequence=4,
                        role="assistant",
                        content="completed",
                        status="completed",
                    ),
                    ConversationMessage(
                        conversation_id=ids["conversation_two_id"],
                        sequence=5,
                        role="assistant",
                        content="second completed",
                        status="completed",
                    ),
                    ConversationMessage(
                        conversation_id=ids["conversation_two_id"],
                        sequence=6,
                        role="user",
                        content="same client id different conversation",
                        status="completed",
                        client_message_id="client-1",
                    ),
                ]
            )
            db.commit()

        with Session(engine, expire_on_commit=False) as db:
            db.add(
                ConversationChannelBinding(
                    conversation_id=ids["conversation_id"],
                    connector_id=ids["connector_id"],
                    identity_id=ids["identity_other_id"],
                    external_conversation_id="external-thread-1",
                    conversation_type="direct",
                    status="active",
                )
            )
            db.commit()

        _expect_integrity(
            engine,
            lambda: ConversationChannelBinding(
                conversation_id=ids["conversation_two_id"],
                connector_id=ids["connector_id"],
                identity_id=ids["identity_third_id"],
                external_conversation_id="external-thread-1",
                conversation_type="direct",
                status="active",
            ),
            "conversation_channel_bindings.connector_id, "
            "conversation_channel_bindings.external_conversation_id",
        )

        _expect_integrity(
            engine,
            lambda: ConversationChannelBinding(
                conversation_id=ids["conversation_id"],
                connector_id=ids["connector_other_id"],
                identity_id=ids["identity_id"],
                conversation_type="direct",
                status="active",
            ),
            "FOREIGN KEY constraint failed",
        )
        _expect_integrity(
            engine,
            lambda: ConversationMessage(
                conversation_id=ids["conversation_two_id"],
                sequence=7,
                role="user",
                content="bad status",
                status="bogus",
            ),
            "ck_conversation_messages_status",
        )
        _expect_integrity(
            engine,
            lambda: ConversationChannelBinding(
                conversation_id=ids["conversation_id"],
                connector_id=ids["connector_id"],
                identity_id=ids["identity_other_id"],
                conversation_type="group",
                status="archived",
            ),
            "ck_conversation_channel_bindings_type",
        )

        with engine.connect() as connection:
            assert connection.execute(
                text("PRAGMA foreign_keys")
            ).scalar_one() == 1
            assert connection.execute(
                text("PRAGMA foreign_key_check")
            ).fetchall() == []
    finally:
        engine.dispose()


@pytest.mark.parametrize(
    "case",
    [
        "conversation",
        "message",
        "binding",
        "conversation_session",
        "workspace_session",
        "projectless_task",
    ],
)
def test_m4_downgrade_refuses_existing_m4_data(tmp_path: Path, case: str):
    engine = _engine(tmp_path / f"m4-guard-{case}.db")
    suffix = uuid4().hex[:8]
    try:
        _migrate(engine, CONVERSATION_REVISION)
        with Session(engine, expire_on_commit=False) as db:
            user = User(
                username=f"guard-{case}-{suffix}",
                display_name="Guard User",
                status="active",
            )
            db.add(user)
            db.flush()
            project = Project(
                owner=user,
                name=f"guard-project-{case}-{suffix}",
                root_path=f"D:/RemoteAgentData/guard/{case}/{suffix}",
                project_type="mapped",
                status="active",
            )
            conversation = (
                None
                if case == "projectless_task"
                else Conversation(
                    user=user,
                    title=f"guard-{case}",
                )
            )
            db.add_all(
                [project]
                + ([conversation] if conversation is not None else [])
            )
            db.flush()
            conversation_id = (
                conversation.id if conversation is not None else None
            )

            if case == "message":
                db.add(
                    ConversationMessage(
                        conversation_id=conversation.id,
                        sequence=1,
                        role="user",
                        content="hello",
                        status="completed",
                    )
                )
            elif case == "binding":
                connector = ChannelConnector(
                    channel_type="wecom",
                    enabled=True,
                    bot_id=f"guard-bot-{suffix}",
                    secret_target=f"RemoteAgent/Channels/WeCom/guard-{suffix}",
                )
                db.add(connector)
                db.flush()
                identity = ChannelIdentity(
                    connector_id=connector.id,
                    platform_user_id=f"guard-platform-{suffix}",
                    user_id=user.id,
                )
                db.add(identity)
                db.flush()
                db.add(
                    ConversationChannelBinding(
                        conversation_id=conversation.id,
                        connector_id=connector.id,
                        identity_id=identity.id,
                    )
                )
            elif case == "conversation_session":
                db.add(
                    SessionRecord(
                        user_id=user.id,
                        project_id=project.id,
                        conversation_id=conversation.id,
                        workspace_root=None,
                        status="active",
                    )
                )
            elif case == "workspace_session":
                db.add(
                    SessionRecord(
                        user_id=user.id,
                        project_id=None,
                        conversation_id=conversation.id,
                        workspace_root=(
                            f"D:/RemoteAgentData/Workspace/{conversation.id}"
                        ),
                        status="active",
                    )
                )
            elif case == "projectless_task":
                session = SessionRecord(
                    user_id=user.id,
                    project_id=project.id,
                    title="Project-backed session",
                    status="active",
                )
                db.add(session)
                db.flush()
                db.execute(
                    text(
                        "INSERT INTO tasks "
                        "(id, session_id, project_id, user_id, agent_type, "
                        "task_type, description, status, priority, "
                        "policy_decision_json, policy_decision_required, "
                        "final_answer_truncated, created_at, updated_at) "
                        "VALUES (:id, :session_id, NULL, :user_id, 'codex', "
                        "'agent_task', 'projectless task', 'queued', 5, NULL, "
                        "1, 0, :now, :now)"
                    ),
                    {
                        "id": uuid4().hex,
                        "session_id": session.id.hex,
                        "user_id": user.id.hex,
                        "now": utc_now().replace(tzinfo=None),
                    },
                )
            db.commit()
            user_id = user.id

        with engine.connect() as connection:
            config = _configure_migration(connection)
            with pytest.raises(
                RuntimeError,
                match="Cannot downgrade M4 conversation schema",
            ) as error:
                command.downgrade(config, PREVIOUS_REVISION)
            if case == "conversation":
                assert "conversations=1" in str(error.value)
            elif case == "message":
                assert "conversation_messages=1" in str(error.value)
            elif case == "binding":
                assert "conversation_channel_bindings=1" in str(
                    error.value
                )
            elif case in {
                "conversation_session",
                "workspace_session",
            }:
                assert "conversation_sessions=1" in str(error.value)
            elif case == "projectless_task":
                assert "projectless_tasks=1" in str(error.value)
            assert (
                connection.execute(
                    text("SELECT version_num FROM alembic_version")
                ).scalar_one()
                == CONVERSATION_REVISION
            )
            assert connection.execute(
                text("PRAGMA foreign_keys")
            ).scalar_one() == 1
            assert connection.execute(
                text("PRAGMA foreign_key_check")
            ).fetchall() == []
            assert connection.execute(
                text("SELECT COUNT(*) FROM users WHERE id=:id"),
                {"id": user_id.hex},
            ).scalar_one() == 1

        with Session(engine) as db:
            if conversation_id is not None:
                assert db.get(Conversation, conversation_id) is not None
            if case == "message":
                assert db.query(ConversationMessage).count() == 1
            elif case == "binding":
                assert (
                    db.query(ConversationChannelBinding).count() == 1
                )
            elif case in {"conversation_session", "workspace_session"}:
                assert db.query(SessionRecord).count() == 1
            elif case == "projectless_task":
                assert db.execute(
                    text(
                        "SELECT COUNT(*) FROM tasks "
                        "WHERE project_id IS NULL"
                    )
                ).scalar_one() == 1
    finally:
        engine.dispose()


def test_m4_downgrade_and_reupgrade_without_m4_data(tmp_path: Path):
    engine = _engine(tmp_path / "m4-downgrade.db")
    try:
        _migrate(engine, PREVIOUS_REVISION)
        _seed_legacy_rows(engine)
        old_columns, old_rows = _legacy_snapshot(engine)
        _migrate(engine, CONVERSATION_REVISION)

        _migrate(engine, PREVIOUS_REVISION, downgrade=True)

        inspector = inspect(engine)
        assert not {
            "conversations",
            "conversation_messages",
            "conversation_channel_bindings",
        } & set(inspector.get_table_names())
        session_columns = {
            item["name"]: item
            for item in inspector.get_columns("sessions")
        }
        assert "conversation_id" not in session_columns
        assert "workspace_root" not in session_columns
        assert session_columns["project_id"]["nullable"] is False
        task_columns = {
            item["name"]: item for item in inspector.get_columns("tasks")
        }
        assert task_columns["project_id"]["nullable"] is False
        assert "ck_sessions_execution_context" not in {
            item["name"]
            for item in inspector.get_check_constraints("sessions")
        }

        downgraded_columns, downgraded_rows = _legacy_snapshot(engine)
        for table in _LEGACY_TABLES:
            assert downgraded_columns[table] == old_columns[table]
            assert downgraded_rows[table] == old_rows[table]
        with engine.connect() as connection:
            assert (
                connection.execute(
                    text("SELECT version_num FROM alembic_version")
                ).scalar_one()
                == PREVIOUS_REVISION
            )

        _migrate(engine, CONVERSATION_REVISION)
        inspector = inspect(engine)
        assert {
            "conversations",
            "conversation_messages",
            "conversation_channel_bindings",
        } <= set(inspector.get_table_names())
        with engine.connect() as connection:
            assert not compare_metadata(
                _conversation_metadata_context(connection),
                Base.metadata,
            )
            assert (
                connection.execute(
                    text("SELECT version_num FROM alembic_version")
                ).scalar_one()
                == CONVERSATION_REVISION
            )

        restored_columns, restored_rows = _legacy_snapshot(engine)
        for table in _LEGACY_TABLES:
            assert set(old_columns[table]) <= set(restored_columns[table])
            projected = [
                {name: row[name] for name in old_columns[table]}
                for row in restored_rows[table]
            ]
            assert projected == old_rows[table]
    finally:
        engine.dispose()
