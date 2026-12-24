from datetime import UTC, datetime
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from alembic.autogenerate import compare_metadata
from alembic.migration import MigrationContext
from sqlalchemy import create_engine, event, inspect, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session
from sqlalchemy.pool import StaticPool

from backend.storage.models import Base, Project, User, Worker
from backend.storage.models.base import utc_now


PREVIOUS_REVISION = "e663574735dd"
WORKER_REVISION = "a8f3c2d9e4b1"
HISTORICAL_TASK_COLUMNS = {"final_answer", "final_answer_truncated"}
CONVERSATION_TABLES = {
    "conversations",
    "conversation_messages",
    "conversation_channel_bindings",
    "hpc_jobs",
}
CONVERSATION_INDEXES = {
    "ix_conversations_user_status_updated",
    "ix_conversations_user_last_message",
    "ix_conversation_messages_conversation_created",
    "ix_conversation_messages_task",
    "uq_conversation_messages_client_id",
    "uq_conversation_messages_source_inbound",
    "uq_conversation_messages_task_role",
    "uq_conversation_channel_direct_active",
    "uq_conversation_channel_external_active",
    "ix_conversation_channel_conversation",
    "ix_conversation_channel_connector",
    "ix_sessions_conversation_id",
}
CONVERSATION_CONSTRAINTS = {
    "ck_sessions_execution_context",
    "fk_sessions_conversation_id",
}


def _migrate(engine, revision: str, *, downgrade: bool = False) -> None:
    config = Config("alembic.ini")
    config.set_main_option("path_separator", "os")
    with engine.connect() as connection:
        config.attributes["connection"] = connection
        if downgrade:
            command.downgrade(config, revision)
        else:
            command.upgrade(config, revision)


def _worker_metadata_context(connection):
    """Compare the historical worker schema without later M3/M4 additions."""

    def include_object(_object, name, _type, _reflected, _compare_to):
        if isinstance(name, str):
            if _type == "table" and name in CONVERSATION_TABLES:
                return False
            if name.startswith(
                ("channel_", "ix_channel_", "uq_channel_")
            ):
                return False
            if name in CONVERSATION_INDEXES:
                return False
            if name in CONVERSATION_CONSTRAINTS:
                return False
            if _type == "column" and name in (
                HISTORICAL_TASK_COLUMNS
                | {"conversation_id", "workspace_root", "execution_backend"}
            ):
                return False
            if (
                _type == "index"
                and name == "ix_tasks_execution_backend_status_created"
            ):
                return False
            if (
                _type in {"check_constraint", "constraint"}
                and name == "ck_tasks_execution_backend"
            ):
                return False
            if _type == "column" and name == "project_id":
                table = getattr(_object, "table", None)
                if getattr(table, "name", None) in {"sessions", "tasks"}:
                    return False
        return True

    return MigrationContext.configure(
        connection,
        opts={"include_object": include_object},
    )


def test_worker_schema_migration_and_constraints():
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )

    @event.listens_for(engine, "connect")
    def enable_foreign_keys(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("PRAGMA busy_timeout=5000")

    try:
        _migrate(engine, PREVIOUS_REVISION)
        old_time = datetime.now(UTC).replace(tzinfo=None).isoformat(sep=" ")
        with engine.begin() as connection:
            legacy_user_id = uuid4().hex
            legacy_project_id = uuid4().hex
            legacy_session_id = uuid4().hex
            legacy_task_id = uuid4().hex
            connection.execute(
                text(
                    "INSERT INTO users "
                    "(id, username, display_name, password_hash, status, "
                    "created_at, updated_at) "
                    "VALUES (:id, :username, :display_name, NULL, 'active', "
                    ":created_at, :updated_at)"
                ),
                {
                    "id": legacy_user_id,
                    "username": "legacy-user",
                    "display_name": "Legacy User",
                    "created_at": old_time,
                    "updated_at": old_time,
                },
            )
            connection.execute(
                text(
                    "INSERT INTO projects "
                    "(id, owner_id, name, root_path, project_type, status, "
                    "created_at, updated_at) "
                    "VALUES (:id, :owner_id, :name, :root_path, 'mapped', "
                    "'active', :created_at, :updated_at)"
                ),
                {
                    "id": legacy_project_id,
                    "owner_id": legacy_user_id,
                    "name": "legacy-project",
                    "root_path": "D:/RemoteAgent/tests/legacy-project",
                    "created_at": old_time,
                    "updated_at": old_time,
                },
            )
            connection.execute(
                text(
                    "INSERT INTO sessions "
                    "(id, user_id, project_id, title, status, created_at, "
                    "updated_at) "
                    "VALUES (:id, :user_id, :project_id, 'legacy', 'active', "
                    ":created_at, :updated_at)"
                ),
                {
                    "id": legacy_session_id,
                    "user_id": legacy_user_id,
                    "project_id": legacy_project_id,
                    "created_at": old_time,
                    "updated_at": old_time,
                },
            )
            connection.execute(
                text(
                    "INSERT INTO tasks "
                    "(id, session_id, project_id, user_id, agent_type, task_type, "
                    "description, status, priority, created_at, updated_at) "
                    "VALUES (:id, :session_id, :project_id, :user_id, 'codex', "
                    "'agent_task', 'legacy task', 'queued', 5, :created_at, "
                    ":updated_at)"
                ),
                {
                    "id": legacy_task_id,
                    "session_id": legacy_session_id,
                    "project_id": legacy_project_id,
                    "user_id": legacy_user_id,
                    "created_at": old_time,
                    "updated_at": old_time,
                },
            )
            connection.execute(
                text(
                    "INSERT INTO workers "
                    "(id, worker_id, status, created_at, updated_at) "
                    "VALUES (:id, :worker_id, 'stopped', :created_at, :updated_at)"
                ),
                {
                    "id": uuid4().hex,
                    "worker_id": "legacy-worker",
                    "created_at": old_time,
                    "updated_at": old_time,
                },
            )

        _migrate(engine, WORKER_REVISION)
        inspector = inspect(engine)
        assert set(inspector.get_table_names()) == {
            "users", "user_identities", "projects", "sessions", "agent_sessions",
            "tasks", "task_events", "approvals", "workers",
            "auth_sessions", "auth_events", "alembic_version",
        }
        columns = {column["name"]: column for column in inspector.get_columns("workers")}
        assert {"instance_id", "process_id", "process_started_at"} <= columns.keys()
        assert columns["instance_id"]["nullable"] is False
        assert columns["process_id"]["nullable"] is True
        assert columns["process_started_at"]["nullable"] is True
        unique_names = {item["name"] for item in inspector.get_unique_constraints("workers")}
        assert {"uq_workers_instance_id", "uq_workers_current_task_id"} <= unique_names
        worker_fks = inspector.get_foreign_keys("workers")
        assert any(
            fk["referred_table"] == "tasks"
            and fk["options"].get("ondelete") == "SET NULL"
            for fk in worker_fks
        )
        user_columns = {
            column["name"]: column for column in inspector.get_columns("users")
        }
        assert user_columns["role"]["nullable"] is False
        assert str(user_columns["role"]["default"]).strip("'") == "user"
        role_checks = inspector.get_check_constraints("users")
        assert any(
            item["name"] == "ck_users_role_valid"
            and "role" in item["sqltext"]
            for item in role_checks
        )
        event_columns = {
            column["name"]: column
            for column in inspector.get_columns("auth_events")
        }
        assert event_columns["actor_user_id"]["nullable"] is True
        assert {
            item["name"] for item in inspector.get_indexes("auth_events")
        } >= {"ix_auth_events_actor_user_id"}
        assert any(
            fk["constrained_columns"] == ["actor_user_id"]
            and fk["referred_table"] == "users"
            and fk["options"].get("ondelete") == "RESTRICT"
            for fk in inspector.get_foreign_keys("auth_events")
        )
        task_columns = {
            column["name"]: column
            for column in inspector.get_columns("tasks")
        }
        assert task_columns["policy_decision_json"]["nullable"] is True
        assert task_columns["policy_decision_required"]["nullable"] is False
        assert str(
            task_columns["policy_decision_required"]["default"]
        ).strip("'") == "1"
        with engine.connect() as connection:
            legacy_instance = connection.execute(
                text("SELECT instance_id FROM workers WHERE worker_id='legacy-worker'")
            ).scalar_one()
            assert len(legacy_instance) == 32
            assert (
                connection.execute(
                    text("SELECT role FROM users WHERE username='legacy-user'")
                ).scalar_one()
                == "user"
            )
            assert (
                connection.execute(
                    text("SELECT COUNT(*) FROM users WHERE role='admin'")
                ).scalar_one()
                == 0
            )
            assert (
                connection.execute(
                    text(
                        "SELECT policy_decision_json FROM tasks "
                        "WHERE id=:task_id"
                    ),
                    {"task_id": legacy_task_id},
                ).scalar_one()
                is None
            )
            assert (
                connection.execute(
                    text(
                        "SELECT policy_decision_required FROM tasks "
                        "WHERE id=:task_id"
                    ),
                    {"task_id": legacy_task_id},
                ).scalar_one()
                == 0
            )
            assert connection.execute(text("PRAGMA foreign_keys")).scalar_one() == 1
            assert connection.execute(text("SELECT version_num FROM alembic_version")).scalar_one() == "a8f3c2d9e4b1"
            assert not compare_metadata(_worker_metadata_context(connection), Base.metadata)

        # Exercise only the policy-decision migration downgrade, then upgrade again.
        _migrate(engine, "7d2e4b9a1c3f", downgrade=True)
        downgraded_policy = inspect(engine)
        assert "policy_decision_json" not in {
            column["name"]
            for column in downgraded_policy.get_columns("tasks")
        }
        assert "policy_decision_required" not in {
            column["name"]
            for column in downgraded_policy.get_columns("tasks")
        }
        with engine.connect() as connection:
            assert (
                connection.execute(
                    text("SELECT COUNT(*) FROM tasks WHERE id=:task_id"),
                    {"task_id": legacy_task_id},
                ).scalar_one()
                == 1
            )
        _migrate(engine, WORKER_REVISION)
        upgraded_policy = inspect(engine)
        assert "policy_decision_json" in {
            column["name"]
            for column in upgraded_policy.get_columns("tasks")
        }
        assert "policy_decision_required" in {
            column["name"]
            for column in upgraded_policy.get_columns("tasks")
        }
        with engine.connect() as connection:
            assert (
                connection.execute(
                    text(
                        "SELECT policy_decision_json FROM tasks "
                        "WHERE id=:task_id"
                    ),
                    {"task_id": legacy_task_id},
                ).scalar_one()
                is None
            )
            assert (
                connection.execute(
                    text("SELECT version_num FROM alembic_version")
                ).scalar_one()
                == "a8f3c2d9e4b1"
            )

        # Exercise the RBAC migration downgrade and full re-upgrade.
        _migrate(engine, "f3c9a1d2e4b6", downgrade=True)
        downgraded_rbac = inspect(engine)
        assert "role" not in {
            column["name"] for column in downgraded_rbac.get_columns("users")
        }
        assert "actor_user_id" not in {
            column["name"] for column in downgraded_rbac.get_columns("auth_events")
        }
        assert "ix_auth_events_actor_user_id" not in {
            item["name"] for item in downgraded_rbac.get_indexes("auth_events")
        }
        assert "auth_events" in downgraded_rbac.get_table_names()
        with engine.connect() as connection:
            assert (
                connection.execute(
                    text("SELECT COUNT(*) FROM users WHERE username='legacy-user'")
                ).scalar_one()
                == 1
            )
        _migrate(engine, WORKER_REVISION)
        with engine.connect() as connection:
            assert (
                connection.execute(
                    text("SELECT role FROM users WHERE username='legacy-user'")
                ).scalar_one()
                == "user"
            )
            assert (
                connection.execute(
                    text("SELECT version_num FROM alembic_version")
                ).scalar_one()
                == "a8f3c2d9e4b1"
            )
            assert not compare_metadata(
                _worker_metadata_context(connection), Base.metadata
            )

        # Exercise UUID/UTC ORM round-trip, nullable process data, relationships,
        # and both unique constraints against the migrated on-disk database.
        now = utc_now()
        with Session(engine, expire_on_commit=False) as db:
            user = User(username="migration-user", display_name="Migration", status="active")
            project = Project(
                owner=user,
                name="migration-project",
                root_path="D:/RemoteAgent/projects/migration-project",
                project_type="managed",
                status="active",
            )
            db.add_all([user, project])
            db.flush()
            session_id = uuid4()
            db.execute(
                text(
                    "INSERT INTO sessions "
                    "(id, user_id, project_id, title, status, created_at, "
                    "updated_at) "
                    "VALUES (:id, :user_id, :project_id, 'test', 'active', "
                    ":now, :now)"
                ),
                {
                    "id": session_id.hex,
                    "user_id": user.id.hex,
                    "project_id": project.id.hex,
                    "now": now.replace(tzinfo=None),
                },
            )
            task_id = uuid4()
            second_task_id = uuid4()
            for legacy_task_id, description in (
                (task_id, "schema migration test"),
                (second_task_id, "second schema migration test"),
            ):
                db.execute(
                    text(
                        "INSERT INTO tasks "
                        "(id, session_id, project_id, user_id, task_type, "
                        "description, status, priority, created_at, updated_at) "
                        "VALUES (:id, :session_id, :project_id, :user_id, "
                        "'agent_task', :description, 'queued', 5, :now, :now)"
                    ),
                    {
                        "id": legacy_task_id.hex,
                        "session_id": session_id.hex,
                        "project_id": project.id.hex,
                        "user_id": user.id.hex,
                        "description": description,
                        "now": now.replace(tzinfo=None),
                    },
                )
            first_instance_id = uuid4()
            first = Worker(
                worker_id="worker-a",
                instance_id=first_instance_id,
                process_id=4321,
                process_started_at=now,
                status="running",
                current_task_id=task_id,
                started_at=now,
            )
            second = Worker(
                worker_id="worker-b", instance_id=uuid4(), status="idle"
            )
            third = Worker(
                worker_id="worker-c", instance_id=uuid4(), status="idle"
            )
            db.add_all([first, second, third])
            db.commit()
            assert first.instance_id == first_instance_id
            assert first.process_started_at == now
            assert second.process_id is None and second.process_started_at is None
            assert first.current_task_id == task_id
            assert (
                db.query(Worker).filter_by(current_task_id=task_id).one().worker_id
                == "worker-a"
            )
            third.current_task_id = second_task_id
            db.commit()

            duplicate_instance = Worker(
                worker_id="worker-duplicate-instance",
                instance_id=first_instance_id,
                status="idle",
            )
            db.add(duplicate_instance)
            with pytest.raises(IntegrityError):
                db.commit()
            db.rollback()

            duplicate_task = Worker(
                worker_id="worker-duplicate-task",
                instance_id=uuid4(),
                status="running",
                current_task_id=task_id,
            )
            db.add(duplicate_task)
            with pytest.raises(IntegrityError):
                db.commit()
            db.rollback()

            # Multiple NULL task references are legal; releasing ownership makes
            # the task available for another worker reference.
            second = db.query(Worker).filter_by(worker_id="worker-b").one()
            first = db.query(Worker).filter_by(worker_id="worker-a").one()
            first.current_task_id = None
            db.commit()
            second.current_task_id = task_id
            db.commit()
            assert db.query(Worker).filter(Worker.current_task_id.is_(None)).count() >= 1
            assert db.query(Worker).filter_by(current_task_id=second_task_id).one().worker_id == "worker-c"
            with pytest.raises(IntegrityError):
                db.execute(
                    text("UPDATE workers SET current_task_id=:task_id WHERE worker_id='worker-b'"),
                    {"task_id": uuid4().hex},
                )
                db.commit()
            db.rollback()

        _migrate(engine, PREVIOUS_REVISION, downgrade=True)
        downgraded = inspect(engine)
        downgraded_columns = {column["name"] for column in downgraded.get_columns("workers")}
        assert not {"instance_id", "process_id", "process_started_at"} & downgraded_columns
        downgraded_unique_names = {item["name"] for item in downgraded.get_unique_constraints("workers")}
        assert not {"uq_workers_instance_id", "uq_workers_current_task_id"} & downgraded_unique_names
        assert {"worker_id", "status", "current_task_id", "last_heartbeat", "started_at"} <= downgraded_columns
        assert "tasks" in downgraded.get_table_names()
        _migrate(engine, WORKER_REVISION)
        upgraded_again = inspect(engine)
        assert {"instance_id", "process_id", "process_started_at"} <= {
            column["name"] for column in upgraded_again.get_columns("workers")
        }
        with engine.connect() as connection:
            assert not compare_metadata(_worker_metadata_context(connection), Base.metadata)
    finally:
        engine.dispose()
