from datetime import UTC, datetime
from uuid import uuid4

from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine, event, inspect, text
from sqlalchemy.pool import StaticPool


PREVIOUS_REVISION = "4b2f8c7d9e1a"
FINAL_ANSWER_REVISION = "2f6b9c4d8e1a"


def _migrate(engine, revision: str, *, downgrade: bool = False) -> None:
    config = Config("alembic.ini")
    config.set_main_option("path_separator", "os")
    with engine.connect() as connection:
        config.attributes["connection"] = connection
        if downgrade:
            command.downgrade(config, revision)
        else:
            command.upgrade(config, revision)


def test_final_answer_migration_preserves_history_and_defaults():
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )

    @event.listens_for(engine, "connect")
    def sqlite_pragmas(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("PRAGMA busy_timeout=5000")

    try:
        _migrate(engine, PREVIOUS_REVISION)
        now = datetime.now(UTC).replace(tzinfo=None).isoformat(sep=" ")
        legacy_user_id = uuid4().hex
        legacy_project_id = uuid4().hex
        legacy_session_id = uuid4().hex
        legacy_task_id = uuid4().hex
        legacy_approval_id = uuid4().hex
        legacy_event_id = uuid4().hex
        with engine.begin() as connection:
            connection.execute(
                text(
                    "INSERT INTO users "
                    "(id, username, display_name, password_hash, status, "
                    "created_at, updated_at) "
                    "VALUES (:id, 'legacy-answer', 'Legacy Answer', NULL, "
                    "'active', :created_at, :updated_at)"
                ),
                {
                    "id": legacy_user_id,
                    "created_at": now,
                    "updated_at": now,
                },
            )
            connection.execute(
                text(
                    "INSERT INTO projects "
                    "(id, owner_id, name, root_path, project_type, status, "
                    "created_at, updated_at) "
                    "VALUES (:id, :owner_id, 'legacy-answer-project', "
                    "'D:/RemoteAgent/tests/legacy-answer-project', 'mapped', "
                    "'active', :created_at, :updated_at)"
                ),
                {
                    "id": legacy_project_id,
                    "owner_id": legacy_user_id,
                    "created_at": now,
                    "updated_at": now,
                },
            )
            connection.execute(
                text(
                    "INSERT INTO sessions "
                    "(id, user_id, project_id, title, status, created_at, "
                    "updated_at) "
                    "VALUES (:id, :user_id, :project_id, 'legacy-answer', "
                    "'active', :created_at, :updated_at)"
                ),
                {
                    "id": legacy_session_id,
                    "user_id": legacy_user_id,
                    "project_id": legacy_project_id,
                    "created_at": now,
                    "updated_at": now,
                },
            )
            connection.execute(
                text(
                    "INSERT INTO tasks "
                    "(id, session_id, project_id, user_id, agent_type, "
                    "task_type, description, status, priority, created_at, "
                    "updated_at) "
                    "VALUES (:id, :session_id, :project_id, :user_id, 'codex', "
                    "'agent_task', 'legacy task', 'queued', 5, "
                    ":created_at, :updated_at)"
                ),
                {
                    "id": legacy_task_id,
                    "session_id": legacy_session_id,
                    "project_id": legacy_project_id,
                    "user_id": legacy_user_id,
                    "created_at": now,
                    "updated_at": now,
                },
            )
            connection.execute(
                text(
                    "INSERT INTO approvals "
                    "(id, task_id, approval_type, status, requested_by, "
                    "request_details, created_at) "
                    "VALUES (:id, :task_id, 'task_execution', 'pending', "
                    ":requested_by, '{}', :created_at)"
                ),
                {
                    "id": legacy_approval_id,
                    "task_id": legacy_task_id,
                    "requested_by": legacy_user_id,
                    "created_at": now,
                },
            )
            connection.execute(
                text(
                    "INSERT INTO task_events "
                    "(id, task_id, sequence, event_type, content, created_at) "
                    "VALUES (:id, :task_id, 1, 'task.created', "
                    "'legacy event', :created_at)"
                ),
                {
                    "id": legacy_event_id,
                    "task_id": legacy_task_id,
                    "created_at": now,
                },
            )

        _migrate(engine, FINAL_ANSWER_REVISION)
        inspector = inspect(engine)
        columns = {
            column["name"]: column
            for column in inspector.get_columns("tasks")
        }
        assert columns["final_answer"]["nullable"] is True
        assert columns["final_answer_truncated"]["nullable"] is False
        assert str(columns["final_answer_truncated"]["default"]).strip("'") == "0"
        with engine.connect() as connection:
            assert connection.execute(
                text("SELECT version_num FROM alembic_version")
            ).scalar_one() == FINAL_ANSWER_REVISION
            historical = connection.execute(
                text(
                    "SELECT description, final_answer, final_answer_truncated "
                    "FROM tasks WHERE id = :id"
                ),
                {"id": legacy_task_id},
            ).one()
            assert historical.description == "legacy task"
            assert historical.final_answer is None
            assert bool(historical.final_answer_truncated) is False
            assert connection.execute(
                text("SELECT COUNT(*) FROM approvals WHERE id=:id"),
                {"id": legacy_approval_id},
            ).scalar_one() == 1
            assert connection.execute(
                text("SELECT COUNT(*) FROM task_events WHERE id=:id"),
                {"id": legacy_event_id},
            ).scalar_one() == 1

            empty_task_id = uuid4().hex
            connection.execute(
                text(
                    "INSERT INTO tasks "
                    "(id, session_id, project_id, user_id, agent_type, "
                    "task_type, description, status, priority, final_answer, "
                    "final_answer_truncated, created_at, updated_at) "
                    "VALUES (:id, :session_id, :project_id, :user_id, 'codex', "
                    "'agent_task', 'empty answer', 'succeeded', 5, '', 0, "
                    ":created_at, :updated_at)"
                ),
                {
                    "id": empty_task_id,
                    "session_id": legacy_session_id,
                    "project_id": legacy_project_id,
                    "user_id": legacy_user_id,
                    "created_at": now,
                    "updated_at": now,
                },
            )
            connection.commit()
            empty = connection.execute(
                text(
                    "SELECT final_answer, final_answer_truncated "
                    "FROM tasks WHERE id = :id"
                ),
                {"id": empty_task_id},
            ).one()
            assert empty.final_answer == ""
            assert empty.final_answer is not None

        _migrate(engine, PREVIOUS_REVISION, downgrade=True)
        downgraded_columns = {
            column["name"]
            for column in inspect(engine).get_columns("tasks")
        }
        assert "final_answer" not in downgraded_columns
        assert "final_answer_truncated" not in downgraded_columns
        with engine.connect() as connection:
            assert connection.execute(
                text(
                    "SELECT description FROM tasks WHERE id = :id"
                ),
                {"id": legacy_task_id},
            ).scalar_one() == "legacy task"
            assert connection.execute(
                text("SELECT COUNT(*) FROM approvals WHERE id=:id"),
                {"id": legacy_approval_id},
            ).scalar_one() == 1
            assert connection.execute(
                text("SELECT COUNT(*) FROM task_events WHERE id=:id"),
                {"id": legacy_event_id},
            ).scalar_one() == 1

        _migrate(engine, FINAL_ANSWER_REVISION)
        with engine.connect() as connection:
            restored = connection.execute(
                text(
                    "SELECT final_answer, final_answer_truncated "
                    "FROM tasks WHERE id = :id"
                ),
                {"id": legacy_task_id},
            ).one()
            assert restored.final_answer is None
            assert bool(restored.final_answer_truncated) is False
            assert connection.execute(
                text("SELECT COUNT(*) FROM approvals WHERE id=:id"),
                {"id": legacy_approval_id},
            ).scalar_one() == 1
            assert connection.execute(
                text("SELECT COUNT(*) FROM task_events WHERE id=:id"),
                {"id": legacy_event_id},
            ).scalar_one() == 1
    finally:
        engine.dispose()
