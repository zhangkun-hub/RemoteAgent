from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import pytest
from alembic import command
from alembic.autogenerate import compare_metadata
from alembic.config import Config
from alembic.migration import MigrationContext
from sqlalchemy import create_engine, event, inspect, text

from backend.storage.models import Base


HPC_SCHEMA_REVISION = "7b4d1e9f2c60"
SUBMISSION_ATTEMPT_REVISION = "c4f2b8d9a1e7"


def _engine(path: Path):
    engine = create_engine(f"sqlite:///{path.as_posix()}")

    @event.listens_for(engine, "connect")
    def configure(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("PRAGMA busy_timeout=5000")

    return engine


def _migrate(engine, revision: str, *, downgrade: bool = False):
    config = Config("alembic.ini")
    config.set_main_option("path_separator", "os")
    with engine.connect() as connection:
        config.attributes["connection"] = connection
        if downgrade:
            command.downgrade(config, revision)
        else:
            command.upgrade(config, revision)
        assert connection.execute(
            text("PRAGMA foreign_keys")
        ).scalar_one() == 1
        assert connection.execute(
            text("PRAGMA foreign_key_check")
        ).fetchall() == []


def _seed_hpc_job(engine) -> str:
    now = datetime.now(UTC).replace(tzinfo=None).isoformat(sep=" ")
    user_id = uuid4().hex
    project_id = uuid4().hex
    session_id = uuid4().hex
    task_id = uuid4().hex
    job_id = uuid4().hex
    with engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO users "
                "(id, username, display_name, password_hash, status, role, "
                "created_at, updated_at) "
                "VALUES (:id, :username, 'HPC User', NULL, 'active', "
                "'user', :now, :now)"
            ),
            {
                "id": user_id,
                "username": f"hpc-attempt-{uuid4().hex[:8]}",
                "now": now,
            },
        )
        connection.execute(
            text(
                "INSERT INTO projects "
                "(id, owner_id, name, description, root_path, project_type, "
                "status, created_at, updated_at) "
                "VALUES (:id, :owner_id, :name, NULL, "
                "'D:/RemoteAgent/projects/attempt', 'mapped', 'active', "
                ":now, :now)"
            ),
            {
                "id": project_id,
                "owner_id": user_id,
                "name": f"attempt-{uuid4().hex[:8]}",
                "now": now,
            },
        )
        connection.execute(
            text(
                "INSERT INTO sessions "
                "(id, user_id, project_id, title, status, last_activity_at, "
                "created_at, updated_at) "
                "VALUES (:id, :user_id, :project_id, 'attempt', 'active', "
                "NULL, :now, :now)"
            ),
            {
                "id": session_id,
                "user_id": user_id,
                "project_id": project_id,
                "now": now,
            },
        )
        connection.execute(
            text(
                "INSERT INTO tasks "
                "(id, session_id, project_id, user_id, agent_type, "
                "execution_backend, task_type, description, status, priority, "
                "queued_at, started_at, finished_at, timeout_seconds, "
                "exit_code, result_summary, error_message, "
                "policy_decision_json, policy_decision_required, "
                "final_answer, final_answer_truncated, created_at, updated_at) "
                "VALUES (:id, :session_id, :project_id, :user_id, NULL, "
                "'hpc', 'hpc_dmrg', 'attempt migration', 'queued', 5, "
                ":now, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 1, "
                "NULL, 0, :now, :now)"
            ),
            {
                "id": task_id,
                "session_id": session_id,
                "project_id": project_id,
                "user_id": user_id,
                "now": now,
            },
        )
        connection.execute(
            text(
                "INSERT INTO hpc_jobs "
                "(id, task_id, job_name, slurm_job_id, remote_workdir, "
                "script_path, stdout_path, stderr_path, state, "
                "last_slurm_state, exit_code, last_polled_at, last_error, "
                "claim_owner, claim_token, lease_expires_at, submitted_at, "
                "finished_at, created_at, updated_at) "
                "VALUES (:id, :task_id, :job_name, NULL, :workdir, :script, "
                ":stdout, :stderr, 'pending_submit', NULL, NULL, NULL, NULL, "
                "NULL, NULL, NULL, NULL, NULL, :now, :now)"
            ),
            {
                "id": job_id,
                "task_id": task_id,
                "job_name": f"ra-{task_id[:24]}",
                "workdir": "/share/home/zhangkun/RemoteAgent/work/job",
                "script": "/share/home/zhangkun/RemoteAgent/run.sbatch",
                "stdout": "/share/home/zhangkun/RemoteAgent/stdout.log",
                "stderr": "/share/home/zhangkun/RemoteAgent/stderr.log",
                "now": now,
            },
        )
    return job_id


def test_submission_attempt_migration_nulls_guard_and_reupgrade(
    tmp_path: Path,
):
    engine = _engine(tmp_path / "submission-attempt.db")
    try:
        _migrate(engine, HPC_SCHEMA_REVISION)
        job_id = _seed_hpc_job(engine)
        _migrate(engine, SUBMISSION_ATTEMPT_REVISION)

        inspector = inspect(engine)
        columns = {
            column["name"]: column
            for column in inspector.get_columns("hpc_jobs")
        }
        assert columns["submission_attempted_at"]["nullable"] is True
        with engine.connect() as connection:
            assert connection.execute(
                text(
                    "SELECT submission_attempted_at FROM hpc_jobs "
                    "WHERE id=:id"
                ),
                {"id": job_id},
            ).scalar_one() is None
            assert not compare_metadata(
                MigrationContext.configure(connection),
                Base.metadata,
            )

        timestamp = datetime(2026, 12, 24, 8, 0, tzinfo=UTC)
        with engine.begin() as connection:
            connection.execute(
                text(
                    "UPDATE hpc_jobs SET submission_attempted_at=:ts "
                    "WHERE id=:id"
                ),
                {
                    "id": job_id,
                    "ts": timestamp.replace(tzinfo=None).isoformat(sep=" "),
                },
            )
        with pytest.raises(RuntimeError, match="submission evidence"):
            _migrate(
                engine,
                HPC_SCHEMA_REVISION,
                downgrade=True,
            )
        with engine.connect() as connection:
            assert connection.execute(
                text(
                    "SELECT count(*) FROM hpc_jobs "
                    "WHERE id=:id AND submission_attempted_at IS NOT NULL"
                ),
                {"id": job_id},
            ).scalar_one() == 1

        with engine.begin() as connection:
            connection.execute(
                text(
                    "UPDATE hpc_jobs SET submission_attempted_at=NULL "
                    "WHERE id=:id"
                ),
                {"id": job_id},
            )
        _migrate(
            engine,
            HPC_SCHEMA_REVISION,
            downgrade=True,
        )
        assert "submission_attempted_at" not in {
            column["name"]
            for column in inspect(engine).get_columns("hpc_jobs")
        }
        with engine.connect() as connection:
            assert connection.execute(
                text("SELECT count(*) FROM hpc_jobs WHERE id=:id"),
                {"id": job_id},
            ).scalar_one() == 1

        _migrate(engine, SUBMISSION_ATTEMPT_REVISION)
        with engine.connect() as connection:
            assert connection.execute(
                text("SELECT version_num FROM alembic_version")
            ).scalar_one() == SUBMISSION_ATTEMPT_REVISION
            assert connection.execute(
                text(
                    "SELECT submission_attempted_at FROM hpc_jobs "
                    "WHERE id=:id"
                ),
                {"id": job_id},
            ).scalar_one() is None
            assert not compare_metadata(
                MigrationContext.configure(connection),
                Base.metadata,
            )
    finally:
        engine.dispose()
