from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import pytest
from alembic import command
from alembic.autogenerate import compare_metadata
from alembic.config import Config
from alembic.migration import MigrationContext
from sqlalchemy import create_engine, event, inspect, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from backend.storage.models import (
    Base,
    HpcJob,
    Project,
    SessionRecord,
    Task,
    User,
)
from backend.storage.models.base import utc_now


PREVIOUS_REVISION = "9c6a4e2b7d10"
HPC_REVISION = "c4f2b8d9a1e7"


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


def _seed_legacy(engine):
    now = datetime.now(UTC).replace(tzinfo=None).isoformat(sep=" ")
    user_id = uuid4().hex
    project_id = uuid4().hex
    session_id = uuid4().hex
    task_id = uuid4().hex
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
                "id": user_id,
                "username": f"legacy-hpc-{uuid4().hex[:8]}",
                "now": now,
            },
        )
        connection.execute(
            text(
                "INSERT INTO projects "
                "(id, owner_id, name, description, root_path, project_type, "
                "status, created_at, updated_at) "
                "VALUES (:id, :owner_id, :name, 'legacy', "
                "'D:/RemoteAgentData/legacy', 'mapped', 'active', "
                ":now, :now)"
            ),
            {
                "id": project_id,
                "owner_id": user_id,
                "name": f"legacy-hpc-project-{uuid4().hex[:8]}",
                "now": now,
            },
        )
        connection.execute(
            text(
                "INSERT INTO sessions "
                "(id, user_id, project_id, title, status, last_activity_at, "
                "created_at, updated_at) "
                "VALUES (:id, :user_id, :project_id, 'legacy-session', "
                "'active', NULL, :now, :now)"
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
                "(id, session_id, project_id, user_id, agent_type, task_type, "
                "description, status, priority, queued_at, started_at, "
                "finished_at, timeout_seconds, exit_code, result_summary, "
                "error_message, policy_decision_json, "
                "policy_decision_required, final_answer, "
                "final_answer_truncated, created_at, updated_at) "
                "VALUES (:id, :session_id, :project_id, :user_id, 'codex', "
                "'agent_task', 'legacy hpc task', 'succeeded', 5, NULL, "
                "NULL, NULL, 60, 0, NULL, NULL, NULL, 0, NULL, 0, "
                ":now, :now)"
            ),
            {
                "id": task_id,
                "session_id": session_id,
                "project_id": project_id,
                "user_id": user_id,
                "now": now,
            },
        )
    return user_id, project_id, session_id, task_id


def _hpc_job(task_id: str, **overrides) -> HpcJob:
    values = {
        "task_id": task_id,
        "job_name": f"ra-{uuid4().hex[:12]}",
        "remote_workdir": "/share/home/zhangkun/RemoteAgent/runs/job",
        "script_path": "/share/home/zhangkun/RemoteAgent/runs/job/run.sbatch",
        "stdout_path": "/share/home/zhangkun/RemoteAgent/runs/job/out.log",
        "stderr_path": "/share/home/zhangkun/RemoteAgent/runs/job/err.log",
    }
    values.update(overrides)
    return HpcJob(**values)


def test_hpc_upgrade_defaults_legacy_tasks_to_local_and_matches_orm(
    tmp_path: Path,
):
    engine = _engine(tmp_path / "hpc-upgrade.db")
    try:
        _migrate(engine, PREVIOUS_REVISION)
        _user_id, _project_id, _session_id, task_id = _seed_legacy(engine)
        with engine.connect() as connection:
            before = connection.execute(
                text(
                    "SELECT description, status, final_answer "
                    "FROM tasks WHERE id=:id"
                ),
                {"id": task_id},
            ).one()

        _migrate(engine, HPC_REVISION)
        inspector = inspect(engine)
        assert "hpc_jobs" in inspector.get_table_names()
        task_columns = {
            column["name"]: column
            for column in inspector.get_columns("tasks")
        }
        assert task_columns["execution_backend"]["nullable"] is False
        assert str(
            task_columns["execution_backend"]["default"]
        ).strip("'") == "local"
        assert "ix_tasks_execution_backend_status_created" in {
            item["name"] for item in inspector.get_indexes("tasks")
        }
        assert "ck_tasks_execution_backend" in {
            item["name"]
            for item in inspector.get_check_constraints("tasks")
        }
        hpc_columns = {
            column["name"]: column
            for column in inspector.get_columns("hpc_jobs")
        }
        assert {
            "id", "task_id", "job_name", "slurm_job_id",
            "remote_workdir", "script_path", "stdout_path",
            "stderr_path", "state", "last_slurm_state", "exit_code",
            "last_polled_at", "last_error", "claim_owner",
            "claim_token", "lease_expires_at", "submitted_at",
            "submission_attempted_at", "finished_at", "created_at",
            "updated_at",
        } <= set(hpc_columns)
        assert "uq_hpc_jobs_slurm_job_id" in {
            item["name"] for item in inspector.get_indexes("hpc_jobs")
        }
        assert "uq_hpc_jobs_task_id" in {
            item["name"]
            for item in inspector.get_unique_constraints("hpc_jobs")
        }
        assert "uq_hpc_jobs_job_name" in {
            item["name"]
            for item in inspector.get_unique_constraints("hpc_jobs")
        }
        with engine.connect() as connection:
            assert not compare_metadata(
                MigrationContext.configure(connection),
                Base.metadata,
            )
            assert connection.execute(
                text(
                    "SELECT execution_backend FROM tasks WHERE id=:id"
                ),
                {"id": task_id},
            ).scalar_one() == "local"
            after = connection.execute(
                text(
                    "SELECT description, status, final_answer "
                    "FROM tasks WHERE id=:id"
                ),
                {"id": task_id},
            ).one()
            assert tuple(after) == tuple(before)

        with Session(engine, expire_on_commit=False) as db:
            user = db.scalar(select(User).order_by(User.created_at))
            project = db.scalar(select(Project).order_by(Project.created_at))
            assert user is not None and project is not None
            remote_session = db.scalar(
                select(SessionRecord).order_by(SessionRecord.created_at)
            )
            assert remote_session is not None
            hpc_task = Task(
                session_id=remote_session.id,
                project_id=remote_session.project_id,
                user_id=user.id,
                agent_type=None,
                execution_backend="hpc",
                task_type="hpc_slurm",
                description="HPC task",
                status="queued",
                priority=5,
            )
            db.add(hpc_task)
            db.flush()
            job = _hpc_job(hpc_task.id, slurm_job_id="123456")
            db.add(job)
            db.commit()
            assert job.state == "pending_submit"
            assert job.slurm_job_id == "123456"
            assert job.task.execution_backend == "hpc"
            with pytest.raises(IntegrityError):
                db.add(
                    _hpc_job(
                        task_id=hpc_task.id,
                        job_name="duplicate-task-job",
                    )
                )
                db.flush()
            db.rollback()
    finally:
        engine.dispose()


def test_hpc_downgrade_guard_and_reupgrade_preserve_legacy_task(
    tmp_path: Path,
):
    engine = _engine(tmp_path / "hpc-downgrade.db")
    try:
        _migrate(engine, PREVIOUS_REVISION)
        _user_id, _project_id, _session_id, task_id = _seed_legacy(engine)
        _migrate(engine, HPC_REVISION)
        with engine.begin() as connection:
            connection.execute(
                text(
                    "UPDATE tasks SET execution_backend='hpc' WHERE id=:id"
                ),
                {"id": task_id},
            )
            connection.execute(
                text(
                    "INSERT INTO hpc_jobs "
                    "(id, task_id, job_name, slurm_job_id, remote_workdir, "
                    "script_path, stdout_path, stderr_path, state, "
                    "last_slurm_state, exit_code, last_polled_at, "
                    "last_error, claim_owner, claim_token, "
                    "lease_expires_at, submitted_at, finished_at, "
                    "created_at, updated_at) "
                    "VALUES (:id, :task_id, :job_name, NULL, :workdir, "
                    ":script, :stdout, :stderr, 'pending_submit', NULL, "
                    "NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, "
                    ":now, :now)"
                ),
                {
                    "id": uuid4().hex,
                    "task_id": task_id,
                    "job_name": "guard-job",
                    "workdir": "/share/home/zhangkun/RemoteAgent/runs/job",
                    "script": "/share/home/zhangkun/RemoteAgent/runs/job/run.sbatch",
                    "stdout": "/share/home/zhangkun/RemoteAgent/runs/job/out.log",
                    "stderr": "/share/home/zhangkun/RemoteAgent/runs/job/err.log",
                    "now": utc_now().replace(tzinfo=None),
                },
            )
        with pytest.raises(RuntimeError, match="Cannot downgrade HPC"):
            _migrate(engine, PREVIOUS_REVISION, downgrade=True)

        with engine.begin() as connection:
            connection.execute(text("DELETE FROM hpc_jobs"))
            connection.execute(
                text(
                    "UPDATE tasks SET execution_backend='local' WHERE id=:id"
                ),
                {"id": task_id},
            )
        _migrate(engine, PREVIOUS_REVISION, downgrade=True)
        inspector = inspect(engine)
        assert "hpc_jobs" not in inspector.get_table_names()
        assert "execution_backend" not in {
            column["name"]
            for column in inspector.get_columns("tasks")
        }
        with engine.connect() as connection:
            assert connection.execute(
                text("SELECT COUNT(*) FROM tasks WHERE id=:id"),
                {"id": task_id},
            ).scalar_one() == 1
        _migrate(engine, HPC_REVISION)
        with engine.connect() as connection:
            assert connection.execute(
                text("SELECT version_num FROM alembic_version")
            ).scalar_one() == HPC_REVISION
            assert connection.execute(
                text("SELECT execution_backend FROM tasks WHERE id=:id"),
                {"id": task_id},
            ).scalar_one() == "local"
            assert not compare_metadata(
                MigrationContext.configure(connection),
                Base.metadata,
            )
    finally:
        engine.dispose()
