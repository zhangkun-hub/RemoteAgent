"""add HPC execution backend and durable HPC jobs

Revision ID: 7b4d1e9f2c60
Revises: 9c6a4e2b7d10
Create Date: 2026-12-24
"""

from collections.abc import Sequence
from contextlib import contextmanager

from alembic import op
import sqlalchemy as sa


revision: str = "7b4d1e9f2c60"
down_revision: str | Sequence[str] | None = "9c6a4e2b7d10"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


_HPC_JOB_STATE_CHECK = (
    "state IN ('pending_submit', 'submitting', 'submission_unknown', "
    "'submitted', 'pending', 'running', 'succeeded', 'failed', "
    "'cancelled', 'timed_out', 'unknown')"
)
_SLURM_JOB_ID_CHECK = (
    "slurm_job_id IS NULL OR ("
    "length(slurm_job_id) BETWEEN 1 AND 20 "
    "AND substr(slurm_job_id, 1, 1) <> '0' "
    "AND slurm_job_id NOT GLOB '*[^0-9]*'"
    ")"
)
_CLAIM_FIELDS_CHECK = (
    "(claim_owner IS NOT NULL AND claim_token IS NOT NULL "
    "AND lease_expires_at IS NOT NULL) OR "
    "(claim_owner IS NULL AND claim_token IS NULL "
    "AND lease_expires_at IS NULL)"
)


@contextmanager
def _atomic_sqlite_ddl(bind):
    """Own one SQLite transaction; env.py restores foreign_keys afterward."""
    raw = bind.connection.driver_connection
    if raw.in_transaction:
        raise RuntimeError(
            "HPC migration requires no existing SQLite physical transaction"
        )

    original_foreign_keys = bool(
        raw.execute("PRAGMA foreign_keys").fetchone()[0]
    )
    raw.execute("PRAGMA foreign_keys=OFF")
    if raw.execute("PRAGMA foreign_keys").fetchone()[0] != 0:
        raise RuntimeError("Could not disable SQLite foreign_keys")
    try:
        raw.execute("BEGIN IMMEDIATE")
    except BaseException:
        try:
            raw.execute(
                "PRAGMA foreign_keys="
                f"{'ON' if original_foreign_keys else 'OFF'}"
            )
            actual = bool(
                raw.execute("PRAGMA foreign_keys").fetchone()[0]
            )
            if actual is not original_foreign_keys:
                raise RuntimeError(
                    "foreign_keys restoration was not effective"
                )
        except BaseException as restore_error:
            bind.invalidate()
            raise RuntimeError(
                "SQLite transaction start failed and foreign_keys "
                "restoration failed"
            ) from restore_error
        raise

    bind.info["_remoteagent_sqlite_foreign_keys"] = {
        "original": original_foreign_keys,
    }
    yield


def _assert_foreign_keys_valid(bind) -> None:
    violations = bind.exec_driver_sql(
        "PRAGMA foreign_key_check"
    ).fetchall()
    if violations:
        raise RuntimeError("SQLite foreign_key_check failed")


def upgrade() -> None:
    bind = op.get_bind()
    with _atomic_sqlite_ddl(bind):
        with op.batch_alter_table(
            "tasks",
            recreate="always",
        ) as batch:
            batch.add_column(
                sa.Column(
                    "execution_backend",
                    sa.String(length=20),
                    server_default=sa.text("'local'"),
                    nullable=False,
                )
            )
            batch.create_check_constraint(
                "ck_tasks_execution_backend",
                "execution_backend IN ('local', 'hpc')",
            )
        op.create_index(
            "ix_tasks_execution_backend_status_created",
            "tasks",
            ["execution_backend", "status", "created_at"],
            unique=False,
        )

        op.create_table(
            "hpc_jobs",
            sa.Column(
                "task_id",
                sa.Uuid(native_uuid=False),
                nullable=False,
            ),
            sa.Column(
                "job_name",
                sa.String(length=128),
                nullable=False,
            ),
            sa.Column(
                "slurm_job_id",
                sa.String(length=64),
                nullable=True,
            ),
            sa.Column(
                "remote_workdir",
                sa.String(length=1024),
                nullable=False,
            ),
            sa.Column(
                "script_path",
                sa.String(length=1024),
                nullable=False,
            ),
            sa.Column(
                "stdout_path",
                sa.String(length=1024),
                nullable=False,
            ),
            sa.Column(
                "stderr_path",
                sa.String(length=1024),
                nullable=False,
            ),
            sa.Column(
                "state",
                sa.String(length=24),
                server_default=sa.text("'pending_submit'"),
                nullable=False,
            ),
            sa.Column(
                "last_slurm_state",
                sa.String(length=64),
                nullable=True,
            ),
            sa.Column("exit_code", sa.Integer(), nullable=True),
            sa.Column("last_polled_at", sa.DateTime(), nullable=True),
            sa.Column("last_error", sa.Text(), nullable=True),
            sa.Column(
                "claim_owner",
                sa.String(length=128),
                nullable=True,
            ),
            sa.Column(
                "claim_token",
                sa.Uuid(native_uuid=False),
                nullable=True,
            ),
            sa.Column("lease_expires_at", sa.DateTime(), nullable=True),
            sa.Column("submitted_at", sa.DateTime(), nullable=True),
            sa.Column("finished_at", sa.DateTime(), nullable=True),
            sa.Column(
                "id",
                sa.Uuid(native_uuid=False),
                nullable=False,
            ),
            sa.Column("created_at", sa.DateTime(), nullable=False),
            sa.Column("updated_at", sa.DateTime(), nullable=False),
            sa.CheckConstraint(
                _HPC_JOB_STATE_CHECK,
                name="ck_hpc_jobs_state",
            ),
            sa.CheckConstraint(
                _SLURM_JOB_ID_CHECK,
                name="ck_hpc_jobs_slurm_job_id_format",
            ),
            sa.CheckConstraint(
                _CLAIM_FIELDS_CHECK,
                name="ck_hpc_jobs_claim_fields",
            ),
            sa.ForeignKeyConstraint(
                ["task_id"],
                ["tasks.id"],
                name="fk_hpc_jobs_task_id",
                ondelete="RESTRICT",
            ),
            sa.PrimaryKeyConstraint("id"),
            sa.UniqueConstraint(
                "task_id",
                name="uq_hpc_jobs_task_id",
            ),
            sa.UniqueConstraint(
                "job_name",
                name="uq_hpc_jobs_job_name",
            ),
        )
        op.create_index(
            "uq_hpc_jobs_slurm_job_id",
            "hpc_jobs",
            ["slurm_job_id"],
            unique=True,
            sqlite_where=sa.text("slurm_job_id IS NOT NULL"),
        )
        op.create_index(
            "ix_hpc_jobs_state_last_polled",
            "hpc_jobs",
            ["state", "last_polled_at", "lease_expires_at"],
            unique=False,
        )
        op.create_index(
            "ix_hpc_jobs_last_polled",
            "hpc_jobs",
            ["last_polled_at"],
            unique=False,
        )

    _assert_foreign_keys_valid(bind)


def downgrade() -> None:
    bind = op.get_bind()
    hpc_jobs = bind.execute(
        sa.text("SELECT count(*) FROM hpc_jobs")
    ).scalar_one()
    hpc_tasks = bind.execute(
        sa.text(
            "SELECT count(*) FROM tasks "
            "WHERE execution_backend = 'hpc'"
        )
    ).scalar_one()
    if hpc_jobs or hpc_tasks:
        raise RuntimeError(
            "Cannot downgrade HPC execution schema while HPC data exists: "
            f"hpc_jobs={hpc_jobs}, hpc_tasks={hpc_tasks}"
        )

    with _atomic_sqlite_ddl(bind):
        op.drop_index(
            "ix_hpc_jobs_last_polled",
            table_name="hpc_jobs",
        )
        op.drop_index(
            "ix_hpc_jobs_state_last_polled",
            table_name="hpc_jobs",
        )
        op.drop_index(
            "uq_hpc_jobs_slurm_job_id",
            table_name="hpc_jobs",
        )
        op.drop_table("hpc_jobs")

        op.drop_index(
            "ix_tasks_execution_backend_status_created",
            table_name="tasks",
        )
        with op.batch_alter_table(
            "tasks",
            recreate="always",
        ) as batch:
            batch.drop_constraint(
                "ck_tasks_execution_backend",
                type_="check",
            )
            batch.drop_column("execution_backend")

    _assert_foreign_keys_valid(bind)
