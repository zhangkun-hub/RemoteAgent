"""add controlled project file operations

Revision ID: f4c2a9d1e6b7
Revises: e3b7c1a9d5f2
Create Date: 2026-12-31
"""

from collections.abc import Sequence

from alembic import op
import sqlalchemy as sa


revision: str = "f4c2a9d1e6b7"
down_revision: str | Sequence[str] | None = "e3b7c1a9d5f2"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "project_file_operation_sets",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("task_id", sa.Uuid(), nullable=False),
        sa.Column("project_id", sa.Uuid(), nullable=False),
        sa.Column("project_root_identity", sa.JSON(), nullable=False),
        sa.Column("operation_set_sha256", sa.String(64), nullable=False),
        sa.Column("created_at", sa.DateTime(), nullable=False),
        sa.CheckConstraint(
            "length(operation_set_sha256) = 64",
            name="ck_file_operation_sets_sha256",
        ),
        sa.ForeignKeyConstraint(
            ["project_id"],
            ["projects.id"],
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["task_id"],
            ["tasks.id"],
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "task_id",
            name="uq_file_operation_sets_task",
        ),
    )
    op.create_index(
        "ix_file_operation_sets_project",
        "project_file_operation_sets",
        ["project_id"],
    )

    op.create_table(
        "project_file_operations",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("operation_set_id", sa.Uuid(), nullable=False),
        sa.Column("ordinal", sa.Integer(), nullable=False),
        sa.Column("operation", sa.String(32), nullable=False),
        sa.Column("relative_path", sa.Text(), nullable=False),
        sa.Column("encoding", sa.String(20), nullable=True),
        sa.Column("content", sa.LargeBinary(), nullable=True),
        sa.Column("content_size", sa.Integer(), nullable=False),
        sa.Column("content_sha256", sa.String(64), nullable=True),
        sa.Column("overwrite", sa.Boolean(), nullable=False),
        sa.Column("maximum_size", sa.Integer(), nullable=False),
        sa.Column("operation_sha256", sa.String(64), nullable=False),
        sa.CheckConstraint(
            "operation IN ('create_directory', 'create_file')",
            name="ck_file_operations_kind",
        ),
        sa.CheckConstraint(
            "overwrite = 0",
            name="ck_file_operations_no_overwrite",
        ),
        sa.CheckConstraint(
            "maximum_size BETWEEN 1 AND 1048576",
            name="ck_file_operations_maximum_size",
        ),
        sa.CheckConstraint(
            "content_size BETWEEN 0 AND maximum_size",
            name="ck_file_operations_content_size",
        ),
        sa.CheckConstraint(
            "(operation = 'create_directory' AND encoding IS NULL "
            "AND content IS NULL AND content_sha256 IS NULL "
            "AND content_size = 0) OR "
            "(operation = 'create_file' AND encoding = 'utf-8' "
            "AND content IS NOT NULL AND content_sha256 IS NOT NULL "
            "AND length(content_sha256) = 64)",
            name="ck_file_operations_content_binding",
        ),
        sa.ForeignKeyConstraint(
            ["operation_set_id"],
            ["project_file_operation_sets.id"],
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "operation_set_id",
            "ordinal",
            name="uq_file_operations_set_ordinal",
        ),
        sa.UniqueConstraint(
            "operation_set_id",
            "relative_path",
            name="uq_file_operations_set_path",
        ),
    )
    op.create_index(
        "ix_file_operations_set_id",
        "project_file_operations",
        ["operation_set_id"],
    )

    op.create_table(
        "project_file_operation_runs",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("execution_id", sa.Uuid(), nullable=False),
        sa.Column("job_id", sa.Uuid(), nullable=False),
        sa.Column("task_id", sa.Uuid(), nullable=False),
        sa.Column("operation_set_id", sa.Uuid(), nullable=False),
        sa.Column("state", sa.String(32), nullable=False),
        sa.Column("owner_pid", sa.Integer(), nullable=False),
        sa.Column("result_json", sa.JSON(), nullable=True),
        sa.Column("error_code", sa.String(100), nullable=True),
        sa.Column("created_at", sa.DateTime(), nullable=False),
        sa.Column("updated_at", sa.DateTime(), nullable=False),
        sa.CheckConstraint(
            "state IN ('running', 'completed', 'failed', "
            "'rolled_back', 'rollback_incomplete', 'interrupted')",
            name="ck_file_operation_runs_state",
        ),
        sa.ForeignKeyConstraint(
            ["operation_set_id"],
            ["project_file_operation_sets.id"],
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["task_id"],
            ["tasks.id"],
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "execution_id",
            "operation_set_id",
            name="uq_file_operation_runs_execution_set",
        ),
    )
    op.create_index(
        "ix_file_operation_runs_task",
        "project_file_operation_runs",
        ["task_id"],
    )

    op.create_table(
        "project_file_operation_journal",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("run_id", sa.Uuid(), nullable=False),
        sa.Column("execution_id", sa.Uuid(), nullable=False),
        sa.Column("operation_id", sa.Uuid(), nullable=False),
        sa.Column("ordinal", sa.Integer(), nullable=False),
        sa.Column("state", sa.String(32), nullable=False),
        sa.Column("result_json", sa.JSON(), nullable=True),
        sa.Column("error_code", sa.String(100), nullable=True),
        sa.Column("created_at", sa.DateTime(), nullable=False),
        sa.Column("updated_at", sa.DateTime(), nullable=False),
        sa.CheckConstraint(
            "state IN ('running', 'completed', 'failed', "
            "'rolled_back', 'rollback_incomplete')",
            name="ck_file_operation_journal_state",
        ),
        sa.ForeignKeyConstraint(
            ["run_id"],
            ["project_file_operation_runs.id"],
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "execution_id",
            "operation_id",
            name="uq_file_operation_journal_execution_operation",
        ),
    )
    op.create_index(
        "ix_file_operation_journal_run",
        "project_file_operation_journal",
        ["run_id"],
    )

    for table in (
        "project_file_operation_sets",
        "project_file_operations",
    ):
        op.execute(
            sa.text(
                f"CREATE TRIGGER trg_{table}_immutable_update "
                f"BEFORE UPDATE ON {table} "
                "BEGIN SELECT RAISE(ABORT, 'immutable file operation'); END"
            )
        )
        op.execute(
            sa.text(
                f"CREATE TRIGGER trg_{table}_immutable_delete "
                f"BEFORE DELETE ON {table} "
                "BEGIN SELECT RAISE(ABORT, 'immutable file operation'); END"
            )
        )


def downgrade() -> None:
    for table in (
        "project_file_operation_journal",
        "project_file_operation_runs",
        "project_file_operations",
        "project_file_operation_sets",
    ):
        if table in {
            "project_file_operation_sets",
            "project_file_operations",
        }:
            op.execute(
                sa.text(
                    f"DROP TRIGGER IF EXISTS trg_{table}_immutable_update"
                )
            )
            op.execute(
                sa.text(
                    f"DROP TRIGGER IF EXISTS trg_{table}_immutable_delete"
                )
            )
    op.drop_index(
        "ix_file_operation_journal_run",
        table_name="project_file_operation_journal",
    )
    op.drop_table("project_file_operation_journal")
    op.drop_index(
        "ix_file_operation_runs_task",
        table_name="project_file_operation_runs",
    )
    op.drop_table("project_file_operation_runs")
    op.drop_index(
        "ix_file_operations_set_id",
        table_name="project_file_operations",
    )
    op.drop_table("project_file_operations")
    op.drop_index(
        "ix_file_operation_sets_project",
        table_name="project_file_operation_sets",
    )
    op.drop_table("project_file_operation_sets")
