"""add persisted final answer to tasks

Revision ID: 2f6b9c4d8e1a
Revises: 4b2f8c7d9e1a
Create Date: 2026-12-24
"""

from collections.abc import Sequence

from alembic import op
import sqlalchemy as sa


revision: str = "2f6b9c4d8e1a"
down_revision: str | Sequence[str] | None = "4b2f8c7d9e1a"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "tasks",
        sa.Column("final_answer", sa.Text(), nullable=True),
    )
    op.add_column(
        "tasks",
        sa.Column(
            "final_answer_truncated",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("0"),
        ),
    )


def downgrade() -> None:
    op.drop_column("tasks", "final_answer_truncated")
    op.drop_column("tasks", "final_answer")
