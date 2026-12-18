"""add task policy decision

Revision ID: a8f3c2d9e4b1
Revises: 7d2e4b9a1c3f
Create Date: 2026-12-19
"""

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = "a8f3c2d9e4b1"
down_revision: Union[str, None] = "7d2e4b9a1c3f"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "tasks",
        sa.Column("policy_decision_json", sa.JSON(), nullable=True),
    )
    op.add_column(
        "tasks",
        sa.Column(
            "policy_decision_required",
            sa.Boolean(),
            nullable=False,
            server_default=sa.false(),
        ),
    )
    with op.batch_alter_table("tasks") as batch_op:
        batch_op.alter_column(
            "policy_decision_required",
            existing_type=sa.Boolean(),
            nullable=False,
            server_default=sa.true(),
        )


def downgrade() -> None:
    op.drop_column("tasks", "policy_decision_required")
    op.drop_column("tasks", "policy_decision_json")
