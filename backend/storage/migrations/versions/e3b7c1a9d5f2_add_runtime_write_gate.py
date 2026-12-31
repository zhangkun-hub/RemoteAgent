"""add runtime write gate

Revision ID: e3b7c1a9d5f2
Revises: d8a4e1c7b2f3
Create Date: 2026-12-31
"""

from collections.abc import Sequence
from datetime import UTC, datetime

from alembic import op
import sqlalchemy as sa


revision: str = "e3b7c1a9d5f2"
down_revision: str | Sequence[str] | None = "d8a4e1c7b2f3"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    table = op.create_table(
        "runtime_write_gates",
        sa.Column("id", sa.Integer(), nullable=False),
        sa.Column(
            "state",
            sa.String(length=16),
            nullable=False,
        ),
        sa.Column("epoch", sa.Integer(), nullable=False),
        sa.Column(
            "updated_at",
            sa.DateTime(),
            nullable=False,
        ),
        sa.Column(
            "updated_by",
            sa.String(length=200),
            nullable=False,
        ),
        sa.CheckConstraint(
            "id = 1",
            name="ck_runtime_write_gates_singleton",
        ),
        sa.CheckConstraint(
            "state IN ('open', 'closed')",
            name="ck_runtime_write_gates_state",
        ),
        sa.PrimaryKeyConstraint("id"),
    )
    op.bulk_insert(
        table,
        [
            {
                "id": 1,
                "state": "closed",
                "epoch": 0,
                "updated_at": datetime.now(UTC).replace(tzinfo=None),
                "updated_by": "migration",
            }
        ],
    )


def downgrade() -> None:
    op.drop_table("runtime_write_gates")
