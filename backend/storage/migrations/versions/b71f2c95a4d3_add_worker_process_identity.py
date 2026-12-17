"""add worker process identity and task ownership constraints

Revision ID: b71f2c95a4d3
Revises: e663574735dd
Create Date: 2026-12-16
"""

from typing import Sequence, Union
from uuid import uuid4

from alembic import op
import sqlalchemy as sa


revision: str = "b71f2c95a4d3"
down_revision: Union[str, None] = "e663574735dd"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "workers",
        sa.Column("instance_id", sa.Uuid(native_uuid=False), nullable=True),
    )
    op.add_column("workers", sa.Column("process_id", sa.Integer(), nullable=True))
    op.add_column(
        "workers", sa.Column("process_started_at", sa.DateTime(), nullable=True)
    )

    connection = op.get_bind()
    worker_ids = connection.execute(sa.text("SELECT id FROM workers")).scalars().all()
    for worker_pk in worker_ids:
        connection.execute(
            sa.text("UPDATE workers SET instance_id = :instance_id WHERE id = :id"),
            {"instance_id": uuid4().hex, "id": worker_pk},
        )

    with op.batch_alter_table("workers") as batch_op:
        batch_op.alter_column(
            "instance_id",
            existing_type=sa.Uuid(native_uuid=False),
            nullable=False,
        )
        batch_op.create_unique_constraint("uq_workers_instance_id", ["instance_id"])
        batch_op.create_unique_constraint(
            "uq_workers_current_task_id", ["current_task_id"]
        )


def downgrade() -> None:
    with op.batch_alter_table("workers") as batch_op:
        batch_op.drop_constraint("uq_workers_current_task_id", type_="unique")
        batch_op.drop_constraint("uq_workers_instance_id", type_="unique")
        batch_op.drop_column("process_started_at")
        batch_op.drop_column("process_id")
        batch_op.drop_column("instance_id")
