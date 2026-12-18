"""add user role and auth event actor

Revision ID: 7d2e4b9a1c3f
Revises: f3c9a1d2e4b6
Create Date: 2026-12-18
"""

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = "7d2e4b9a1c3f"
down_revision: Union[str, None] = "f3c9a1d2e4b6"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # SQLite supports ADD COLUMN with an inline CHECK; existing rows receive
    # the 'user' default and are never promoted to admin by the migration.
    op.execute(
        sa.text(
            "ALTER TABLE users ADD COLUMN role VARCHAR(20) NOT NULL "
            "DEFAULT 'user' CONSTRAINT ck_users_role_valid "
            "CHECK (role IN ('user', 'admin'))"
        )
    )
    with op.batch_alter_table("auth_events") as batch_op:
        batch_op.add_column(
            sa.Column("actor_user_id", sa.Uuid(native_uuid=False), nullable=True)
        )
        batch_op.create_foreign_key(
            "fk_auth_events_actor_user_id",
            "users",
            ["actor_user_id"],
            ["id"],
            ondelete="RESTRICT",
        )
    op.create_index(
        "ix_auth_events_actor_user_id",
        "auth_events",
        ["actor_user_id"],
        unique=False,
    )


def downgrade() -> None:
    op.drop_index("ix_auth_events_actor_user_id", table_name="auth_events")
    with op.batch_alter_table("auth_events") as batch_op:
        batch_op.drop_constraint("fk_auth_events_actor_user_id", type_="foreignkey")
        batch_op.drop_column("actor_user_id")
    op.execute(sa.text("ALTER TABLE users DROP COLUMN role"))
