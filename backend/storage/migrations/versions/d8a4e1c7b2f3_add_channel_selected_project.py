"""add ChannelIdentity default Project selection

Revision ID: d8a4e1c7b2f3
Revises: c4f2b8d9a1e7
Create Date: 2026-12-30
"""

from collections.abc import Sequence

from alembic import op
import sqlalchemy as sa


revision: str = "d8a4e1c7b2f3"
down_revision: str | Sequence[str] | None = "c4f2b8d9a1e7"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    with op.batch_alter_table("channel_identities") as batch:
        batch.add_column(
            sa.Column(
                "selected_project_id",
                sa.Uuid(native_uuid=False),
                nullable=True,
            )
        )
        batch.create_foreign_key(
            "fk_channel_identities_selected_project_id",
            "projects",
            ["selected_project_id"],
            ["id"],
            ondelete="RESTRICT",
        )
        batch.create_index(
            "ix_channel_identities_selected_project_id",
            ["selected_project_id"],
            unique=False,
        )


def downgrade() -> None:
    with op.batch_alter_table("channel_identities") as batch:
        batch.drop_index("ix_channel_identities_selected_project_id")
        batch.drop_constraint(
            "fk_channel_identities_selected_project_id",
            type_="foreignkey",
        )
        batch.drop_column("selected_project_id")
