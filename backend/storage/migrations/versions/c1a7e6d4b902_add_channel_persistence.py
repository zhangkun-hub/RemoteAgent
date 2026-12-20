"""add channel persistence

Revision ID: c1a7e6d4b902
Revises: a8f3c2d9e4b1
Create Date: 2026-12-20
"""

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = "c1a7e6d4b902"
down_revision: Union[str, None] = "a8f3c2d9e4b1"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "channel_connectors",
        sa.Column("channel_type", sa.String(length=30), nullable=False),
        sa.Column(
            "enabled",
            sa.Boolean(),
            server_default=sa.false(),
            nullable=False,
        ),
        sa.Column("bot_id", sa.String(length=255), nullable=False),
        sa.Column("secret_target", sa.String(length=255), nullable=False),
        sa.Column("created_at", sa.DateTime(), nullable=False),
        sa.Column("updated_at", sa.DateTime(), nullable=False),
        sa.Column("id", sa.Uuid(native_uuid=False), nullable=False),
        sa.CheckConstraint(
            "channel_type = 'wecom'",
            name="ck_channel_connectors_type_wecom",
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "channel_type",
            "bot_id",
            name="uq_channel_connectors_type_bot",
        ),
    )

    op.create_table(
        "channel_identities",
        sa.Column("connector_id", sa.Uuid(native_uuid=False), nullable=False),
        sa.Column("platform_user_id", sa.String(length=255), nullable=False),
        sa.Column("user_id", sa.Uuid(native_uuid=False), nullable=False),
        sa.Column(
            "enabled",
            sa.Boolean(),
            server_default=sa.true(),
            nullable=False,
        ),
        sa.Column("revoked_at", sa.DateTime(), nullable=True),
        sa.Column("last_verified_at", sa.DateTime(), nullable=True),
        sa.Column("created_at", sa.DateTime(), nullable=False),
        sa.Column("updated_at", sa.DateTime(), nullable=False),
        sa.Column("id", sa.Uuid(native_uuid=False), nullable=False),
        sa.CheckConstraint(
            "revoked_at IS NULL OR enabled = 0",
            name="ck_channel_identities_revoked_disabled",
        ),
        sa.ForeignKeyConstraint(
            ["connector_id"],
            ["channel_connectors.id"],
            name="fk_channel_identities_connector_id",
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["user_id"],
            ["users.id"],
            name="fk_channel_identities_user_id",
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "id",
            "connector_id",
            name="uq_channel_identities_id_connector",
        ),
    )
    op.create_index(
        "uq_channel_identity_active",
        "channel_identities",
        ["connector_id", "platform_user_id"],
        unique=True,
        sqlite_where=sa.text("revoked_at IS NULL"),
    )
    op.create_index(
        "ix_channel_identities_user_id",
        "channel_identities",
        ["user_id"],
        unique=False,
    )
    op.create_index(
        "ix_channel_identities_connector_enabled",
        "channel_identities",
        ["connector_id", "enabled"],
        unique=False,
    )

    op.create_table(
        "channel_inbound_messages",
        sa.Column("connector_id", sa.Uuid(native_uuid=False), nullable=False),
        sa.Column("identity_id", sa.Uuid(native_uuid=False), nullable=False),
        sa.Column("platform_message_id", sa.String(length=255), nullable=False),
        sa.Column(
            "command_status",
            sa.String(length=20),
            server_default=sa.text("'received'"),
            nullable=False,
        ),
        sa.Column("normalized_command", sa.JSON(), nullable=True),
        sa.Column("result_code", sa.String(length=80), nullable=True),
        sa.Column("created_at", sa.DateTime(), nullable=False),
        sa.Column("processing_started_at", sa.DateTime(), nullable=True),
        sa.Column("completed_at", sa.DateTime(), nullable=True),
        sa.Column("id", sa.Uuid(native_uuid=False), nullable=False),
        sa.CheckConstraint(
            "command_status IN "
            "('received', 'processing', 'completed', 'failed', 'rejected')",
            name="ck_channel_inbound_command_status",
        ),
        sa.ForeignKeyConstraint(
            ["connector_id"],
            ["channel_connectors.id"],
            name="fk_channel_inbound_connector_id",
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["identity_id", "connector_id"],
            ["channel_identities.id", "channel_identities.connector_id"],
            name="fk_channel_inbound_identity_connector",
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "connector_id",
            "platform_message_id",
            name="uq_channel_inbound_connector_message",
        ),
        sa.UniqueConstraint(
            "id",
            "connector_id",
            "identity_id",
            name="uq_channel_inbound_id_connector_identity",
        ),
    )
    op.create_index(
        "ix_channel_inbound_connector_status_created",
        "channel_inbound_messages",
        ["connector_id", "command_status", "created_at"],
        unique=False,
    )
    op.create_index(
        "ix_channel_inbound_identity_created",
        "channel_inbound_messages",
        ["identity_id", "created_at"],
        unique=False,
    )

    op.create_table(
        "channel_task_links",
        sa.Column("task_id", sa.Uuid(native_uuid=False), nullable=False),
        sa.Column("connector_id", sa.Uuid(native_uuid=False), nullable=False),
        sa.Column("identity_id", sa.Uuid(native_uuid=False), nullable=False),
        sa.Column(
            "origin_inbound_message_id",
            sa.Uuid(native_uuid=False),
            nullable=False,
        ),
        sa.Column("created_at", sa.DateTime(), nullable=False),
        sa.Column("id", sa.Uuid(native_uuid=False), nullable=False),
        sa.ForeignKeyConstraint(
            ["connector_id"],
            ["channel_connectors.id"],
            name="fk_channel_task_links_connector_id",
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["identity_id", "connector_id"],
            ["channel_identities.id", "channel_identities.connector_id"],
            name="fk_channel_task_links_identity_connector",
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["origin_inbound_message_id", "connector_id", "identity_id"],
            [
                "channel_inbound_messages.id",
                "channel_inbound_messages.connector_id",
                "channel_inbound_messages.identity_id",
            ],
            name="fk_channel_task_links_origin_identity_connector",
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["task_id"],
            ["tasks.id"],
            name="fk_channel_task_links_task_id",
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "task_id",
            name="uq_channel_task_links_task_id",
        ),
        sa.UniqueConstraint(
            "origin_inbound_message_id",
            name="uq_channel_task_links_origin_inbound",
        ),
    )

    op.create_table(
        "channel_outbox_messages",
        sa.Column("connector_id", sa.Uuid(native_uuid=False), nullable=False),
        sa.Column("identity_id", sa.Uuid(native_uuid=False), nullable=False),
        sa.Column("message_kind", sa.String(length=50), nullable=False),
        sa.Column("dedupe_key", sa.String(length=255), nullable=False),
        sa.Column(
            "source_inbound_message_id",
            sa.Uuid(native_uuid=False),
            nullable=True,
        ),
        sa.Column(
            "source_task_event_id",
            sa.Uuid(native_uuid=False),
            nullable=True,
        ),
        sa.Column("task_id", sa.Uuid(native_uuid=False), nullable=True),
        sa.Column("payload_summary", sa.Text(), nullable=True),
        sa.Column(
            "status",
            sa.String(length=20),
            server_default=sa.text("'pending'"),
            nullable=False,
        ),
        sa.Column(
            "attempt_count",
            sa.Integer(),
            server_default=sa.text("0"),
            nullable=False,
        ),
        sa.Column("next_attempt_at", sa.DateTime(), nullable=True),
        sa.Column("claim_owner", sa.String(length=128), nullable=True),
        sa.Column("claim_token", sa.Uuid(native_uuid=False), nullable=True),
        sa.Column("lease_expires_at", sa.DateTime(), nullable=True),
        sa.Column("platform_request_id", sa.String(length=255), nullable=True),
        sa.Column("last_error_code", sa.String(length=80), nullable=True),
        sa.Column("sent_at", sa.DateTime(), nullable=True),
        sa.Column("created_at", sa.DateTime(), nullable=False),
        sa.Column("updated_at", sa.DateTime(), nullable=False),
        sa.Column("id", sa.Uuid(native_uuid=False), nullable=False),
        sa.CheckConstraint(
            "status IN ('pending', 'sending', 'sent', 'failed')",
            name="ck_channel_outbox_status",
        ),
        sa.CheckConstraint(
            "(source_inbound_message_id IS NOT NULL "
            "AND source_task_event_id IS NULL) OR "
            "(source_inbound_message_id IS NULL "
            "AND source_task_event_id IS NOT NULL)",
            name="ck_channel_outbox_one_source",
        ),
        sa.CheckConstraint(
            "(status = 'sending' AND claim_owner IS NOT NULL "
            "AND claim_token IS NOT NULL AND lease_expires_at IS NOT NULL) OR "
            "(status <> 'sending' AND claim_owner IS NULL "
            "AND claim_token IS NULL AND lease_expires_at IS NULL)",
            name="ck_channel_outbox_claim_fields",
        ),
        sa.CheckConstraint(
            "attempt_count >= 0",
            name="ck_channel_outbox_attempt_count_nonnegative",
        ),
        sa.ForeignKeyConstraint(
            ["connector_id"],
            ["channel_connectors.id"],
            name="fk_channel_outbox_connector_id",
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["identity_id", "connector_id"],
            ["channel_identities.id", "channel_identities.connector_id"],
            name="fk_channel_outbox_identity_connector",
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["source_inbound_message_id", "connector_id", "identity_id"],
            [
                "channel_inbound_messages.id",
                "channel_inbound_messages.connector_id",
                "channel_inbound_messages.identity_id",
            ],
            name="fk_channel_outbox_source_inbound_identity_connector",
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["source_task_event_id"],
            ["task_events.id"],
            name="fk_channel_outbox_source_task_event",
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["task_id"],
            ["tasks.id"],
            name="fk_channel_outbox_task_id",
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "connector_id",
            "dedupe_key",
            name="uq_channel_outbox_connector_dedupe",
        ),
        sa.UniqueConstraint(
            "source_inbound_message_id",
            name="uq_channel_outbox_source_inbound",
        ),
        sa.UniqueConstraint(
            "source_task_event_id",
            name="uq_channel_outbox_source_task_event",
        ),
    )
    op.create_index(
        "ix_channel_outbox_claim",
        "channel_outbox_messages",
        ["status", "next_attempt_at", "lease_expires_at", "created_at"],
        unique=False,
    )
    op.create_index(
        "ix_channel_outbox_connector_status",
        "channel_outbox_messages",
        ["connector_id", "status"],
        unique=False,
    )


def downgrade() -> None:
    op.drop_index(
        "ix_channel_outbox_connector_status",
        table_name="channel_outbox_messages",
    )
    op.drop_index(
        "ix_channel_outbox_claim",
        table_name="channel_outbox_messages",
    )
    op.drop_table("channel_outbox_messages")
    op.drop_table("channel_task_links")
    op.drop_index(
        "ix_channel_inbound_identity_created",
        table_name="channel_inbound_messages",
    )
    op.drop_index(
        "ix_channel_inbound_connector_status_created",
        table_name="channel_inbound_messages",
    )
    op.drop_table("channel_inbound_messages")
    op.drop_index(
        "ix_channel_identities_connector_enabled",
        table_name="channel_identities",
    )
    op.drop_index(
        "ix_channel_identities_user_id",
        table_name="channel_identities",
    )
    op.drop_index(
        "uq_channel_identity_active",
        table_name="channel_identities",
    )
    op.drop_table("channel_identities")
    op.drop_table("channel_connectors")
