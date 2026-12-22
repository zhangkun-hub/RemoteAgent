"""add WeCom app channel and callback inbox contracts

Revision ID: 4b2f8c7d9e1a
Revises: c1a7e6d4b902
Create Date: 2026-12-22
"""

from contextlib import contextmanager
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = "4b2f8c7d9e1a"
down_revision: Union[str, None] = "c1a7e6d4b902"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_MODE_CHECK = (
    "("
    "channel_type = 'wecom' "
    "AND bot_id IS NOT NULL "
    "AND secret_target IS NOT NULL "
    "AND corp_id IS NULL AND agent_id IS NULL "
    "AND callback_key IS NULL "
    "AND credential_provisioning_status IS NULL "
    "AND credential_provisioning_operation_id IS NULL "
    "AND credential_provisioning_started_at IS NULL "
    "AND credential_provisioning_error_code IS NULL"
    ") OR ("
    "channel_type = 'wecom_app' "
    "AND bot_id IS NULL AND secret_target IS NULL "
    "AND corp_id IS NOT NULL AND length(trim(corp_id)) > 0 "
    "AND agent_id IS NOT NULL AND agent_id > 0 "
    "AND callback_key IS NOT NULL "
    "AND length(trim(callback_key)) > 0"
    ")"
)

_CREDENTIAL_STATUS_CHECK = (
    "channel_type != 'wecom_app' OR ("
    "credential_provisioning_status IS NOT NULL "
    "AND credential_provisioning_status IN ("
    "'not_configured', 'configuring', 'partial_failure', 'configured'"
    ") AND ("
    "(credential_provisioning_status = 'not_configured' "
    "AND credential_provisioning_error_code IS NULL) OR "
    "(credential_provisioning_status = 'configuring' "
    "AND credential_provisioning_operation_id IS NOT NULL "
    "AND credential_provisioning_started_at IS NOT NULL "
    "AND credential_provisioning_error_code IS NULL) OR "
    "(credential_provisioning_status = 'configured' "
    "AND credential_provisioning_operation_id IS NOT NULL "
    "AND credential_provisioning_error_code IS NULL) OR "
    "(credential_provisioning_status = 'partial_failure' "
    "AND credential_provisioning_operation_id IS NOT NULL "
    "AND credential_provisioning_error_code IS NOT NULL "
    "AND length(trim(credential_provisioning_error_code)) > 0)"
    ")"
    ")"
)

@contextmanager
def _atomic_sqlite_ddl(bind):
    """Own one SQLite transaction; env.py restores foreign_keys after it."""
    raw = bind.connection.driver_connection
    if raw.in_transaction:
        raise RuntimeError(
            "Phase 4B migration requires no existing SQLite physical transaction"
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
            "channel_connectors",
            recreate="always",
        ) as batch:
            batch.drop_constraint(
                "ck_channel_connectors_type_wecom",
                type_="check",
            )
            batch.alter_column(
                "bot_id",
                existing_type=sa.String(255),
                nullable=True,
            )
            batch.alter_column(
                "secret_target",
                existing_type=sa.String(255),
                nullable=True,
            )
            batch.add_column(
                sa.Column("corp_id", sa.String(128), nullable=True)
            )
            batch.add_column(
                sa.Column("agent_id", sa.Integer(), nullable=True)
            )
            batch.add_column(
                sa.Column("callback_key", sa.String(64), nullable=True)
            )
            batch.add_column(
                sa.Column(
                    "credential_provisioning_status",
                    sa.String(30),
                    nullable=True,
                )
            )
            batch.add_column(
                sa.Column(
                    "credential_provisioning_operation_id",
                    sa.Uuid(native_uuid=False),
                    nullable=True,
                )
            )
            batch.add_column(
                sa.Column(
                    "credential_provisioning_started_at",
                    sa.DateTime(),
                    nullable=True,
                )
            )
            batch.add_column(
                sa.Column(
                    "credential_provisioning_error_code",
                    sa.String(80),
                    nullable=True,
                )
            )
            batch.create_check_constraint(
                "ck_channel_connectors_type",
                "channel_type IN ('wecom', 'wecom_app')",
            )
            batch.create_check_constraint(
                "ck_channel_connectors_mode_fields",
                _MODE_CHECK,
            )
            batch.create_check_constraint(
                "ck_channel_connectors_credential_status",
                _CREDENTIAL_STATUS_CHECK,
            )
            batch.create_unique_constraint(
                "uq_channel_connectors_corp_agent",
                ["corp_id", "agent_id"],
            )
            batch.create_unique_constraint(
                "uq_channel_connectors_callback_key",
                ["callback_key"],
            )

        with op.batch_alter_table(
            "channel_outbox_messages",
            recreate="always",
        ) as batch:
            batch.add_column(
                sa.Column(
                    "message_type",
                    sa.String(20),
                    server_default=sa.text("'markdown'"),
                    nullable=False,
                )
            )
            batch.create_check_constraint(
                "ck_channel_outbox_message_type",
                "message_type IN ('text', 'markdown')",
            )

        op.create_table(
            "channel_callback_inbox",
            sa.Column(
                "connector_id",
                sa.Uuid(native_uuid=False),
                nullable=False,
            ),
            sa.Column("platform_message_id", sa.String(255), nullable=False),
            sa.Column("platform_user_id", sa.String(255), nullable=False),
            sa.Column(
                "platform_conversation_id",
                sa.String(255),
                nullable=True,
            ),
            sa.Column(
                "conversation_type",
                sa.String(20),
                server_default=sa.text("'direct'"),
                nullable=False,
            ),
            sa.Column(
                "message_type",
                sa.String(20),
                server_default=sa.text("'text'"),
                nullable=False,
            ),
            sa.Column("text_content", sa.Text(), nullable=False),
            sa.Column("received_at", sa.DateTime(), nullable=False),
            sa.Column(
                "status",
                sa.String(30),
                server_default=sa.text("'received'"),
                nullable=False,
            ),
            sa.Column(
                "attempt_count",
                sa.Integer(),
                server_default=sa.text("0"),
                nullable=False,
            ),
            sa.Column("next_attempt_at", sa.DateTime(), nullable=True),
            sa.Column("claim_owner", sa.String(128), nullable=True),
            sa.Column(
                "claim_token",
                sa.Uuid(native_uuid=False),
                nullable=True,
            ),
            sa.Column("lease_expires_at", sa.DateTime(), nullable=True),
            sa.Column("result_code", sa.String(80), nullable=True),
            sa.Column("completed_at", sa.DateTime(), nullable=True),
            sa.Column("created_at", sa.DateTime(), nullable=False),
            sa.Column("updated_at", sa.DateTime(), nullable=False),
            sa.Column("id", sa.Uuid(native_uuid=False), nullable=False),
            sa.CheckConstraint(
                "conversation_type = 'direct'",
                name="ck_channel_callback_inbox_conversation_type",
            ),
            sa.CheckConstraint(
                "message_type = 'text'",
                name="ck_channel_callback_inbox_message_type",
            ),
            sa.CheckConstraint(
                "status IN ("
                "'received', 'processing', 'completed', 'rejected', "
                "'retryable_failed', 'failed'"
                ")",
                name="ck_channel_callback_inbox_status",
            ),
            sa.CheckConstraint(
                "attempt_count >= 0",
                name="ck_channel_callback_inbox_attempt_count",
            ),
            sa.CheckConstraint(
                "(status = 'processing' "
                "AND claim_owner IS NOT NULL "
                "AND claim_token IS NOT NULL "
                "AND lease_expires_at IS NOT NULL) OR "
                "(status <> 'processing' "
                "AND claim_owner IS NULL "
                "AND claim_token IS NULL "
                "AND lease_expires_at IS NULL)",
                name="ck_channel_callback_inbox_claim_fields",
            ),
            sa.CheckConstraint(
                "(status = 'retryable_failed' "
                "AND next_attempt_at IS NOT NULL) OR "
                "(status <> 'retryable_failed' "
                "AND next_attempt_at IS NULL)",
                name="ck_channel_callback_inbox_retry_fields",
            ),
            sa.ForeignKeyConstraint(
                ["connector_id"],
                ["channel_connectors.id"],
                name="fk_channel_callback_inbox_connector_id",
                ondelete="RESTRICT",
            ),
            sa.PrimaryKeyConstraint("id"),
            sa.UniqueConstraint(
                "connector_id",
                "platform_message_id",
                name="uq_channel_callback_inbox_connector_message",
            ),
        )
        op.create_index(
            "ix_channel_callback_inbox_claim",
            "channel_callback_inbox",
            [
                "connector_id",
                "status",
                "next_attempt_at",
                "lease_expires_at",
                "created_at",
            ],
            unique=False,
        )
    _assert_foreign_keys_valid(bind)


def downgrade() -> None:
    bind = op.get_bind()
    wecom_app_count = bind.execute(
        sa.text(
            "SELECT count(*) FROM channel_connectors "
            "WHERE channel_type = 'wecom_app'"
        )
    ).scalar_one()
    inbox_count = bind.execute(
        sa.text("SELECT count(*) FROM channel_callback_inbox")
    ).scalar_one()
    text_outbox_count = bind.execute(
        sa.text(
            "SELECT count(*) FROM channel_outbox_messages "
            "WHERE message_type = 'text'"
        )
    ).scalar_one()
    if wecom_app_count or inbox_count or text_outbox_count:
        raise RuntimeError(
            "Cannot downgrade Phase 4B while WeCom app data exists"
        )

    with _atomic_sqlite_ddl(bind):
        op.drop_index(
            "ix_channel_callback_inbox_claim",
            table_name="channel_callback_inbox",
        )
        op.drop_table("channel_callback_inbox")

        with op.batch_alter_table(
            "channel_outbox_messages",
            recreate="always",
        ) as batch:
            batch.drop_constraint(
                "ck_channel_outbox_message_type",
                type_="check",
            )
            batch.drop_column("message_type")

        with op.batch_alter_table(
            "channel_connectors",
            recreate="always",
        ) as batch:
            batch.drop_constraint(
                "ck_channel_connectors_credential_status",
                type_="check",
            )
            batch.drop_constraint(
                "ck_channel_connectors_mode_fields",
                type_="check",
            )
            batch.drop_constraint(
                "ck_channel_connectors_type",
                type_="check",
            )
            batch.drop_constraint(
                "uq_channel_connectors_callback_key",
                type_="unique",
            )
            batch.drop_constraint(
                "uq_channel_connectors_corp_agent",
                type_="unique",
            )
            batch.drop_column("credential_provisioning_error_code")
            batch.drop_column("credential_provisioning_started_at")
            batch.drop_column("credential_provisioning_operation_id")
            batch.drop_column("credential_provisioning_status")
            batch.drop_column("callback_key")
            batch.drop_column("agent_id")
            batch.drop_column("corp_id")
            batch.alter_column(
                "secret_target",
                existing_type=sa.String(255),
                nullable=False,
            )
            batch.alter_column(
                "bot_id",
                existing_type=sa.String(255),
                nullable=False,
            )
            batch.create_check_constraint(
                "ck_channel_connectors_type_wecom",
                "channel_type = 'wecom'",
            )
    _assert_foreign_keys_valid(bind)
