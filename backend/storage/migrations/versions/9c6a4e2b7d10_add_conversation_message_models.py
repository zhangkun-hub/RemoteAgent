"""add conversation and message models

Revision ID: 9c6a4e2b7d10
Revises: 2f6b9c4d8e1a
Create Date: 2026-12-24
"""

from collections.abc import Sequence
from contextlib import contextmanager

from alembic import op
import sqlalchemy as sa


revision: str = "9c6a4e2b7d10"
down_revision: str | Sequence[str] | None = "2f6b9c4d8e1a"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


_MESSAGE_CONTENT_SHAPE_CHECK = (
    "("
    "role = 'user' AND status = 'completed' "
    "AND length(trim(content)) > 0"
    ") OR ("
    "role = 'assistant' AND ("
    "(status = 'pending' AND content = '') OR "
    "(status IN ('completed', 'failed', 'cancelled') "
    "AND length(trim(content)) > 0)"
    ")"
    ")"
)

_SESSION_EXECUTION_CONTEXT_CHECK = (
    "("
    "project_id IS NOT NULL AND workspace_root IS NULL"
    ") OR ("
    "project_id IS NULL "
    "AND conversation_id IS NOT NULL "
    "AND workspace_root IS NOT NULL"
    ")"
)


@contextmanager
def _atomic_sqlite_ddl(bind):
    """Own one SQLite transaction; env.py restores foreign_keys afterward."""
    raw = bind.connection.driver_connection
    if raw.in_transaction:
        raise RuntimeError(
            "M4-2 migration requires no existing SQLite physical transaction"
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
        op.create_table(
            "conversations",
            sa.Column(
                "user_id",
                sa.Uuid(native_uuid=False),
                nullable=False,
            ),
            sa.Column("title", sa.String(length=200), nullable=True),
            sa.Column(
                "status",
                sa.String(length=20),
                server_default=sa.text("'active'"),
                nullable=False,
            ),
            sa.Column("last_message_at", sa.DateTime(), nullable=True),
            sa.Column(
                "id",
                sa.Uuid(native_uuid=False),
                nullable=False,
            ),
            sa.Column("created_at", sa.DateTime(), nullable=False),
            sa.Column("updated_at", sa.DateTime(), nullable=False),
            sa.CheckConstraint(
                "status IN ('active', 'archived')",
                name="ck_conversations_status",
            ),
            sa.ForeignKeyConstraint(
                ["user_id"],
                ["users.id"],
                name="fk_conversations_user_id",
                ondelete="RESTRICT",
            ),
            sa.PrimaryKeyConstraint("id"),
        )
        op.create_index(
            "ix_conversations_user_status_updated",
            "conversations",
            ["user_id", "status", "updated_at"],
            unique=False,
        )
        op.create_index(
            "ix_conversations_user_last_message",
            "conversations",
            ["user_id", "last_message_at"],
            unique=False,
        )

        op.create_table(
            "conversation_channel_bindings",
            sa.Column(
                "conversation_id",
                sa.Uuid(native_uuid=False),
                nullable=False,
            ),
            sa.Column(
                "connector_id",
                sa.Uuid(native_uuid=False),
                nullable=False,
            ),
            sa.Column(
                "identity_id",
                sa.Uuid(native_uuid=False),
                nullable=False,
            ),
            sa.Column(
                "external_conversation_id",
                sa.String(length=255),
                nullable=True,
            ),
            sa.Column(
                "conversation_type",
                sa.String(length=20),
                server_default=sa.text("'direct'"),
                nullable=False,
            ),
            sa.Column(
                "status",
                sa.String(length=20),
                server_default=sa.text("'active'"),
                nullable=False,
            ),
            sa.Column(
                "id",
                sa.Uuid(native_uuid=False),
                nullable=False,
            ),
            sa.Column("created_at", sa.DateTime(), nullable=False),
            sa.Column("updated_at", sa.DateTime(), nullable=False),
            sa.CheckConstraint(
                "conversation_type = 'direct'",
                name="ck_conversation_channel_bindings_type",
            ),
            sa.CheckConstraint(
                "status IN ('active', 'archived')",
                name="ck_conversation_channel_bindings_status",
            ),
            sa.CheckConstraint(
                "external_conversation_id IS NULL "
                "OR length(trim(external_conversation_id)) > 0",
                name=(
                    "ck_conversation_channel_bindings_external_nonblank"
                ),
            ),
            sa.ForeignKeyConstraint(
                ["conversation_id"],
                ["conversations.id"],
                name=(
                    "fk_conversation_channel_bindings_conversation_id"
                ),
                ondelete="RESTRICT",
            ),
            sa.ForeignKeyConstraint(
                ["connector_id"],
                ["channel_connectors.id"],
                name="fk_conversation_channel_bindings_connector_id",
                ondelete="RESTRICT",
            ),
            sa.ForeignKeyConstraint(
                ["identity_id", "connector_id"],
                [
                    "channel_identities.id",
                    "channel_identities.connector_id",
                ],
                name=(
                    "fk_conversation_channel_bindings_identity_connector"
                ),
                ondelete="RESTRICT",
            ),
            sa.PrimaryKeyConstraint("id"),
        )
        op.create_index(
            "uq_conversation_channel_direct_active",
            "conversation_channel_bindings",
            ["connector_id", "identity_id"],
            unique=True,
            sqlite_where=sa.text(
                "status = 'active' AND conversation_type = 'direct'"
            ),
        )
        op.create_index(
            "uq_conversation_channel_external_active",
            "conversation_channel_bindings",
            ["connector_id", "external_conversation_id"],
            unique=True,
            sqlite_where=sa.text(
                "status = 'active' "
                "AND external_conversation_id IS NOT NULL"
            ),
        )
        op.create_index(
            "ix_conversation_channel_conversation",
            "conversation_channel_bindings",
            ["conversation_id", "status"],
            unique=False,
        )
        op.create_index(
            "ix_conversation_channel_connector",
            "conversation_channel_bindings",
            ["connector_id", "status"],
            unique=False,
        )

        with op.batch_alter_table(
            "sessions",
            recreate="always",
        ) as batch:
            batch.alter_column(
                "project_id",
                existing_type=sa.Uuid(native_uuid=False),
                nullable=True,
            )
            batch.add_column(
                sa.Column(
                    "conversation_id",
                    sa.Uuid(native_uuid=False),
                    nullable=True,
                )
            )
            batch.add_column(
                sa.Column(
                    "workspace_root",
                    sa.String(length=1024),
                    nullable=True,
                )
            )
            batch.create_foreign_key(
                "fk_sessions_conversation_id",
                "conversations",
                ["conversation_id"],
                ["id"],
                ondelete="RESTRICT",
            )
            batch.create_check_constraint(
                "ck_sessions_execution_context",
                _SESSION_EXECUTION_CONTEXT_CHECK,
            )
        op.create_index(
            "ix_sessions_conversation_id",
            "sessions",
            ["conversation_id"],
            unique=False,
        )

        with op.batch_alter_table(
            "tasks",
            recreate="always",
        ) as batch:
            batch.alter_column(
                "project_id",
                existing_type=sa.Uuid(native_uuid=False),
                nullable=True,
            )

        op.create_table(
            "conversation_messages",
            sa.Column(
                "conversation_id",
                sa.Uuid(native_uuid=False),
                nullable=False,
            ),
            sa.Column("sequence", sa.Integer(), nullable=False),
            sa.Column("role", sa.String(length=16), nullable=False),
            sa.Column("content", sa.Text(), nullable=False),
            sa.Column("status", sa.String(length=20), nullable=False),
            sa.Column(
                "task_id",
                sa.Uuid(native_uuid=False),
                nullable=True,
            ),
            sa.Column(
                "client_message_id",
                sa.String(length=128),
                nullable=True,
            ),
            sa.Column(
                "source_inbound_message_id",
                sa.Uuid(native_uuid=False),
                nullable=True,
            ),
            sa.Column("metadata", sa.JSON(), nullable=True),
            sa.Column(
                "id",
                sa.Uuid(native_uuid=False),
                nullable=False,
            ),
            sa.Column("created_at", sa.DateTime(), nullable=False),
            sa.Column("updated_at", sa.DateTime(), nullable=False),
            sa.CheckConstraint(
                "role IN ('user', 'assistant')",
                name="ck_conversation_messages_role",
            ),
            sa.CheckConstraint(
                "status IN ('pending', 'completed', 'failed', 'cancelled')",
                name="ck_conversation_messages_status",
            ),
            sa.CheckConstraint(
                _MESSAGE_CONTENT_SHAPE_CHECK,
                name="ck_conversation_messages_content_shape",
            ),
            sa.CheckConstraint(
                "source_inbound_message_id IS NULL OR role = 'user'",
                name="ck_conversation_messages_source_role",
            ),
            sa.CheckConstraint(
                "client_message_id IS NULL "
                "OR length(trim(client_message_id)) > 0",
                name="ck_conversation_messages_client_id_nonblank",
            ),
            sa.ForeignKeyConstraint(
                ["conversation_id"],
                ["conversations.id"],
                name="fk_conversation_messages_conversation_id",
                ondelete="RESTRICT",
            ),
            sa.ForeignKeyConstraint(
                ["task_id"],
                ["tasks.id"],
                name="fk_conversation_messages_task_id",
                ondelete="RESTRICT",
            ),
            sa.ForeignKeyConstraint(
                ["source_inbound_message_id"],
                ["channel_inbound_messages.id"],
                name=(
                    "fk_conversation_messages_source_inbound_message_id"
                ),
                ondelete="RESTRICT",
            ),
            sa.PrimaryKeyConstraint("id"),
            sa.UniqueConstraint(
                "conversation_id",
                "sequence",
                name="uq_conversation_messages_sequence",
            ),
        )
        op.create_index(
            "ix_conversation_messages_conversation_created",
            "conversation_messages",
            ["conversation_id", "created_at"],
            unique=False,
        )
        op.create_index(
            "ix_conversation_messages_task",
            "conversation_messages",
            ["task_id"],
            unique=False,
        )
        op.create_index(
            "uq_conversation_messages_client_id",
            "conversation_messages",
            ["conversation_id", "client_message_id"],
            unique=True,
            sqlite_where=sa.text("client_message_id IS NOT NULL"),
        )
        op.create_index(
            "uq_conversation_messages_source_inbound",
            "conversation_messages",
            ["source_inbound_message_id"],
            unique=True,
            sqlite_where=sa.text(
                "source_inbound_message_id IS NOT NULL"
            ),
        )
        op.create_index(
            "uq_conversation_messages_task_role",
            "conversation_messages",
            ["task_id", "role"],
            unique=True,
            sqlite_where=sa.text("task_id IS NOT NULL"),
        )

    _assert_foreign_keys_valid(bind)


def downgrade() -> None:
    bind = op.get_bind()
    counts = {
        "conversations": bind.execute(
            sa.text("SELECT count(*) FROM conversations")
        ).scalar_one(),
        "conversation_messages": bind.execute(
            sa.text("SELECT count(*) FROM conversation_messages")
        ).scalar_one(),
        "conversation_channel_bindings": bind.execute(
            sa.text(
                "SELECT count(*) FROM conversation_channel_bindings"
            )
        ).scalar_one(),
        "conversation_sessions": bind.execute(
            sa.text(
                "SELECT count(*) FROM sessions "
                "WHERE conversation_id IS NOT NULL "
                "OR workspace_root IS NOT NULL"
            )
        ).scalar_one(),
        "projectless_tasks": bind.execute(
            sa.text(
                "SELECT count(*) FROM tasks WHERE project_id IS NULL"
            )
        ).scalar_one(),
    }
    if any(counts.values()):
        raise RuntimeError(
            "Cannot downgrade M4 conversation schema while data exists: "
            + ", ".join(
                f"{name}={count}"
                for name, count in counts.items()
                if count
            )
        )

    with _atomic_sqlite_ddl(bind):
        op.drop_index(
            "uq_conversation_messages_client_id",
            table_name="conversation_messages",
        )
        op.drop_index(
            "uq_conversation_messages_source_inbound",
            table_name="conversation_messages",
        )
        op.drop_index(
            "uq_conversation_messages_task_role",
            table_name="conversation_messages",
        )
        op.drop_index(
            "ix_conversation_messages_conversation_created",
            table_name="conversation_messages",
        )
        op.drop_index(
            "ix_conversation_messages_task",
            table_name="conversation_messages",
        )
        op.drop_table("conversation_messages")

        op.drop_index(
            "uq_conversation_channel_direct_active",
            table_name="conversation_channel_bindings",
        )
        op.drop_index(
            "uq_conversation_channel_external_active",
            table_name="conversation_channel_bindings",
        )
        op.drop_index(
            "ix_conversation_channel_conversation",
            table_name="conversation_channel_bindings",
        )
        op.drop_index(
            "ix_conversation_channel_connector",
            table_name="conversation_channel_bindings",
        )
        op.drop_table("conversation_channel_bindings")

        with op.batch_alter_table(
            "tasks",
            recreate="always",
        ) as batch:
            batch.alter_column(
                "project_id",
                existing_type=sa.Uuid(native_uuid=False),
                nullable=False,
            )

        op.drop_index(
            "ix_sessions_conversation_id",
            table_name="sessions",
        )
        with op.batch_alter_table(
            "sessions",
            recreate="always",
        ) as batch:
            batch.drop_constraint(
                "ck_sessions_execution_context",
                type_="check",
            )
            batch.drop_constraint(
                "fk_sessions_conversation_id",
                type_="foreignkey",
            )
            batch.drop_column("workspace_root")
            batch.drop_column("conversation_id")
            batch.alter_column(
                "project_id",
                existing_type=sa.Uuid(native_uuid=False),
                nullable=False,
            )

        op.drop_index(
            "ix_conversations_user_status_updated",
            table_name="conversations",
        )
        op.drop_index(
            "ix_conversations_user_last_message",
            table_name="conversations",
        )
        op.drop_table("conversations")

    _assert_foreign_keys_valid(bind)
