"""Durable outbound channel message and its delivery lease."""

from datetime import datetime
from uuid import UUID

from sqlalchemy import (
    CheckConstraint,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    Uuid,
    text,
)
from sqlalchemy.orm import Mapped, mapped_column

from backend.storage.models.base import (
    Base,
    TimestampMixin,
    UTCDateTime,
    UUIDPrimaryKeyMixin,
)


class ChannelOutboxMessage(UUIDPrimaryKeyMixin, TimestampMixin, Base):
    __tablename__ = "channel_outbox_messages"
    __table_args__ = (
        UniqueConstraint(
            "connector_id",
            "dedupe_key",
            name="uq_channel_outbox_connector_dedupe",
        ),
        UniqueConstraint(
            "source_inbound_message_id",
            name="uq_channel_outbox_source_inbound",
        ),
        UniqueConstraint(
            "source_task_event_id",
            name="uq_channel_outbox_source_task_event",
        ),
        ForeignKeyConstraint(
            ["identity_id", "connector_id"],
            ["channel_identities.id", "channel_identities.connector_id"],
            name="fk_channel_outbox_identity_connector",
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["source_inbound_message_id", "connector_id", "identity_id"],
            [
                "channel_inbound_messages.id",
                "channel_inbound_messages.connector_id",
                "channel_inbound_messages.identity_id",
            ],
            name="fk_channel_outbox_source_inbound_identity_connector",
            ondelete="RESTRICT",
        ),
        CheckConstraint(
            "status IN ('pending', 'sending', 'sent', 'failed')",
            name="ck_channel_outbox_status",
        ),
        CheckConstraint(
            "(source_inbound_message_id IS NOT NULL "
            "AND source_task_event_id IS NULL) OR "
            "(source_inbound_message_id IS NULL "
            "AND source_task_event_id IS NOT NULL)",
            name="ck_channel_outbox_one_source",
        ),
        CheckConstraint(
            "(status = 'sending' AND claim_owner IS NOT NULL "
            "AND claim_token IS NOT NULL AND lease_expires_at IS NOT NULL) OR "
            "(status <> 'sending' AND claim_owner IS NULL "
            "AND claim_token IS NULL AND lease_expires_at IS NULL)",
            name="ck_channel_outbox_claim_fields",
        ),
        CheckConstraint(
            "attempt_count >= 0",
            name="ck_channel_outbox_attempt_count_nonnegative",
        ),
        CheckConstraint(
            "message_type IN ('text', 'markdown')",
            name="ck_channel_outbox_message_type",
        ),
        Index(
            "ix_channel_outbox_claim",
            "status",
            "next_attempt_at",
            "lease_expires_at",
            "created_at",
        ),
        Index(
            "ix_channel_outbox_connector_status",
            "connector_id",
            "status",
        ),
    )

    connector_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True, native_uuid=False),
        ForeignKey(
            "channel_connectors.id",
            ondelete="RESTRICT",
            name="fk_channel_outbox_connector_id",
        ),
        nullable=False,
    )
    identity_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True, native_uuid=False),
        nullable=False,
    )
    message_kind: Mapped[str] = mapped_column(String(50), nullable=False)
    message_type: Mapped[str] = mapped_column(
        String(20),
        default="markdown",
        server_default=text("'markdown'"),
        nullable=False,
    )
    dedupe_key: Mapped[str] = mapped_column(String(255), nullable=False)
    source_inbound_message_id: Mapped[UUID | None] = mapped_column(
        Uuid(as_uuid=True, native_uuid=False),
        nullable=True,
    )
    source_task_event_id: Mapped[UUID | None] = mapped_column(
        Uuid(as_uuid=True, native_uuid=False),
        ForeignKey(
            "task_events.id",
            ondelete="RESTRICT",
            name="fk_channel_outbox_source_task_event",
        ),
        nullable=True,
    )
    task_id: Mapped[UUID | None] = mapped_column(
        Uuid(as_uuid=True, native_uuid=False),
        ForeignKey(
            "tasks.id",
            ondelete="RESTRICT",
            name="fk_channel_outbox_task_id",
        ),
        nullable=True,
    )
    payload_summary: Mapped[str | None] = mapped_column(Text, nullable=True)
    status: Mapped[str] = mapped_column(
        String(20),
        default="pending",
        server_default=text("'pending'"),
        nullable=False,
    )
    attempt_count: Mapped[int] = mapped_column(
        Integer,
        default=0,
        server_default=text("0"),
        nullable=False,
    )
    next_attempt_at: Mapped[datetime | None] = mapped_column(
        UTCDateTime(),
        nullable=True,
    )
    claim_owner: Mapped[str | None] = mapped_column(String(128), nullable=True)
    claim_token: Mapped[UUID | None] = mapped_column(
        Uuid(as_uuid=True, native_uuid=False),
        nullable=True,
    )
    lease_expires_at: Mapped[datetime | None] = mapped_column(
        UTCDateTime(),
        nullable=True,
    )
    platform_request_id: Mapped[str | None] = mapped_column(
        String(255),
        nullable=True,
    )
    last_error_code: Mapped[str | None] = mapped_column(String(80), nullable=True)
    sent_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), nullable=True)
