"""Durable WeCom self-built application callback inbox."""

from datetime import datetime
from uuid import UUID

from sqlalchemy import (
    CheckConstraint,
    ForeignKey,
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
    utc_now,
)


class ChannelCallbackInboxMessage(
    UUIDPrimaryKeyMixin,
    TimestampMixin,
    Base,
):
    __tablename__ = "channel_callback_inbox"
    __table_args__ = (
        UniqueConstraint(
            "connector_id",
            "platform_message_id",
            name="uq_channel_callback_inbox_connector_message",
        ),
        CheckConstraint(
            "conversation_type = 'direct'",
            name="ck_channel_callback_inbox_conversation_type",
        ),
        CheckConstraint(
            "message_type = 'text'",
            name="ck_channel_callback_inbox_message_type",
        ),
        CheckConstraint(
            "status IN ("
            "'received', 'processing', 'completed', 'rejected', "
            "'retryable_failed', 'failed'"
            ")",
            name="ck_channel_callback_inbox_status",
        ),
        CheckConstraint(
            "attempt_count >= 0",
            name="ck_channel_callback_inbox_attempt_count",
        ),
        CheckConstraint(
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
        CheckConstraint(
            "(status = 'retryable_failed' AND next_attempt_at IS NOT NULL) OR "
            "(status <> 'retryable_failed' AND next_attempt_at IS NULL)",
            name="ck_channel_callback_inbox_retry_fields",
        ),
        Index(
            "ix_channel_callback_inbox_claim",
            "connector_id",
            "status",
            "next_attempt_at",
            "lease_expires_at",
            "created_at",
        ),
    )

    connector_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True, native_uuid=False),
        ForeignKey(
            "channel_connectors.id",
            ondelete="RESTRICT",
            name="fk_channel_callback_inbox_connector_id",
        ),
        nullable=False,
    )
    platform_message_id: Mapped[str] = mapped_column(
        String(255),
        nullable=False,
    )
    platform_user_id: Mapped[str] = mapped_column(
        String(255),
        nullable=False,
    )
    platform_conversation_id: Mapped[str | None] = mapped_column(
        String(255),
        nullable=True,
    )
    conversation_type: Mapped[str] = mapped_column(
        String(20),
        default="direct",
        server_default=text("'direct'"),
        nullable=False,
    )
    message_type: Mapped[str] = mapped_column(
        String(20),
        default="text",
        server_default=text("'text'"),
        nullable=False,
    )
    text_content: Mapped[str] = mapped_column(Text, nullable=False)
    received_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        nullable=False,
    )
    status: Mapped[str] = mapped_column(
        String(30),
        default="received",
        server_default=text("'received'"),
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
    claim_owner: Mapped[str | None] = mapped_column(
        String(128),
        nullable=True,
    )
    claim_token: Mapped[UUID | None] = mapped_column(
        Uuid(as_uuid=True, native_uuid=False),
        nullable=True,
    )
    lease_expires_at: Mapped[datetime | None] = mapped_column(
        UTCDateTime(),
        nullable=True,
    )
    result_code: Mapped[str | None] = mapped_column(
        String(80),
        nullable=True,
    )
    completed_at: Mapped[datetime | None] = mapped_column(
        UTCDateTime(),
        nullable=True,
    )
