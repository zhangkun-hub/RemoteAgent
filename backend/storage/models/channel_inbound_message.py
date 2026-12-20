"""Durable, normalized inbound channel command."""

from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import (
    CheckConstraint,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    JSON,
    String,
    UniqueConstraint,
    Uuid,
    text,
)
from sqlalchemy.orm import Mapped, mapped_column

from backend.storage.models.base import Base, UTCDateTime, UUIDPrimaryKeyMixin, utc_now


class ChannelInboundMessage(UUIDPrimaryKeyMixin, Base):
    __tablename__ = "channel_inbound_messages"
    __table_args__ = (
        UniqueConstraint(
            "connector_id",
            "platform_message_id",
            name="uq_channel_inbound_connector_message",
        ),
        UniqueConstraint(
            "id",
            "connector_id",
            "identity_id",
            name="uq_channel_inbound_id_connector_identity",
        ),
        ForeignKeyConstraint(
            ["identity_id", "connector_id"],
            ["channel_identities.id", "channel_identities.connector_id"],
            name="fk_channel_inbound_identity_connector",
            ondelete="RESTRICT",
        ),
        CheckConstraint(
            "command_status IN "
            "('received', 'processing', 'completed', 'failed', 'rejected')",
            name="ck_channel_inbound_command_status",
        ),
        Index(
            "ix_channel_inbound_connector_status_created",
            "connector_id",
            "command_status",
            "created_at",
        ),
        Index(
            "ix_channel_inbound_identity_created",
            "identity_id",
            "created_at",
        ),
    )

    connector_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True, native_uuid=False),
        ForeignKey(
            "channel_connectors.id",
            ondelete="RESTRICT",
            name="fk_channel_inbound_connector_id",
        ),
        nullable=False,
    )
    identity_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True, native_uuid=False),
        nullable=False,
    )
    platform_message_id: Mapped[str] = mapped_column(String(255), nullable=False)
    command_status: Mapped[str] = mapped_column(
        String(20),
        default="received",
        server_default=text("'received'"),
        nullable=False,
    )
    normalized_command: Mapped[dict[str, Any] | None] = mapped_column(
        JSON,
        nullable=True,
    )
    result_code: Mapped[str | None] = mapped_column(String(80), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        nullable=False,
    )
    processing_started_at: Mapped[datetime | None] = mapped_column(
        UTCDateTime(),
        nullable=True,
    )
    completed_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), nullable=True)
