"""Origin and notification target relationship for a channel-created task."""

from datetime import datetime
from uuid import UUID

from sqlalchemy import (
    ForeignKey,
    ForeignKeyConstraint,
    UniqueConstraint,
    Uuid,
)
from sqlalchemy.orm import Mapped, mapped_column

from backend.storage.models.base import Base, UTCDateTime, UUIDPrimaryKeyMixin, utc_now


class ChannelTaskLink(UUIDPrimaryKeyMixin, Base):
    __tablename__ = "channel_task_links"
    __table_args__ = (
        UniqueConstraint("task_id", name="uq_channel_task_links_task_id"),
        UniqueConstraint(
            "origin_inbound_message_id",
            name="uq_channel_task_links_origin_inbound",
        ),
        ForeignKeyConstraint(
            ["identity_id", "connector_id"],
            ["channel_identities.id", "channel_identities.connector_id"],
            name="fk_channel_task_links_identity_connector",
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["origin_inbound_message_id", "connector_id", "identity_id"],
            [
                "channel_inbound_messages.id",
                "channel_inbound_messages.connector_id",
                "channel_inbound_messages.identity_id",
            ],
            name="fk_channel_task_links_origin_identity_connector",
            ondelete="RESTRICT",
        ),
    )

    task_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True, native_uuid=False),
        ForeignKey(
            "tasks.id",
            ondelete="RESTRICT",
            name="fk_channel_task_links_task_id",
        ),
        nullable=False,
    )
    connector_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True, native_uuid=False),
        ForeignKey(
            "channel_connectors.id",
            ondelete="RESTRICT",
            name="fk_channel_task_links_connector_id",
        ),
        nullable=False,
    )
    identity_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True, native_uuid=False),
        nullable=False,
    )
    origin_inbound_message_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True, native_uuid=False),
        nullable=False,
    )
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        nullable=False,
    )
