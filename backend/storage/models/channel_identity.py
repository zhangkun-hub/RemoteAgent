"""Stable platform-user binding for a RemoteAgent user."""

from datetime import datetime
from uuid import UUID

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    ForeignKey,
    Index,
    String,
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


class ChannelIdentity(UUIDPrimaryKeyMixin, TimestampMixin, Base):
    __tablename__ = "channel_identities"
    __table_args__ = (
        UniqueConstraint(
            "id",
            "connector_id",
            name="uq_channel_identities_id_connector",
        ),
        CheckConstraint(
            "revoked_at IS NULL OR enabled = 0",
            name="ck_channel_identities_revoked_disabled",
        ),
        Index(
            "uq_channel_identity_active",
            "connector_id",
            "platform_user_id",
            unique=True,
            sqlite_where=text("revoked_at IS NULL"),
        ),
        Index("ix_channel_identities_user_id", "user_id"),
        Index("ix_channel_identities_selected_project_id", "selected_project_id"),
        Index(
            "ix_channel_identities_connector_enabled",
            "connector_id",
            "enabled",
        ),
    )

    connector_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True, native_uuid=False),
        ForeignKey(
            "channel_connectors.id",
            ondelete="RESTRICT",
            name="fk_channel_identities_connector_id",
        ),
        nullable=False,
    )
    platform_user_id: Mapped[str] = mapped_column(String(255), nullable=False)
    user_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True, native_uuid=False),
        ForeignKey(
            "users.id",
            ondelete="RESTRICT",
            name="fk_channel_identities_user_id",
        ),
        nullable=False,
    )
    selected_project_id: Mapped[UUID | None] = mapped_column(
        Uuid(as_uuid=True, native_uuid=False),
        ForeignKey(
            "projects.id",
            ondelete="RESTRICT",
            name="fk_channel_identities_selected_project_id",
        ),
        nullable=True,
    )
    enabled: Mapped[bool] = mapped_column(
        Boolean,
        default=True,
        server_default=text("1"),
        nullable=False,
    )
    revoked_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), nullable=True)
    last_verified_at: Mapped[datetime | None] = mapped_column(
        UTCDateTime(),
        nullable=True,
    )
