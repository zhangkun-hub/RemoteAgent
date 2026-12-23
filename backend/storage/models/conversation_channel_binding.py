"""External-channel mapping to a project-independent conversation."""

from typing import TYPE_CHECKING
from uuid import UUID

from sqlalchemy import (
    CheckConstraint,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    String,
    Uuid,
    text,
)
from sqlalchemy.orm import Mapped, mapped_column, relationship

from backend.storage.models.base import (
    Base,
    TimestampMixin,
    UUIDPrimaryKeyMixin,
)

if TYPE_CHECKING:
    from backend.storage.models.conversation import Conversation


class ConversationChannelBinding(UUIDPrimaryKeyMixin, TimestampMixin, Base):
    __tablename__ = "conversation_channel_bindings"
    __table_args__ = (
        CheckConstraint(
            "conversation_type = 'direct'",
            name="ck_conversation_channel_bindings_type",
        ),
        CheckConstraint(
            "status IN ('active', 'archived')",
            name="ck_conversation_channel_bindings_status",
        ),
        CheckConstraint(
            "external_conversation_id IS NULL "
            "OR length(trim(external_conversation_id)) > 0",
            name="ck_conversation_channel_bindings_external_nonblank",
        ),
        ForeignKeyConstraint(
            ["identity_id", "connector_id"],
            [
                "channel_identities.id",
                "channel_identities.connector_id",
            ],
            name="fk_conversation_channel_bindings_identity_connector",
            ondelete="RESTRICT",
        ),
        Index(
            "uq_conversation_channel_direct_active",
            "connector_id",
            "identity_id",
            unique=True,
            sqlite_where=text(
                "status = 'active' AND conversation_type = 'direct'"
            ),
        ),
        Index(
            "uq_conversation_channel_external_active",
            "connector_id",
            "external_conversation_id",
            unique=True,
            sqlite_where=text(
                "status = 'active' "
                "AND external_conversation_id IS NOT NULL"
            ),
        ),
        Index(
            "ix_conversation_channel_conversation",
            "conversation_id",
            "status",
        ),
        Index(
            "ix_conversation_channel_connector",
            "connector_id",
            "status",
        ),
    )

    conversation_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True, native_uuid=False),
        ForeignKey(
            "conversations.id",
            ondelete="RESTRICT",
            name="fk_conversation_channel_bindings_conversation_id",
        ),
        nullable=False,
    )
    connector_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True, native_uuid=False),
        ForeignKey(
            "channel_connectors.id",
            ondelete="RESTRICT",
            name="fk_conversation_channel_bindings_connector_id",
        ),
        nullable=False,
    )
    identity_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True, native_uuid=False),
        nullable=False,
    )
    external_conversation_id: Mapped[str | None] = mapped_column(
        String(255),
        nullable=True,
    )
    conversation_type: Mapped[str] = mapped_column(
        String(20),
        default="direct",
        server_default=text("'direct'"),
        nullable=False,
    )
    status: Mapped[str] = mapped_column(
        String(20),
        default="active",
        server_default=text("'active'"),
        nullable=False,
    )

    conversation: Mapped["Conversation"] = relationship(
        back_populates="channel_bindings"
    )
