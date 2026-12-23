"""User-owned, project-independent conversation container."""

from datetime import datetime
from typing import TYPE_CHECKING
from uuid import UUID

from sqlalchemy import CheckConstraint, ForeignKey, Index, String, Uuid, text
from sqlalchemy.orm import Mapped, mapped_column, relationship

from backend.storage.models.base import (
    Base,
    TimestampMixin,
    UUIDPrimaryKeyMixin,
    UTCDateTime,
)

if TYPE_CHECKING:
    from backend.storage.models.conversation_channel_binding import (
        ConversationChannelBinding,
    )
    from backend.storage.models.conversation_message import ConversationMessage
    from backend.storage.models.session import SessionRecord
    from backend.storage.models.user import User


class Conversation(UUIDPrimaryKeyMixin, TimestampMixin, Base):
    __tablename__ = "conversations"
    __table_args__ = (
        CheckConstraint(
            "status IN ('active', 'archived')",
            name="ck_conversations_status",
        ),
        Index(
            "ix_conversations_user_status_updated",
            "user_id",
            "status",
            "updated_at",
        ),
        Index(
            "ix_conversations_user_last_message",
            "user_id",
            "last_message_at",
        ),
    )

    user_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True, native_uuid=False),
        ForeignKey(
            "users.id",
            ondelete="RESTRICT",
            name="fk_conversations_user_id",
        ),
        nullable=False,
    )
    title: Mapped[str | None] = mapped_column(String(200), nullable=True)
    status: Mapped[str] = mapped_column(
        String(20),
        default="active",
        server_default=text("'active'"),
        nullable=False,
    )
    last_message_at: Mapped[datetime | None] = mapped_column(
        UTCDateTime(),
        nullable=True,
    )

    user: Mapped["User"] = relationship(back_populates="conversations")
    messages: Mapped[list["ConversationMessage"]] = relationship(
        back_populates="conversation"
    )
    sessions: Mapped[list["SessionRecord"]] = relationship(
        back_populates="conversation"
    )
    channel_bindings: Mapped[list["ConversationChannelBinding"]] = relationship(
        back_populates="conversation"
    )
