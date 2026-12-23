"""Ordered user/assistant messages within a conversation."""

from typing import TYPE_CHECKING, Any
from uuid import UUID

from sqlalchemy import (
    CheckConstraint,
    ForeignKey,
    Index,
    Integer,
    JSON,
    String,
    Text,
    UniqueConstraint,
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
    from backend.storage.models.channel_inbound_message import (
        ChannelInboundMessage,
    )
    from backend.storage.models.conversation import Conversation
    from backend.storage.models.task import Task


_CONTENT_SHAPE_CHECK = (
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


class ConversationMessage(UUIDPrimaryKeyMixin, TimestampMixin, Base):
    __tablename__ = "conversation_messages"
    __table_args__ = (
        CheckConstraint(
            "role IN ('user', 'assistant')",
            name="ck_conversation_messages_role",
        ),
        CheckConstraint(
            "status IN ('pending', 'completed', 'failed', 'cancelled')",
            name="ck_conversation_messages_status",
        ),
        CheckConstraint(
            _CONTENT_SHAPE_CHECK,
            name="ck_conversation_messages_content_shape",
        ),
        CheckConstraint(
            "source_inbound_message_id IS NULL OR role = 'user'",
            name="ck_conversation_messages_source_role",
        ),
        CheckConstraint(
            "client_message_id IS NULL "
            "OR length(trim(client_message_id)) > 0",
            name="ck_conversation_messages_client_id_nonblank",
        ),
        UniqueConstraint(
            "conversation_id",
            "sequence",
            name="uq_conversation_messages_sequence",
        ),
        Index(
            "ix_conversation_messages_conversation_created",
            "conversation_id",
            "created_at",
        ),
        Index("ix_conversation_messages_task", "task_id"),
        Index(
            "uq_conversation_messages_client_id",
            "conversation_id",
            "client_message_id",
            unique=True,
            sqlite_where=text("client_message_id IS NOT NULL"),
        ),
        Index(
            "uq_conversation_messages_source_inbound",
            "source_inbound_message_id",
            unique=True,
            sqlite_where=text("source_inbound_message_id IS NOT NULL"),
        ),
        Index(
            "uq_conversation_messages_task_role",
            "task_id",
            "role",
            unique=True,
            sqlite_where=text("task_id IS NOT NULL"),
        ),
    )

    conversation_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True, native_uuid=False),
        ForeignKey(
            "conversations.id",
            ondelete="RESTRICT",
            name="fk_conversation_messages_conversation_id",
        ),
        nullable=False,
    )
    sequence: Mapped[int] = mapped_column(Integer, nullable=False)
    role: Mapped[str] = mapped_column(String(16), nullable=False)
    content: Mapped[str] = mapped_column(Text, nullable=False)
    status: Mapped[str] = mapped_column(String(20), nullable=False)
    task_id: Mapped[UUID | None] = mapped_column(
        Uuid(as_uuid=True, native_uuid=False),
        ForeignKey(
            "tasks.id",
            ondelete="RESTRICT",
            name="fk_conversation_messages_task_id",
        ),
        nullable=True,
    )
    client_message_id: Mapped[str | None] = mapped_column(
        String(128),
        nullable=True,
    )
    source_inbound_message_id: Mapped[UUID | None] = mapped_column(
        Uuid(as_uuid=True, native_uuid=False),
        ForeignKey(
            "channel_inbound_messages.id",
            ondelete="RESTRICT",
            name="fk_conversation_messages_source_inbound_message_id",
        ),
        nullable=True,
    )
    metadata_json: Mapped[dict[str, Any] | None] = mapped_column(
        "metadata",
        JSON,
        nullable=True,
    )

    conversation: Mapped["Conversation"] = relationship(
        back_populates="messages"
    )
    task: Mapped["Task | None"] = relationship()
    source_inbound_message: Mapped["ChannelInboundMessage | None"] = relationship()
