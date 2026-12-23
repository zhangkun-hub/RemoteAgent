"""RemoteAgent conversation session."""

from datetime import datetime
from typing import TYPE_CHECKING
from uuid import UUID

from sqlalchemy import CheckConstraint, ForeignKey, Index, String, Uuid
from sqlalchemy.orm import Mapped, mapped_column, relationship

from backend.storage.models.base import Base, TimestampMixin, UUIDPrimaryKeyMixin, UTCDateTime

if TYPE_CHECKING:
    from backend.storage.models.agent_session import AgentSession
    from backend.storage.models.conversation import Conversation
    from backend.storage.models.project import Project
    from backend.storage.models.task import Task
    from backend.storage.models.user import User


class SessionRecord(UUIDPrimaryKeyMixin, TimestampMixin, Base):
    __tablename__ = "sessions"
    __table_args__ = (
        CheckConstraint(
            "("
            "project_id IS NOT NULL AND workspace_root IS NULL"
            ") OR ("
            "project_id IS NULL "
            "AND conversation_id IS NOT NULL "
            "AND workspace_root IS NOT NULL"
            ")",
            name="ck_sessions_execution_context",
        ),
        Index("ix_sessions_project_id", "project_id"),
        Index("ix_sessions_user_id", "user_id"),
        Index("ix_sessions_conversation_id", "conversation_id"),
    )

    user_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True, native_uuid=False), ForeignKey("users.id", ondelete="RESTRICT"), nullable=False)
    project_id: Mapped[UUID | None] = mapped_column(Uuid(as_uuid=True, native_uuid=False), ForeignKey("projects.id", ondelete="RESTRICT"), nullable=True)
    conversation_id: Mapped[UUID | None] = mapped_column(Uuid(as_uuid=True, native_uuid=False), ForeignKey("conversations.id", ondelete="RESTRICT", name="fk_sessions_conversation_id"), nullable=True)
    workspace_root: Mapped[str | None] = mapped_column(String(1024), nullable=True)
    title: Mapped[str | None] = mapped_column(String(200), nullable=True)
    status: Mapped[str] = mapped_column(String(20), default="active", nullable=False)
    last_activity_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), nullable=True)

    user: Mapped["User"] = relationship(back_populates="sessions")
    project: Mapped["Project | None"] = relationship(back_populates="sessions")
    conversation: Mapped["Conversation | None"] = relationship(back_populates="sessions")
    agent_sessions: Mapped[list["AgentSession"]] = relationship(back_populates="session")
    tasks: Mapped[list["Task"]] = relationship(back_populates="session")
