"""RemoteAgent conversation session."""

from datetime import datetime
from typing import TYPE_CHECKING
from uuid import UUID

from sqlalchemy import ForeignKey, Index, String, Uuid
from sqlalchemy.orm import Mapped, mapped_column, relationship

from backend.storage.models.base import Base, TimestampMixin, UUIDPrimaryKeyMixin, UTCDateTime

if TYPE_CHECKING:
    from backend.storage.models.agent_session import AgentSession
    from backend.storage.models.project import Project
    from backend.storage.models.task import Task
    from backend.storage.models.user import User


class SessionRecord(UUIDPrimaryKeyMixin, TimestampMixin, Base):
    __tablename__ = "sessions"
    __table_args__ = (Index("ix_sessions_project_id", "project_id"), Index("ix_sessions_user_id", "user_id"))

    user_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True, native_uuid=False), ForeignKey("users.id", ondelete="RESTRICT"), nullable=False)
    project_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True, native_uuid=False), ForeignKey("projects.id", ondelete="RESTRICT"), nullable=False)
    title: Mapped[str | None] = mapped_column(String(200), nullable=True)
    status: Mapped[str] = mapped_column(String(20), default="active", nullable=False)
    last_activity_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), nullable=True)

    user: Mapped["User"] = relationship(back_populates="sessions")
    project: Mapped["Project"] = relationship(back_populates="sessions")
    agent_sessions: Mapped[list["AgentSession"]] = relationship(back_populates="session")
    tasks: Mapped[list["Task"]] = relationship(back_populates="session")
