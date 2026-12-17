"""Mapping between RemoteAgent and native agent sessions."""

from typing import TYPE_CHECKING, Any
from uuid import UUID

from sqlalchemy import ForeignKey, Index, JSON, String, UniqueConstraint, Uuid
from sqlalchemy.orm import Mapped, mapped_column, relationship

from backend.storage.models.base import Base, TimestampMixin, UUIDPrimaryKeyMixin

if TYPE_CHECKING:
    from backend.storage.models.session import SessionRecord


class AgentSession(UUIDPrimaryKeyMixin, TimestampMixin, Base):
    __tablename__ = "agent_sessions"
    __table_args__ = (
        UniqueConstraint("session_id", "agent_type", name="uq_agent_sessions_session_type"),
        Index("ix_agent_sessions_native_scope", "agent_type", "working_directory", "native_session_id", unique=True),
    )

    session_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True, native_uuid=False), ForeignKey("sessions.id", ondelete="RESTRICT"), nullable=False)
    agent_type: Mapped[str] = mapped_column(String(30), nullable=False)
    native_session_id: Mapped[str | None] = mapped_column(String(255), nullable=True)
    working_directory: Mapped[str] = mapped_column(String(1024), nullable=False)
    status: Mapped[str] = mapped_column(String(20), default="active", nullable=False)
    metadata_json: Mapped[dict[str, Any] | None] = mapped_column("metadata", JSON, nullable=True)

    session: Mapped["SessionRecord"] = relationship(back_populates="agent_sessions")
