"""Task-specific human approval audit records."""

from datetime import datetime
from typing import TYPE_CHECKING, Any
from uuid import UUID

from sqlalchemy import ForeignKey, Index, JSON, String, Uuid
from sqlalchemy.orm import Mapped, mapped_column, relationship

from backend.storage.models.base import Base, UUIDPrimaryKeyMixin, UTCDateTime, utc_now

if TYPE_CHECKING:
    from backend.storage.models.task import Task
    from backend.storage.models.user import User


class Approval(UUIDPrimaryKeyMixin, Base):
    __tablename__ = "approvals"
    __table_args__ = (Index("ix_approvals_task_status", "task_id", "status"),)

    task_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True, native_uuid=False), ForeignKey("tasks.id", ondelete="RESTRICT"), nullable=False)
    approval_type: Mapped[str] = mapped_column(String(50), nullable=False)
    status: Mapped[str] = mapped_column(String(20), default="pending", nullable=False)
    requested_by: Mapped[UUID] = mapped_column(Uuid(as_uuid=True, native_uuid=False), ForeignKey("users.id", ondelete="RESTRICT"), nullable=False)
    reviewed_by: Mapped[UUID | None] = mapped_column(Uuid(as_uuid=True, native_uuid=False), ForeignKey("users.id", ondelete="RESTRICT"), nullable=True)
    request_details: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)
    decision_details: Mapped[dict[str, Any] | None] = mapped_column(JSON, nullable=True)
    created_at: Mapped[datetime] = mapped_column(UTCDateTime(), default=utc_now, nullable=False)
    reviewed_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), nullable=True)

    task: Mapped["Task"] = relationship(back_populates="approvals")
    requester: Mapped["User"] = relationship(back_populates="requested_approvals", foreign_keys=[requested_by])
    reviewer: Mapped["User | None"] = relationship(back_populates="reviewed_approvals", foreign_keys=[reviewed_by])
