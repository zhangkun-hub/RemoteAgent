"""Task lifecycle and compact result summary."""

from datetime import datetime
from typing import TYPE_CHECKING, Any
from uuid import UUID

from sqlalchemy import CheckConstraint, ForeignKey, Index, Integer, JSON, String, Text, Uuid, text
from sqlalchemy.orm import Mapped, mapped_column, relationship

from backend.storage.models.base import Base, TimestampMixin, UUIDPrimaryKeyMixin, UTCDateTime

if TYPE_CHECKING:
    from backend.storage.models.approval import Approval
    from backend.storage.models.project import Project
    from backend.storage.models.session import SessionRecord
    from backend.storage.models.task_event import TaskEvent
    from backend.storage.models.user import User
    from backend.storage.models.worker import Worker


class Task(UUIDPrimaryKeyMixin, TimestampMixin, Base):
    __tablename__ = "tasks"
    __table_args__ = (
        CheckConstraint("priority BETWEEN 0 AND 9", name="ck_tasks_priority_range"),
        CheckConstraint(
            "execution_backend IN ('local', 'hpc')",
            name="ck_tasks_execution_backend",
        ),
        Index("ix_tasks_status_created_at", "status", "created_at"),
        Index("ix_tasks_project_id_created_at", "project_id", "created_at"),
        Index("ix_tasks_session_id_created_at", "session_id", "created_at"),
        Index(
            "ix_tasks_execution_backend_status_created",
            "execution_backend",
            "status",
            "created_at",
        ),
        Index("ix_tasks_user_id", "user_id"),
    )

    session_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True, native_uuid=False), ForeignKey("sessions.id", ondelete="RESTRICT"), nullable=False)
    project_id: Mapped[UUID | None] = mapped_column(Uuid(as_uuid=True, native_uuid=False), ForeignKey("projects.id", ondelete="RESTRICT"), nullable=True)
    user_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True, native_uuid=False), ForeignKey("users.id", ondelete="RESTRICT"), nullable=False)
    agent_type: Mapped[str | None] = mapped_column(String(30), nullable=True)
    execution_backend: Mapped[str] = mapped_column(
        String(20),
        default="local",
        server_default=text("'local'"),
        nullable=False,
    )
    task_type: Mapped[str] = mapped_column(String(40), nullable=False)
    description: Mapped[str] = mapped_column(Text, nullable=False)
    status: Mapped[str] = mapped_column(String(30), default="queued", nullable=False)
    priority: Mapped[int] = mapped_column(Integer, default=5, nullable=False)
    queued_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), nullable=True)
    started_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), nullable=True)
    finished_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), nullable=True)
    timeout_seconds: Mapped[int | None] = mapped_column(Integer, nullable=True)
    exit_code: Mapped[int | None] = mapped_column(Integer, nullable=True)
    result_summary: Mapped[str | None] = mapped_column(Text, nullable=True)
    final_answer: Mapped[str | None] = mapped_column(Text, nullable=True)
    final_answer_truncated: Mapped[bool] = mapped_column(
        nullable=False,
        default=False,
        server_default=text("0"),
    )
    error_message: Mapped[str | None] = mapped_column(Text, nullable=True)
    policy_decision_json: Mapped[dict[str, Any] | None] = mapped_column(
        JSON, nullable=True
    )
    policy_decision_required: Mapped[bool] = mapped_column(
        default=True,
        server_default=text("1"),
        nullable=False,
    )

    session: Mapped["SessionRecord"] = relationship(back_populates="tasks")
    project: Mapped["Project | None"] = relationship(back_populates="tasks")
    user: Mapped["User"] = relationship(back_populates="tasks")
    events: Mapped[list["TaskEvent"]] = relationship(back_populates="task")
    approvals: Mapped[list["Approval"]] = relationship(back_populates="task")
    workers: Mapped[list["Worker"]] = relationship(back_populates="current_task")
