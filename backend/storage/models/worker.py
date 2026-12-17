"""Persisted worker heartbeat; not proof of operating-system process state."""

from datetime import datetime
from typing import TYPE_CHECKING
from uuid import UUID

from sqlalchemy import ForeignKey, Index, Integer, String, UniqueConstraint, Uuid
from sqlalchemy.orm import Mapped, mapped_column, relationship

from backend.storage.models.base import Base, TimestampMixin, UUIDPrimaryKeyMixin, UTCDateTime

if TYPE_CHECKING:
    from backend.storage.models.task import Task


class Worker(UUIDPrimaryKeyMixin, TimestampMixin, Base):
    __tablename__ = "workers"
    __table_args__ = (
        UniqueConstraint("worker_id", name="uq_workers_worker_id"),
        UniqueConstraint("instance_id", name="uq_workers_instance_id"),
        UniqueConstraint("current_task_id", name="uq_workers_current_task_id"),
        Index("ix_workers_last_heartbeat", "last_heartbeat"),
    )

    worker_id: Mapped[str] = mapped_column(String(160), nullable=False)
    instance_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True, native_uuid=False), nullable=False)
    process_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    process_started_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), nullable=True)
    status: Mapped[str] = mapped_column(String(20), default="starting", nullable=False)
    current_task_id: Mapped[UUID | None] = mapped_column(Uuid(as_uuid=True, native_uuid=False), ForeignKey("tasks.id", ondelete="SET NULL"), nullable=True)
    last_heartbeat: Mapped[datetime | None] = mapped_column(UTCDateTime(), nullable=True)
    started_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), nullable=True)

    current_task: Mapped["Task | None"] = relationship(back_populates="workers")
