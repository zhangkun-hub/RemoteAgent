"""Singleton runtime control for Codex project writes."""

from datetime import datetime

from sqlalchemy import CheckConstraint, Integer, String
from sqlalchemy.orm import Mapped, mapped_column

from backend.storage.models.base import Base, UTCDateTime, utc_now


class RuntimeWriteGate(Base):
    __tablename__ = "runtime_write_gates"
    __table_args__ = (
        CheckConstraint("id = 1", name="ck_runtime_write_gates_singleton"),
        CheckConstraint(
            "state IN ('open', 'closed')",
            name="ck_runtime_write_gates_state",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, default=1)
    state: Mapped[str] = mapped_column(
        String(16),
        default="closed",
        nullable=False,
    )
    epoch: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        nullable=False,
    )
    updated_by: Mapped[str] = mapped_column(
        String(200),
        default="system",
        nullable=False,
    )
