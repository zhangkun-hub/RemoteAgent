"""Durable mapping between a RemoteAgent Task and a Slurm job."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING
from uuid import UUID

from sqlalchemy import (
    CheckConstraint,
    ForeignKey,
    Index,
    Integer,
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
    UTCDateTime,
    UUIDPrimaryKeyMixin,
)

if TYPE_CHECKING:
    from backend.storage.models.task import Task


HPC_JOB_STATES = (
    "pending_submit",
    "submitting",
    "submission_unknown",
    "submitted",
    "pending",
    "running",
    "succeeded",
    "failed",
    "cancelled",
    "timed_out",
    "unknown",
)

_HPC_JOB_STATE_CHECK = (
    "state IN ('pending_submit', 'submitting', 'submission_unknown', "
    "'submitted', 'pending', 'running', 'succeeded', 'failed', "
    "'cancelled', 'timed_out', 'unknown')"
)
_SLURM_JOB_ID_CHECK = (
    "slurm_job_id IS NULL OR ("
    "length(slurm_job_id) BETWEEN 1 AND 20 "
    "AND substr(slurm_job_id, 1, 1) <> '0' "
    "AND slurm_job_id NOT GLOB '*[^0-9]*'"
    ")"
)
_CLAIM_FIELDS_CHECK = (
    "(claim_owner IS NOT NULL AND claim_token IS NOT NULL "
    "AND lease_expires_at IS NOT NULL) OR "
    "(claim_owner IS NULL AND claim_token IS NULL "
    "AND lease_expires_at IS NULL)"
)


@dataclass(frozen=True, slots=True)
class HpcJobSpec:
    """Validated remote paths required to create one HpcJob."""

    remote_workdir: str
    script_path: str
    stdout_path: str
    stderr_path: str


class HpcJob(UUIDPrimaryKeyMixin, TimestampMixin, Base):
    __tablename__ = "hpc_jobs"
    __table_args__ = (
        CheckConstraint(_HPC_JOB_STATE_CHECK, name="ck_hpc_jobs_state"),
        CheckConstraint(
            _SLURM_JOB_ID_CHECK,
            name="ck_hpc_jobs_slurm_job_id_format",
        ),
        CheckConstraint(
            _CLAIM_FIELDS_CHECK,
            name="ck_hpc_jobs_claim_fields",
        ),
        UniqueConstraint("task_id", name="uq_hpc_jobs_task_id"),
        UniqueConstraint("job_name", name="uq_hpc_jobs_job_name"),
        Index(
            "uq_hpc_jobs_slurm_job_id",
            "slurm_job_id",
            unique=True,
            sqlite_where=text("slurm_job_id IS NOT NULL"),
        ),
        Index(
            "ix_hpc_jobs_state_last_polled",
            "state",
            "last_polled_at",
            "lease_expires_at",
        ),
        Index("ix_hpc_jobs_last_polled", "last_polled_at"),
    )

    task_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True, native_uuid=False),
        ForeignKey(
            "tasks.id",
            ondelete="RESTRICT",
            name="fk_hpc_jobs_task_id",
        ),
        nullable=False,
    )
    job_name: Mapped[str] = mapped_column(
        String(128),
        nullable=False,
    )
    slurm_job_id: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
    )
    remote_workdir: Mapped[str] = mapped_column(
        String(1024),
        nullable=False,
    )
    script_path: Mapped[str] = mapped_column(
        String(1024),
        nullable=False,
    )
    stdout_path: Mapped[str] = mapped_column(
        String(1024),
        nullable=False,
    )
    stderr_path: Mapped[str] = mapped_column(
        String(1024),
        nullable=False,
    )
    state: Mapped[str] = mapped_column(
        String(24),
        default="pending_submit",
        server_default=text("'pending_submit'"),
        nullable=False,
    )
    last_slurm_state: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
    )
    exit_code: Mapped[int | None] = mapped_column(
        Integer,
        nullable=True,
    )
    last_polled_at: Mapped[datetime | None] = mapped_column(
        UTCDateTime(),
        nullable=True,
    )
    last_error: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
    )
    claim_owner: Mapped[str | None] = mapped_column(
        String(128),
        nullable=True,
    )
    claim_token: Mapped[UUID | None] = mapped_column(
        Uuid(as_uuid=True, native_uuid=False),
        nullable=True,
    )
    lease_expires_at: Mapped[datetime | None] = mapped_column(
        UTCDateTime(),
        nullable=True,
    )
    submitted_at: Mapped[datetime | None] = mapped_column(
        UTCDateTime(),
        nullable=True,
    )
    submission_attempted_at: Mapped[datetime | None] = mapped_column(
        UTCDateTime(),
        nullable=True,
    )
    finished_at: Mapped[datetime | None] = mapped_column(
        UTCDateTime(),
        nullable=True,
    )

    task: Mapped["Task"] = relationship()
