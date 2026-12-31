"""Immutable authorized file operations and execution journal records."""

from __future__ import annotations

from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    ForeignKey,
    Index,
    Integer,
    JSON,
    LargeBinary,
    String,
    Text,
    UniqueConstraint,
    Uuid,
)
from sqlalchemy.orm import Mapped, mapped_column, relationship

from backend.storage.models.base import (
    Base,
    TimestampMixin,
    UTCDateTime,
    UUIDPrimaryKeyMixin,
    utc_now,
)


class ProjectFileOperationSet(UUIDPrimaryKeyMixin, Base):
    __tablename__ = "project_file_operation_sets"
    __table_args__ = (
        UniqueConstraint("task_id", name="uq_file_operation_sets_task"),
        Index("ix_file_operation_sets_project", "project_id"),
        CheckConstraint(
            "length(operation_set_sha256) = 64",
            name="ck_file_operation_sets_sha256",
        ),
    )

    task_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True, native_uuid=False),
        ForeignKey("tasks.id", ondelete="RESTRICT"),
        nullable=False,
    )
    project_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True, native_uuid=False),
        ForeignKey("projects.id", ondelete="RESTRICT"),
        nullable=False,
    )
    project_root_identity: Mapped[list[int]] = mapped_column(
        JSON,
        nullable=False,
    )
    operation_set_sha256: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
    )
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(),
        default=utc_now,
        nullable=False,
    )

    operations: Mapped[list["ProjectFileOperation"]] = relationship(
        back_populates="operation_set",
        order_by="ProjectFileOperation.ordinal",
    )


class ProjectFileOperation(UUIDPrimaryKeyMixin, Base):
    __tablename__ = "project_file_operations"
    __table_args__ = (
        UniqueConstraint(
            "operation_set_id",
            "ordinal",
            name="uq_file_operations_set_ordinal",
        ),
        UniqueConstraint(
            "operation_set_id",
            "relative_path",
            name="uq_file_operations_set_path",
        ),
        CheckConstraint(
            "operation IN ('create_directory', 'create_file')",
            name="ck_file_operations_kind",
        ),
        CheckConstraint(
            "overwrite = 0",
            name="ck_file_operations_no_overwrite",
        ),
        CheckConstraint(
            "maximum_size BETWEEN 1 AND 1048576",
            name="ck_file_operations_maximum_size",
        ),
        CheckConstraint(
            "content_size BETWEEN 0 AND maximum_size",
            name="ck_file_operations_content_size",
        ),
        CheckConstraint(
            "(operation = 'create_directory' AND encoding IS NULL "
            "AND content IS NULL AND content_sha256 IS NULL "
            "AND content_size = 0) OR "
            "(operation = 'create_file' AND encoding = 'utf-8' "
            "AND content IS NOT NULL AND content_sha256 IS NOT NULL "
            "AND length(content_sha256) = 64)",
            name="ck_file_operations_content_binding",
        ),
        Index("ix_file_operations_set_id", "operation_set_id"),
    )

    operation_set_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True, native_uuid=False),
        ForeignKey(
            "project_file_operation_sets.id",
            ondelete="RESTRICT",
        ),
        nullable=False,
    )
    ordinal: Mapped[int] = mapped_column(Integer, nullable=False)
    operation: Mapped[str] = mapped_column(String(32), nullable=False)
    relative_path: Mapped[str] = mapped_column(Text, nullable=False)
    encoding: Mapped[str | None] = mapped_column(String(20), nullable=True)
    content: Mapped[bytes | None] = mapped_column(
        LargeBinary,
        nullable=True,
    )
    content_size: Mapped[int] = mapped_column(Integer, nullable=False)
    content_sha256: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
    )
    overwrite: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=False,
    )
    maximum_size: Mapped[int] = mapped_column(Integer, nullable=False)
    operation_sha256: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
    )

    operation_set: Mapped[ProjectFileOperationSet] = relationship(
        back_populates="operations"
    )


class ProjectFileOperationRun(UUIDPrimaryKeyMixin, TimestampMixin, Base):
    __tablename__ = "project_file_operation_runs"
    __table_args__ = (
        UniqueConstraint(
            "execution_id",
            "operation_set_id",
            name="uq_file_operation_runs_execution_set",
        ),
        CheckConstraint(
            "state IN ('running', 'completed', 'failed', "
            "'rolled_back', 'rollback_incomplete', 'interrupted')",
            name="ck_file_operation_runs_state",
        ),
        Index("ix_file_operation_runs_task", "task_id"),
    )

    execution_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True, native_uuid=False),
        nullable=False,
    )
    job_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True, native_uuid=False),
        nullable=False,
    )
    task_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True, native_uuid=False),
        ForeignKey("tasks.id", ondelete="RESTRICT"),
        nullable=False,
    )
    operation_set_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True, native_uuid=False),
        ForeignKey("project_file_operation_sets.id", ondelete="RESTRICT"),
        nullable=False,
    )
    state: Mapped[str] = mapped_column(String(32), nullable=False)
    owner_pid: Mapped[int] = mapped_column(Integer, nullable=False)
    result_json: Mapped[dict[str, Any] | None] = mapped_column(
        JSON,
        nullable=True,
    )
    error_code: Mapped[str | None] = mapped_column(String(100), nullable=True)


class ProjectFileOperationJournal(UUIDPrimaryKeyMixin, TimestampMixin, Base):
    __tablename__ = "project_file_operation_journal"
    __table_args__ = (
        UniqueConstraint(
            "execution_id",
            "operation_id",
            name="uq_file_operation_journal_execution_operation",
        ),
        CheckConstraint(
            "state IN ('running', 'completed', 'failed', "
            "'rolled_back', 'rollback_incomplete')",
            name="ck_file_operation_journal_state",
        ),
        Index("ix_file_operation_journal_run", "run_id"),
    )

    run_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True, native_uuid=False),
        ForeignKey("project_file_operation_runs.id", ondelete="RESTRICT"),
        nullable=False,
    )
    execution_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True, native_uuid=False),
        nullable=False,
    )
    operation_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True, native_uuid=False),
        nullable=False,
    )
    ordinal: Mapped[int] = mapped_column(Integer, nullable=False)
    state: Mapped[str] = mapped_column(String(32), nullable=False)
    result_json: Mapped[dict[str, Any] | None] = mapped_column(
        JSON,
        nullable=True,
    )
    error_code: Mapped[str | None] = mapped_column(String(100), nullable=True)
