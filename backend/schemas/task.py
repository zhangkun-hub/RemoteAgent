"""Task and event API schemas."""

from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import ConfigDict, Field

from backend.schemas.common import ORMModel


class TaskCreate(ORMModel):
    model_config = ConfigDict(from_attributes=True, extra="forbid")

    project_id: UUID | None = None
    session_id: UUID
    agent_type: str | None = None
    task_type: str = Field(min_length=1, max_length=40)
    description: str = Field(min_length=1)
    priority: int = Field(default=5, ge=0, le=9)
    timeout_seconds: int | None = Field(default=None, gt=0, le=86400)
    validation: dict[str, Any] | None = None


class TaskRead(ORMModel):
    id: UUID
    session_id: UUID
    project_id: UUID | None
    user_id: UUID
    agent_type: str | None
    task_type: str
    description: str
    status: str
    priority: int
    queued_at: datetime | None
    started_at: datetime | None
    finished_at: datetime | None
    timeout_seconds: int | None
    exit_code: int | None
    result_summary: str | None
    error_message: str | None
    policy_decision_json: dict[str, Any] | None = None
    created_at: datetime
    updated_at: datetime


class TaskDetailRead(TaskRead):
    final_answer: str | None = None
    final_answer_truncated: bool = False


class TaskEventRead(ORMModel):
    id: UUID
    task_id: UUID
    sequence: int
    event_type: str
    content: str | None
    metadata_json: dict[str, Any] | None
    created_at: datetime
