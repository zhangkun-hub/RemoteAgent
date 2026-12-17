"""Approval API schemas."""

from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import Field

from backend.schemas.common import ORMModel


class ApprovalDecision(ORMModel):
    reason: str | None = Field(default=None, max_length=2000)


class ApprovalRead(ORMModel):
    id: UUID
    task_id: UUID
    approval_type: str
    status: str
    requested_by: UUID
    reviewed_by: UUID | None
    request_details: dict[str, Any]
    decision_details: dict[str, Any] | None
    created_at: datetime
    reviewed_at: datetime | None
