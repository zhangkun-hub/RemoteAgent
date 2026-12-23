"""RemoteAgent and native agent session API schemas."""

from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import ConfigDict, Field, model_validator

from backend.schemas.common import ORMModel


class SessionCreate(ORMModel):
    project_id: UUID
    title: str | None = Field(default=None, max_length=200)


class SessionPatch(ORMModel):
    model_config = ConfigDict(from_attributes=True, extra="forbid")

    title: str | None = Field(default=None, max_length=200)

    @model_validator(mode="after")
    def validate_patch(self) -> "SessionPatch":
        if not self.model_fields_set:
            raise ValueError("At least one updatable field must be provided")
        return self


class AgentSessionCreate(ORMModel):
    agent_type: str
    working_directory: str = Field(min_length=1, max_length=1024)
    native_session_id: str | None = Field(default=None, max_length=255)


class AgentSessionPatch(ORMModel):
    model_config = ConfigDict(from_attributes=True, extra="forbid")

    status: Literal["active", "ended", "invalid"] | None = Field(default=None)

    @model_validator(mode="after")
    def validate_patch(self) -> "AgentSessionPatch":
        if not self.model_fields_set:
            raise ValueError("At least one updatable field must be provided")
        if "status" in self.model_fields_set and self.status is None:
            raise ValueError("Agent session status cannot be null")
        return self


class AgentSessionRead(ORMModel):
    id: UUID
    session_id: UUID
    agent_type: str
    native_session_id: str | None
    working_directory: str
    status: str
    created_at: datetime
    updated_at: datetime


class SessionRead(ORMModel):
    id: UUID
    user_id: UUID
    project_id: UUID | None
    title: str | None
    status: str
    last_activity_at: datetime | None
    created_at: datetime
    updated_at: datetime
