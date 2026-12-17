"""RemoteAgent and native agent session API schemas."""

from datetime import datetime
from uuid import UUID

from pydantic import Field

from backend.schemas.common import ORMModel


class SessionCreate(ORMModel):
    project_id: UUID
    title: str | None = Field(default=None, max_length=200)


class SessionPatch(ORMModel):
    title: str | None = Field(default=None, max_length=200)


class AgentSessionCreate(ORMModel):
    agent_type: str
    working_directory: str = Field(min_length=1, max_length=1024)
    native_session_id: str | None = Field(default=None, max_length=255)


class AgentSessionPatch(ORMModel):
    native_session_id: str | None = Field(default=None, max_length=255)
    status: str | None = Field(default=None, max_length=20)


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
    project_id: UUID
    title: str | None
    status: str
    last_activity_at: datetime | None
    created_at: datetime
    updated_at: datetime
