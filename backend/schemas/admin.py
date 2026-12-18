"""Administrator user-management API schemas."""

from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, model_validator

from backend.schemas.common import ORMModel


class AdminUserRead(ORMModel):
    id: UUID
    username: str
    display_name: str
    role: str
    status: str
    created_at: datetime
    last_login_at: datetime | None = None


class AdminUserDetail(AdminUserRead):
    active_session_count: int = 0


class AdminUserUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    display_name: str | None = Field(default=None, min_length=1, max_length=200)
    role: Literal["user", "admin"] | None = None
    status: Literal["active", "disabled"] | None = None

    @model_validator(mode="after")
    def _at_least_one_field(self) -> "AdminUserUpdate":
        if self.display_name is None and self.role is None and self.status is None:
            raise ValueError("At least one field must be provided")
        return self


class AdminSessionRead(BaseModel):
    id: UUID
    created_at: datetime
    last_seen_at: datetime
    expires_at: datetime
    revoked_at: datetime | None = None
    ip_address: str | None = None
    user_agent: str | None = None


class RevokeSessionsResponse(BaseModel):
    revoked_count: int
