"""Authentication request and response schemas."""

from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, Field

from backend.schemas.common import ORMModel


class LoginRequest(BaseModel):
    username: str = Field(min_length=1, max_length=100)
    password: str = Field(max_length=4096)


class PasswordChangeRequest(BaseModel):
    current_password: str = Field(max_length=4096)
    new_password: str = Field(max_length=4096)


class UserPublic(ORMModel):
    id: UUID
    username: str
    display_name: str


class LoginResponse(BaseModel):
    user: UserPublic
    csrf_token: str


class MeResponse(BaseModel):
    user: UserPublic
    auth_mode: str
    csrf_token: str


class AuthSessionRead(BaseModel):
    id: UUID
    created_at: datetime
    last_seen_at: datetime
    expires_at: datetime
    current: bool
    ip_address: str | None = None
    user_agent: str | None = None


class StatusResponse(BaseModel):
    status: str


class SessionRevokeResponse(BaseModel):
    status: str
    current: bool
