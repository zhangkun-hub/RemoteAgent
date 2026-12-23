"""Conversation and message API schemas."""

from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import ConfigDict, Field, field_validator, model_validator

from backend.schemas.common import ORMModel


class ConversationCreate(ORMModel):
    model_config = ConfigDict(from_attributes=True, extra="forbid")

    title: str | None = Field(default=None, max_length=200)


class ConversationRead(ORMModel):
    id: UUID
    user_id: UUID
    title: str | None
    status: str
    last_message_at: datetime | None
    created_at: datetime
    updated_at: datetime


class ConversationMessageCreate(ORMModel):
    model_config = ConfigDict(from_attributes=True, extra="forbid")

    project_id: UUID | None = None
    session_id: UUID | None = None
    content: str = Field(min_length=1, max_length=32_000)
    client_message_id: str = Field(min_length=1, max_length=128)

    @field_validator("content", "client_message_id")
    @classmethod
    def validate_nonblank(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("Value cannot be blank")
        return value

    @model_validator(mode="after")
    def validate_execution_context(self) -> "ConversationMessageCreate":
        if (self.project_id is None) != (self.session_id is None):
            raise ValueError(
                "project_id and session_id must be provided together"
            )
        return self


class ConversationMessageRead(ORMModel):
    id: UUID
    conversation_id: UUID
    sequence: int
    role: str
    content: str
    status: str
    task_id: UUID | None
    metadata: dict[str, Any] | None = Field(
        default=None,
        validation_alias="metadata_json",
        serialization_alias="metadata",
    )
    created_at: datetime
    updated_at: datetime


class ConversationTurnRead(ORMModel):
    conversation_id: UUID
    user_message: ConversationMessageRead
    assistant_message: ConversationMessageRead
    task_id: UUID
    task_status: str
    approval_id: UUID
    approval_status: str


class ConversationChannelBindingCreate(ORMModel):
    model_config = ConfigDict(from_attributes=True, extra="forbid")

    connector_id: UUID
    identity_id: UUID


class ConversationChannelBindingRead(ORMModel):
    id: UUID
    conversation_id: UUID
    connector_id: UUID
    identity_id: UUID
    external_conversation_id: str | None
    conversation_type: str
    status: str
    created_at: datetime
    updated_at: datetime
