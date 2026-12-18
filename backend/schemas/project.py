"""Project API schemas."""

from datetime import datetime
from uuid import UUID

from pydantic import ConfigDict, Field, field_validator, model_validator

from backend.schemas.common import ORMModel


class ProjectCreate(ORMModel):
    name: str = Field(min_length=1, max_length=160)
    root_path: str | None = Field(default=None, max_length=1024)
    project_type: str
    description: str | None = Field(default=None, max_length=2000)

    @field_validator("project_type")
    @classmethod
    def valid_project_type(cls, value: str) -> str:
        if value not in {"existing", "mapped", "managed"}:
            raise ValueError("project_type must be existing, mapped, or managed")
        return value


class ProjectPatch(ORMModel):
    model_config = ConfigDict(from_attributes=True, extra="forbid")

    name: str | None = Field(default=None, min_length=1, max_length=160)
    description: str | None = Field(default=None, max_length=2000)

    @model_validator(mode="after")
    def validate_patch(self) -> "ProjectPatch":
        if not self.model_fields_set:
            raise ValueError("At least one updatable field must be provided")
        if "name" in self.model_fields_set and self.name is None:
            raise ValueError("Project name cannot be null")
        return self


class ProjectRead(ORMModel):
    id: UUID
    owner_id: UUID
    name: str
    description: str | None
    root_path: str
    project_type: str
    status: str
    created_at: datetime
    updated_at: datetime
