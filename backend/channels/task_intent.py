"""Strict natural-language task intent contracts and offline target resolution."""

from __future__ import annotations

from collections.abc import Mapping
from copy import deepcopy
from dataclasses import dataclass
from enum import StrEnum
import os
from typing import Any, Literal, Protocol
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator
from sqlalchemy.orm import Session

from backend.services.errors import DomainError
from backend.services.project_service import ProjectService
from backend.services.session_service import SessionService
from backend.settings import Settings
from backend.storage.models import Project, SessionRecord, User


MAX_TASK_INTENT_PROMPT_CHARACTERS = 512
MAX_PROJECT_HINT_CHARACTERS = 1024
MAX_SESSION_HINT_CHARACTERS = 200
NATURAL_LANGUAGE_TASK_COMMAND = "natural_language_task"
_RESOLUTION_PAGE_SIZE = 500


class TaskIntentErrorCode(StrEnum):
    INVALID_OUTPUT_STRUCTURE = "invalid_output_structure"
    UNSUPPORTED_INTENT = "unsupported_intent"
    EMPTY_PROMPT = "empty_prompt"
    PROMPT_TOO_LONG = "prompt_too_long"
    UNKNOWN_FIELD = "unknown_field"
    INVALID_PROJECT_HINT = "invalid_project_hint"
    INVALID_SESSION_HINT = "invalid_session_hint"
    INTERPRETER_TIMEOUT = "interpreter_timeout"
    INTERPRETER_UNAVAILABLE = "interpreter_unavailable"


class TaskIntentValidationError(ValueError):
    """A fixed-code rejection of untrusted interpreter output."""

    def __init__(self, code: TaskIntentErrorCode) -> None:
        self.code = code
        super().__init__(code.value)


class TaskIntentInterpreterError(RuntimeError):
    """A fixed-code interpreter failure that never retains raw model output."""

    def __init__(self, code: TaskIntentErrorCode) -> None:
        if code not in {
            TaskIntentErrorCode.INTERPRETER_TIMEOUT,
            TaskIntentErrorCode.INTERPRETER_UNAVAILABLE,
        }:
            raise ValueError("Invalid interpreter error code")
        self.code = code
        super().__init__(code.value)


class TaskIntent(BaseModel):
    """The complete authority-neutral contract accepted from an interpreter."""

    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
        strict=True,
    )

    intent: Literal["submit_task"]
    prompt: str = Field(
        min_length=1,
        max_length=MAX_TASK_INTENT_PROMPT_CHARACTERS,
    )
    project_hint: str | None = Field(
        default=None,
        min_length=1,
        max_length=MAX_PROJECT_HINT_CHARACTERS,
    )
    session_hint: str | None = Field(
        default=None,
        min_length=1,
        max_length=MAX_SESSION_HINT_CHARACTERS,
    )

    @field_validator("prompt", "project_hint", "session_hint")
    @classmethod
    def _reject_blank_strings(cls, value: str | None) -> str | None:
        if value is not None and not value.strip():
            raise ValueError("must not be blank")
        return value


def _validation_error_code(
    error: ValidationError,
) -> TaskIntentErrorCode:
    errors = error.errors()
    if any(item["type"] == "extra_forbidden" for item in errors):
        return TaskIntentErrorCode.UNKNOWN_FIELD
    for item in errors:
        location = item["loc"]
        field_name = location[0] if location else None
        error_type = item["type"]
        if field_name == "intent" and error_type in {
            "literal_error",
            "string_type",
        }:
            return TaskIntentErrorCode.UNSUPPORTED_INTENT
        if field_name == "prompt":
            if error_type in {"string_too_short", "value_error"}:
                return TaskIntentErrorCode.EMPTY_PROMPT
            if error_type == "string_too_long":
                return TaskIntentErrorCode.PROMPT_TOO_LONG
        if field_name == "project_hint":
            return TaskIntentErrorCode.INVALID_PROJECT_HINT
        if field_name == "session_hint":
            return TaskIntentErrorCode.INVALID_SESSION_HINT
    return TaskIntentErrorCode.INVALID_OUTPUT_STRUCTURE


def validate_task_intent(
    raw: Mapping[str, Any] | TaskIntent,
) -> TaskIntent:
    """Validate every interpreter result through one fixed-code entry point."""
    if isinstance(raw, TaskIntent):
        try:
            candidate = dict(vars(raw))
        except Exception:
            raise TaskIntentValidationError(
                TaskIntentErrorCode.INVALID_OUTPUT_STRUCTURE
            ) from None
        extra = getattr(raw, "__pydantic_extra__", None)
        if isinstance(extra, Mapping):
            candidate.update(extra)
    elif isinstance(raw, Mapping):
        try:
            candidate = dict(raw)
        except Exception:
            raise TaskIntentValidationError(
                TaskIntentErrorCode.INVALID_OUTPUT_STRUCTURE
            ) from None
    else:
        raise TaskIntentValidationError(
            TaskIntentErrorCode.INVALID_OUTPUT_STRUCTURE
        )
    if not set(candidate).issubset(TaskIntent.model_fields):
        raise TaskIntentValidationError(
            TaskIntentErrorCode.UNKNOWN_FIELD
        )
    try:
        return TaskIntent.model_validate(candidate)
    except ValidationError as error:
        raise TaskIntentValidationError(
            _validation_error_code(error)
        ) from None


class TaskIntentInterpreter(Protocol):
    """Pure interpreter boundary with no database or execution authority."""

    def interpret(self, text: str) -> TaskIntent: ...


class FakeTaskIntentInterpreter:
    """Deterministic offline interpreter used by tests and future integration."""

    def __init__(
        self,
        responses: Mapping[
            str,
            Mapping[str, Any] | TaskIntent | TaskIntentErrorCode,
        ]
        | None = None,
    ) -> None:
        copied = deepcopy(dict(responses or {}))
        allowed_error_codes = {
            TaskIntentErrorCode.INTERPRETER_TIMEOUT,
            TaskIntentErrorCode.INTERPRETER_UNAVAILABLE,
        }
        for response in copied.values():
            if (
                isinstance(response, TaskIntentErrorCode)
                and response not in allowed_error_codes
            ):
                raise ValueError(
                    "Unsupported fake interpreter error code"
                )
        self._responses = copied

    def interpret(self, text: str) -> TaskIntent:
        if not isinstance(text, str) or text not in self._responses:
            raise TaskIntentInterpreterError(
                TaskIntentErrorCode.INTERPRETER_UNAVAILABLE
            )
        response = self._responses[text]
        if isinstance(response, TaskIntentErrorCode):
            raise TaskIntentInterpreterError(response)
        return validate_task_intent(response)


class TaskTargetResolutionCode(StrEnum):
    RESOLVED = "resolved"
    PROJECT_NOT_FOUND = "project_not_found"
    PROJECT_AMBIGUOUS = "project_ambiguous"
    PROJECT_REQUIRED = "project_required"
    PROJECT_INACTIVE = "project_inactive"
    SESSION_NOT_FOUND = "session_not_found"
    SESSION_AMBIGUOUS = "session_ambiguous"
    SESSION_PROJECT_MISMATCH = "session_project_mismatch"
    OWNER_MISMATCH = "owner_mismatch"
    INVALID_INTENT = "invalid_intent"


class TaskSubmissionFailureCode(StrEnum):
    INBOUND_UNAUTHORIZED = "inbound_unauthorized"
    CHAT_DISABLED = "chat_disabled"
    CHAT_ROUTE_UNAVAILABLE = "chat_route_unavailable"
    CHAT_CONVERSATION_REQUIRED = "chat_conversation_required"
    CHAT_TARGET_UNAVAILABLE = "chat_target_unavailable"
    TASK_INTENT_TIMEOUT = "task_intent_timeout"
    TASK_INTENT_UNAVAILABLE = "task_intent_unavailable"
    INVALID_TASK_INTENT = "invalid_task_intent"
    PROJECT_NOT_FOUND = "project_not_found"
    PROJECT_AMBIGUOUS = "project_ambiguous"
    PROJECT_REQUIRED = "project_required"
    PROJECT_INACTIVE = "project_inactive"
    PROJECT_WRITE_DISABLED = "project_write_disabled"
    PROJECT_WRITE_REQUIRES_MANAGED = "project_write_requires_managed"
    SESSION_NOT_FOUND = "session_not_found"
    SESSION_AMBIGUOUS = "session_ambiguous"
    SESSION_PROJECT_MISMATCH = "session_project_mismatch"
    TASK_TARGET_UNAVAILABLE = "task_target_unavailable"


@dataclass(frozen=True, slots=True)
class PreparedTaskSubmission:
    prompt: str
    project_id: UUID
    session_id: UUID


@dataclass(frozen=True, slots=True)
class RejectedTaskSubmission:
    code: TaskSubmissionFailureCode

    @property
    def outcome(self) -> str:
        if self.code in {
            TaskSubmissionFailureCode.CHAT_DISABLED,
            TaskSubmissionFailureCode.CHAT_ROUTE_UNAVAILABLE,
            TaskSubmissionFailureCode.TASK_INTENT_TIMEOUT,
            TaskSubmissionFailureCode.TASK_INTENT_UNAVAILABLE,
        }:
            return "failed"
        return "rejected"


@dataclass(frozen=True, slots=True)
class TaskTargetResolution:
    outcome: TaskTargetResolutionCode
    project_id: UUID | None = None
    session_id: UUID | None = None

    @property
    def resolved(self) -> bool:
        return (
            self.outcome is TaskTargetResolutionCode.RESOLVED
            and self.project_id is not None
            and self.session_id is not None
        )


class TaskTargetResolver:
    """Resolve an intent against one owner's active Projects and Sessions."""

    def __init__(
        self,
        db: Session,
        settings: Settings,
        *,
        project_service: ProjectService | None = None,
        session_service: SessionService | None = None,
    ) -> None:
        self._db = db
        self._projects = project_service or ProjectService(db, settings)
        self._sessions = session_service or SessionService(db)

    def resolve(
        self,
        user: User,
        intent: TaskIntent | Mapping[str, Any],
    ) -> TaskTargetResolution:
        try:
            validated_intent = validate_task_intent(intent)
        except TaskIntentValidationError:
            return TaskTargetResolution(
                TaskTargetResolutionCode.INVALID_INTENT
            )
        if not isinstance(user, User) or user.status != "active":
            return TaskTargetResolution(
                TaskTargetResolutionCode.INVALID_INTENT
            )
        hint = validated_intent.project_hint
        if hint is None or not hint.strip():
            return TaskTargetResolution(
                TaskTargetResolutionCode.INVALID_INTENT
            )

        project_result, project = self._resolve_project(user, hint)
        if project is None:
            return TaskTargetResolution(project_result)

        session_result, session = self._resolve_session(
            user,
            project,
            validated_intent.session_hint,
        )
        if session is None:
            return TaskTargetResolution(session_result)
        return TaskTargetResolution(
            TaskTargetResolutionCode.RESOLVED,
            project_id=project.id,
            session_id=session.id,
        )

    def _owner_projects(self, user: User) -> list[Project]:
        result: list[Project] = []
        offset = 0
        while True:
            page = list(
                self._projects.list(
                    user,
                    offset=offset,
                    limit=_RESOLUTION_PAGE_SIZE,
                    name=None,
                    project_type=None,
                )
            )
            result.extend(page)
            if len(page) < _RESOLUTION_PAGE_SIZE:
                return result
            offset += len(page)

    def _owner_sessions(
        self,
        user: User,
        project_id: UUID,
    ) -> list[SessionRecord]:
        result: list[SessionRecord] = []
        offset = 0
        while True:
            page = list(
                self._sessions.list(
                    user,
                    offset=offset,
                    limit=_RESOLUTION_PAGE_SIZE,
                    project_id=project_id,
                    status="active",
                )
            )
            result.extend(page)
            if len(page) < _RESOLUTION_PAGE_SIZE:
                return result
            offset += len(page)

    def _resolve_project(
        self,
        user: User,
        hint: str,
    ) -> tuple[TaskTargetResolutionCode, Project | None]:
        projects = self._owner_projects(user)
        active = [item for item in projects if item.status == "active"]
        hint_uuid = _try_uuid(hint)
        if hint_uuid is not None:
            owned_match = next(
                (item for item in active if item.id == hint_uuid),
                None,
            )
            if owned_match is not None:
                return TaskTargetResolutionCode.RESOLVED, owned_match
            if any(item.id == hint_uuid for item in projects):
                return TaskTargetResolutionCode.PROJECT_NOT_FOUND, None
            if self._db.get(Project, hint_uuid) is not None:
                return TaskTargetResolutionCode.OWNER_MISMATCH, None
            return TaskTargetResolutionCode.PROJECT_NOT_FOUND, None

        normalized_hint = _normalize_path(hint)
        matches = {
            item.id: item
            for item in active
            if item.name.casefold() == hint.casefold()
            or _normalize_path(item.root_path) == normalized_hint
        }
        if not matches:
            return TaskTargetResolutionCode.PROJECT_NOT_FOUND, None
        if len(matches) > 1:
            return TaskTargetResolutionCode.PROJECT_AMBIGUOUS, None
        return TaskTargetResolutionCode.RESOLVED, next(iter(matches.values()))

    def _resolve_session(
        self,
        user: User,
        project: Project,
        hint: str | None,
    ) -> tuple[TaskTargetResolutionCode, SessionRecord | None]:
        hint_uuid = _try_uuid(hint) if hint is not None else None
        if hint_uuid is not None:
            try:
                session = self._sessions.get(user, hint_uuid)
            except DomainError as error:
                if error.status_code != 404:
                    raise
                if self._db.get(SessionRecord, hint_uuid) is not None:
                    return TaskTargetResolutionCode.OWNER_MISMATCH, None
                return TaskTargetResolutionCode.SESSION_NOT_FOUND, None
            if session.project_id != project.id:
                return TaskTargetResolutionCode.SESSION_PROJECT_MISMATCH, None
            if session.status != "active":
                return TaskTargetResolutionCode.SESSION_NOT_FOUND, None
            return TaskTargetResolutionCode.RESOLVED, session

        active = self._owner_sessions(user, project.id)
        if hint is None:
            if not active:
                return TaskTargetResolutionCode.SESSION_NOT_FOUND, None
            if len(active) > 1:
                return TaskTargetResolutionCode.SESSION_AMBIGUOUS, None
            return TaskTargetResolutionCode.RESOLVED, active[0]

        matches = [
            item
            for item in active
            if isinstance(item.title, str)
            and item.title.casefold() == hint.casefold()
        ]
        if not matches:
            return TaskTargetResolutionCode.SESSION_NOT_FOUND, None
        if len(matches) > 1:
            return TaskTargetResolutionCode.SESSION_AMBIGUOUS, None
        return TaskTargetResolutionCode.RESOLVED, matches[0]


def _try_uuid(value: str | None) -> UUID | None:
    if value is None:
        return None
    try:
        return UUID(value)
    except (ValueError, TypeError):
        return None


def _normalize_path(value: str) -> str:
    try:
        return os.path.normcase(os.path.normpath(value))
    except (TypeError, ValueError):
        return ""


__all__ = [
    "FakeTaskIntentInterpreter",
    "MAX_PROJECT_HINT_CHARACTERS",
    "MAX_SESSION_HINT_CHARACTERS",
    "MAX_TASK_INTENT_PROMPT_CHARACTERS",
    "NATURAL_LANGUAGE_TASK_COMMAND",
    "PreparedTaskSubmission",
    "RejectedTaskSubmission",
    "TaskIntent",
    "TaskIntentErrorCode",
    "TaskIntentInterpreter",
    "TaskIntentInterpreterError",
    "TaskIntentValidationError",
    "TaskSubmissionFailureCode",
    "TaskTargetResolution",
    "TaskTargetResolutionCode",
    "TaskTargetResolver",
    "validate_task_intent",
]
