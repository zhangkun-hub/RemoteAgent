"""Durable channel inbox persistence and atomic task creation."""

from __future__ import annotations

import re
import sqlite3
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from types import MappingProxyType
from typing import Any, Literal
from uuid import UUID

from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.orm import Session

from backend.channels.chat import (
    CHAT_BUSY_MESSAGE,
    CHAT_INTERRUPTED_MESSAGE,
    CHAT_NO_CONVERSATION_MESSAGE,
    ROUTE_STATE_CHAT,
    ROUTE_STATE_CLARIFY,
    ROUTE_STATE_EXECUTE,
    ROUTE_STATE_EXECUTE_READ,
    ROUTE_STATE_EXECUTE_WRITE,
    ROUTE_STATE_FAILED,
    ROUTE_STATE_PENDING,
    ChatRoute,
)
from backend.channels.task_intent import (
    MAX_TASK_INTENT_PROMPT_CHARACTERS,
    NATURAL_LANGUAGE_TASK_COMMAND,
    PreparedTaskSubmission,
    RejectedTaskSubmission,
    TaskSubmissionFailureCode,
)
from backend.security.policy_engine import KNOWN_TASK_TYPES, RiskLevel
from backend.security.redaction import redact_text
from backend.services.approval_service import ApprovalService
from backend.services.channel_outbox_service import ChannelOutboxService
from backend.services.conversation_context_builder import (
    ConversationContextBuilder,
)
from backend.services.conversation_message_service import (
    ConversationChatTurn,
    ConversationMessageService,
    PreparedProjectlessUserMessage,
)
from backend.services.conversation_management_service import (
    ConversationManagementIntent,
    ConversationManagementService,
    NO_ACTIVE_CONVERSATION_MESSAGE,
)
from backend.services.project_management_service import (
    ProjectManagementIntent,
    ProjectManagementService,
)
from backend.services.project_change_service import capture_project_snapshot
from backend.services.project_write_authorization import (
    is_controlled_project_file_create_task,
    is_project_write_task,
)
from backend.services.project_service import ProjectService
from backend.services.session_service import SessionService
from backend.services.db import transaction
from backend.services.errors import DomainError
from backend.services.task_service import TaskService
from backend.settings import Settings, get_settings
from backend.storage.models import (
    Approval,
    ChannelConnector,
    ChannelIdentity,
    ChannelInboundMessage,
    ChannelOutboxMessage,
    ChannelTaskLink,
    Conversation,
    ConversationChannelBinding,
    ConversationMessage,
    Project,
    SessionRecord,
    Task,
    User,
)
from backend.storage.models.base import utc_now


_PLATFORM_USER_ID = re.compile(r"[A-Za-z0-9_.@-]{1,255}")
_TEMPLATE_ID = re.compile(r"[a-z0-9][a-z0-9_.-]{0,127}")
_RUN_COMMAND_KEYS = frozenset(
    {"name", "version", "project_id", "session_id", "template_id"}
)
_STATUS_COMMAND_KEYS = frozenset({"name", "version", "task_id"})
_APPROVAL_DECISION_KEYS = frozenset(
    {"name", "version", "approval_id", "approve"}
)
_NATURAL_LANGUAGE_TASK_KEYS = frozenset({"name", "version", "text"})
_CONVERSATION_NEW_KEYS = frozenset({"name", "version", "title"})
_CONVERSATION_RENAME_KEYS = frozenset({"name", "version", "title"})
_CONVERSATION_SELECTOR_KEYS = frozenset(
    {"name", "version", "selector"}
)
_PROJECT_CREATE_KEYS = frozenset(
    {"name", "version", "project_name", "root_path"}
)
_PROJECT_SELECTOR_KEYS = frozenset({"name", "version", "selector"})
_PROJECT_RENAME_KEYS = frozenset(
    {"name", "version", "selector", "new_name"}
)
_CONVERSATION_SIMPLE_COMMANDS = {
    "conversation_list",
    "conversation_current",
    "conversation_archive",
    "conversation_help",
}
_TASK_SIMPLE_COMMANDS = {"approval_list", "task_list"}
_KNOWN_RISK_LEVELS = frozenset(item.value for item in RiskLevel)
_TASK_COMMAND_LIMIT = 5
_TASK_SUMMARY_CHARACTERS = 80
_RESPONSE_FAILURE_CODES = frozenset(
    {
        "invalid_command",
        "unknown_template",
        "resource_unavailable",
        "invalid_task_command",
        "task_conflict_or_policy",
        "task_failed",
        "project_path_unsafe",
    }
) | frozenset(code.value for code in TaskSubmissionFailureCode)
_NATURAL_LANGUAGE_AGENT_TYPE = "codex"
_NATURAL_LANGUAGE_TASK_TYPE = "agent_task"
_NATURAL_LANGUAGE_PRIORITY = 5
_NATURAL_LANGUAGE_TIMEOUT_SECONDS = 300
_ROUTING_METADATA_KEY = "_remote_agent_routing"
_ROUTING_METADATA_VERSION = 1
_ROUTING_METADATA_KEYS = frozenset(
    {"version", "state", "binding_id", "conversation_id"}
)
_PERSISTED_ROUTE_STATES = frozenset(
    {
        ROUTE_STATE_PENDING,
        ROUTE_STATE_CHAT,
        ROUTE_STATE_EXECUTE,
        ROUTE_STATE_EXECUTE_READ,
        ROUTE_STATE_EXECUTE_WRITE,
        ROUTE_STATE_CLARIFY,
        ROUTE_STATE_FAILED,
    }
)
_CHAT_ROUTE_FAILURE_CODES = frozenset(
    {
        TaskSubmissionFailureCode.CHAT_DISABLED,
        TaskSubmissionFailureCode.CHAT_ROUTE_UNAVAILABLE,
        TaskSubmissionFailureCode.CHAT_CONVERSATION_REQUIRED,
        TaskSubmissionFailureCode.CHAT_TARGET_UNAVAILABLE,
    }
)


@dataclass(frozen=True)
class InboundRecordResult:
    outcome: Literal["created", "duplicate"]
    inbound_id: UUID
    command_status: str
    result_code: str | None = None


@dataclass(frozen=True)
class InboundProcessingResult:
    outcome: Literal["completed", "rejected", "failed", "not_claimed"]
    inbound_id: UUID
    task_id: UUID | None = None
    result_code: str | None = None


@dataclass(frozen=True, slots=True)
class PersistedRoutingMetadata:
    present: bool = False
    valid: bool = True
    state: str | None = None
    binding_id: UUID | None = None
    conversation_id: UUID | None = None


@dataclass(frozen=True, slots=True)
class InboundPreparationRequest:
    connector_id: UUID
    inbound_id: UUID
    user_id: UUID | None
    identity_id: UUID | None
    command_name: str
    text: str | None
    selected_project_id: UUID | None = None
    routing_state: str | None = None
    routing: PersistedRoutingMetadata = field(
        default_factory=PersistedRoutingMetadata
    )


@dataclass(frozen=True, slots=True)
class PreparedConversationSubmission:
    binding_id: UUID
    connector_id: UUID
    identity_id: UUID
    conversation_id: UUID
    prepared_message: PreparedProjectlessUserMessage


@dataclass(frozen=True, slots=True)
class PreparedUnboundTaskSubmission:
    connector_id: UUID
    inbound_id: UUID
    submission: PreparedTaskSubmission


@dataclass(frozen=True, slots=True, repr=False)
class PreparedConversationManagementSubmission:
    intent: ConversationManagementIntent


@dataclass(frozen=True, slots=True, repr=False)
class PreparedProjectManagementSubmission:
    intent: Any


@dataclass(frozen=True, slots=True)
class PreparedProjectTaskSubmission:
    connector_id: UUID
    inbound_id: UUID
    identity_id: UUID
    project_id: UUID
    prompt: str
    write_requested: bool = False
    file_operations: tuple[dict[str, Any], ...] | None = None


@dataclass(frozen=True, slots=True)
class NaturalLanguageRouteContext:
    connector_id: UUID
    inbound_id: UUID
    user_id: UUID
    text: str
    binding_id: UUID | None
    conversation_id: UUID | None
    history_text: str


@dataclass(frozen=True, slots=True)
class PreparedChatSubmission:
    connector_id: UUID
    inbound_id: UUID
    binding_id: UUID
    identity_id: UUID
    user_id: UUID
    conversation_id: UUID
    content: str
    client_message_id: str
    route: ChatRoute


@dataclass(frozen=True, slots=True)
class ChatStartResult:
    outcome: Literal["started", "not_claimed", "rejected"]
    inbound_id: UUID
    result_code: str | None = None
    conversation_id: UUID | None = None
    user_message_id: UUID | None = None
    assistant_message_id: UUID | None = None
    user_sequence: int | None = None
    history_text: str = ""
    content: str | None = None


@dataclass(frozen=True)
class ChannelTaskTemplate:
    template_id: str
    agent_type: str | None
    task_type: str
    description: str
    priority: int
    timeout_seconds: int | None


DEFAULT_CHANNEL_TASK_TEMPLATES = MappingProxyType(
    {
        "inspect_project": ChannelTaskTemplate(
            template_id="inspect_project",
            agent_type="codex",
            task_type="agent_task",
            description="Inspect the current project and summarize its status.",
            priority=5,
            timeout_seconds=60,
        )
    }
)


class _InboundRejected(Exception):
    """Internal control flow carrying only a fixed result code."""

    def __init__(self, result_code: str) -> None:
        self.result_code = result_code
        super().__init__(result_code)


def _validate_template(template: ChannelTaskTemplate) -> None:
    if not isinstance(template, ChannelTaskTemplate):
        raise ValueError("Channel task template must be a ChannelTaskTemplate")
    if not _TEMPLATE_ID.fullmatch(template.template_id):
        raise ValueError("Invalid channel task template ID")
    if template.agent_type not in {None, "codex", "claude_code"}:
        raise ValueError("Invalid channel task template agent_type")
    if template.task_type not in KNOWN_TASK_TYPES:
        raise ValueError("Invalid channel task template task_type")
    if not isinstance(template.description, str) or not template.description.strip():
        raise ValueError("Channel task template description must not be empty")
    if (
        isinstance(template.priority, bool)
        or not isinstance(template.priority, int)
        or not 0 <= template.priority <= 9
    ):
        raise ValueError("Invalid channel task template priority")
    if template.timeout_seconds is not None and (
        isinstance(template.timeout_seconds, bool)
        or not isinstance(template.timeout_seconds, int)
        or not 1 <= template.timeout_seconds <= 86_400
    ):
        raise ValueError("Invalid channel task template timeout")


def _is_sqlite_busy_domain_error(error: DomainError) -> bool:
    cause: BaseException | None = error.__cause__
    while cause is not None:
        if isinstance(cause, OperationalError):
            code = getattr(cause.orig, "sqlite_errorcode", None)
            primary = code & 0xFF if isinstance(code, int) else None
            if primary in {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED}:
                return True
        cause = cause.__cause__
    return False


def _classify_task_domain_error(error: DomainError) -> tuple[str, str]:
    if error.status_code == 403:
        return "rejected", "user_inactive"
    if error.status_code == 404:
        return "rejected", "resource_unavailable"
    if error.status_code == 422:
        return "rejected", "invalid_task_command"
    if error.status_code == 409:
        return "failed", "task_conflict_or_policy"
    return "failed", "task_failed"


class ChannelInboxService:
    def __init__(
        self,
        db: Session,
        *,
        task_service: TaskService | None = None,
        outbox_service: ChannelOutboxService | None = None,
        templates: Mapping[str, ChannelTaskTemplate] | None = None,
        settings: Settings | None = None,
    ) -> None:
        self.db = db
        self.task_service = task_service if task_service is not None else TaskService(db)
        if self.task_service.db is not db:
            raise ValueError("TaskService must share the ChannelInboxService Session")
        self.outbox_service = (
            outbox_service if outbox_service is not None else ChannelOutboxService(db)
        )
        if self.outbox_service.db is not db:
            raise ValueError("OutboxService must share the ChannelInboxService Session")
        self.settings = settings or getattr(
            self.task_service,
            "settings",
            get_settings(),
        )
        self.approval_service = ApprovalService(
            db,
            settings=self.settings,
        )
        self.conversation_message_service = ConversationMessageService(
            db,
            settings=self.settings,
            task_service=self.task_service,
        )
        selected = DEFAULT_CHANNEL_TASK_TEMPLATES if templates is None else templates
        self._templates: dict[str, ChannelTaskTemplate] = {}
        for key, template in selected.items():
            _validate_template(template)
            if key != template.template_id:
                raise ValueError("Channel task template map key does not match template_id")
            self._templates[key] = template

    @staticmethod
    def _validate_platform_user_id(platform_user_id: str) -> str:
        if (
            not isinstance(platform_user_id, str)
            or not _PLATFORM_USER_ID.fullmatch(platform_user_id)
        ):
            raise DomainError(422, "Invalid WeCom platform user ID")
        return platform_user_id

    @staticmethod
    def _validate_platform_message_id(platform_message_id: str) -> str:
        if (
            not isinstance(platform_message_id, str)
            or not 1 <= len(platform_message_id) <= 255
            or platform_message_id != platform_message_id.strip()
            or any(ord(character) < 32 for character in platform_message_id)
        ):
            raise DomainError(422, "Invalid platform message ID")
        return platform_message_id

    @staticmethod
    def _format_timestamp(value: datetime | None) -> str:
        if value is None:
            return "未记录"
        if value.tzinfo is None:
            value = value.replace(tzinfo=UTC)
        return value.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S UTC")

    @staticmethod
    def _safe_text(
        value: object,
        *,
        fallback: str,
        limit: int,
    ) -> str:
        if not isinstance(value, str):
            return fallback
        redacted = redact_text(value)
        normalized = " ".join(
            "".join(
                character
                if (
                    ord(character) >= 32
                    and ord(character) != 127
                    and not 0xD800 <= ord(character) <= 0xDFFF
                )
                else " "
                for character in redacted
            ).split()
        )
        if not normalized:
            return fallback
        if len(normalized) > limit:
            return normalized[: limit - 1] + "…"
        return normalized

    def _task_target_label(self, task: Task, user: User) -> str:
        if task.project_id is not None:
            project = self.db.get(Project, task.project_id)
            if project is not None and project.owner_id == user.id:
                name = self._safe_text(
                    project.name,
                    fallback="未命名 Project",
                    limit=80,
                )
                return f"Project：{name}"
            return f"Project ID：{task.project_id}"

        remote_session = self.db.get(SessionRecord, task.session_id)
        if (
            remote_session is not None
            and remote_session.user_id == user.id
            and remote_session.conversation_id is not None
        ):
            conversation = self.db.get(
                Conversation,
                remote_session.conversation_id,
            )
            if conversation is not None and conversation.user_id == user.id:
                title = self._safe_text(
                    conversation.title,
                    fallback="未命名对话",
                    limit=80,
                )
                return f"对话：{title}"
            return f"Conversation ID：{remote_session.conversation_id}"
        return f"Session ID：{task.session_id}"

    def _task_summary(self, task: Task) -> str:
        return self._safe_text(
            task.description,
            fallback="未提供任务摘要",
            limit=_TASK_SUMMARY_CHARACTERS,
        )

    @staticmethod
    def _approval_risk(approval: Approval) -> str:
        details = approval.request_details
        if not isinstance(details, Mapping):
            return "unknown"
        policy = details.get("policy")
        if not isinstance(policy, Mapping):
            return "unknown"
        risk = policy.get("risk")
        if isinstance(risk, str) and risk in _KNOWN_RISK_LEVELS:
            return risk
        return "unknown"

    @staticmethod
    def _normalize_persisted_command(
        normalized_command: Mapping[str, Any],
    ) -> dict[str, Any]:
        if not isinstance(normalized_command, Mapping):
            raise DomainError(422, "Invalid normalized command")
        base = {
            key: value
            for key, value in normalized_command.items()
            if key != _ROUTING_METADATA_KEY
        }
        return ChannelInboxService._normalize_command(base)

    @staticmethod
    def _persisted_routing_metadata(
        inbound: ChannelInboundMessage,
    ) -> PersistedRoutingMetadata:
        raw = inbound.normalized_command
        if (
            not isinstance(raw, Mapping)
            or _ROUTING_METADATA_KEY not in raw
        ):
            return PersistedRoutingMetadata()
        metadata = raw[_ROUTING_METADATA_KEY]
        if (
            not isinstance(metadata, Mapping)
            or set(metadata) != _ROUTING_METADATA_KEYS
        ):
            return PersistedRoutingMetadata(present=True, valid=False)
        version = metadata.get("version")
        state = metadata.get("state")
        if (
            isinstance(version, bool)
            or not isinstance(version, int)
            or version != _ROUTING_METADATA_VERSION
            or not isinstance(state, str)
            or state not in _PERSISTED_ROUTE_STATES
            or inbound.result_code != state
        ):
            return PersistedRoutingMetadata(present=True, valid=False)
        parsed: list[UUID | None] = []
        for field_name in ("binding_id", "conversation_id"):
            value = metadata.get(field_name)
            if value is None:
                parsed.append(None)
                continue
            if not isinstance(value, str):
                return PersistedRoutingMetadata(
                    present=True,
                    valid=False,
                )
            try:
                parsed_id = UUID(value)
            except ValueError:
                return PersistedRoutingMetadata(
                    present=True,
                    valid=False,
                )
            if str(parsed_id) != value:
                return PersistedRoutingMetadata(
                    present=True,
                    valid=False,
                )
            parsed.append(parsed_id)
        if (parsed[0] is None) != (parsed[1] is None):
            return PersistedRoutingMetadata(present=True, valid=False)
        return PersistedRoutingMetadata(
            present=True,
            valid=True,
            state=state,
            binding_id=parsed[0],
            conversation_id=parsed[1],
        )

    @staticmethod
    def _command_with_routing_metadata(
        normalized_command: Mapping[str, Any],
        *,
        state: str,
        binding_id: UUID | None,
        conversation_id: UUID | None,
    ) -> dict[str, Any]:
        if state not in _PERSISTED_ROUTE_STATES:
            raise DomainError(422, "Invalid persisted route state")
        if (binding_id is None) != (conversation_id is None):
            raise DomainError(422, "Invalid persisted route target")
        if not isinstance(binding_id, (UUID, type(None))) or not isinstance(
            conversation_id,
            (UUID, type(None)),
        ):
            raise DomainError(422, "Invalid persisted route target")
        command = ChannelInboxService._normalize_persisted_command(
            normalized_command
        )
        command[_ROUTING_METADATA_KEY] = {
            "version": _ROUTING_METADATA_VERSION,
            "state": state,
            "binding_id": str(binding_id) if binding_id else None,
            "conversation_id": (
                str(conversation_id) if conversation_id else None
            ),
        }
        return command

    @staticmethod
    def _normalize_command(normalized_command: Mapping[str, Any]) -> dict[str, Any]:
        if not isinstance(normalized_command, Mapping):
            raise DomainError(422, "Invalid normalized command")
        name = normalized_command.get("name")
        if name in _TASK_SIMPLE_COMMANDS:
            if set(normalized_command) != {"name", "version"}:
                raise DomainError(422, "Invalid normalized command fields")
            version = normalized_command["version"]
            if (
                isinstance(version, bool)
                or not isinstance(version, int)
                or version != 1
            ):
                raise DomainError(
                    422,
                    "Unsupported normalized command version",
                )
            return {"name": name, "version": 1}

        if name == "project_list":
            if set(normalized_command) != {"name", "version", "status"}:
                raise DomainError(422, "Invalid normalized command fields")
            version = normalized_command["version"]
            status = normalized_command["status"]
            if (
                isinstance(version, bool)
                or not isinstance(version, int)
                or version != 1
                or status not in {"active", "archived", "all"}
            ):
                raise DomainError(422, "Invalid project list command")
            return {"name": name, "version": 1, "status": status}

        if name in {"project_current", "project_clear"}:
            if set(normalized_command) != {"name", "version"}:
                raise DomainError(422, "Invalid normalized command fields")
            version = normalized_command["version"]
            if (
                isinstance(version, bool)
                or not isinstance(version, int)
                or version != 1
            ):
                raise DomainError(422, "Unsupported normalized command version")
            return {"name": name, "version": 1}

        if name == "project_create":
            if set(normalized_command) != _PROJECT_CREATE_KEYS:
                raise DomainError(422, "Invalid normalized command fields")
            version = normalized_command["version"]
            project_name = normalized_command["project_name"]
            root_path = normalized_command["root_path"]
            if (
                isinstance(version, bool)
                or not isinstance(version, int)
                or version != 1
                or not isinstance(project_name, str)
                or not project_name.strip()
                or len(project_name) > 160
                or (
                    root_path is not None
                    and (
                        not isinstance(root_path, str)
                        or not root_path.strip()
                        or len(root_path) > 1024
                    )
                )
            ):
                raise DomainError(422, "Invalid project create command")
            return {
                "name": name,
                "version": 1,
                "project_name": project_name.strip(),
                "root_path": (
                    root_path.strip()
                    if isinstance(root_path, str)
                    else None
                ),
            }

        if name in {
            "project_detail",
            "project_switch",
            "project_archive",
            "project_restore",
        }:
            if set(normalized_command) != _PROJECT_SELECTOR_KEYS:
                raise DomainError(422, "Invalid normalized command fields")
            version = normalized_command["version"]
            selector = normalized_command["selector"]
            if (
                isinstance(version, bool)
                or not isinstance(version, int)
                or version != 1
                or not isinstance(selector, str)
                or not selector.strip()
                or len(selector) > 1024
            ):
                raise DomainError(422, "Invalid project selector")
            return {
                "name": name,
                "version": 1,
                "selector": selector.strip(),
            }

        if name == "project_rename":
            if set(normalized_command) != _PROJECT_RENAME_KEYS:
                raise DomainError(422, "Invalid normalized command fields")
            version = normalized_command["version"]
            selector = normalized_command["selector"]
            new_name = normalized_command["new_name"]
            if (
                isinstance(version, bool)
                or not isinstance(version, int)
                or version != 1
                or not isinstance(selector, str)
                or not selector.strip()
                or len(selector) > 1024
                or not isinstance(new_name, str)
                or not new_name.strip()
                or len(new_name) > 160
            ):
                raise DomainError(422, "Invalid project rename command")
            return {
                "name": name,
                "version": 1,
                "selector": selector.strip(),
                "new_name": new_name.strip(),
            }

        if name == "approval_decide":
            if set(normalized_command) != _APPROVAL_DECISION_KEYS:
                raise DomainError(422, "Invalid normalized command fields")
            version = normalized_command["version"]
            if (
                isinstance(version, bool)
                or not isinstance(version, int)
                or version != 1
            ):
                raise DomainError(
                    422,
                    "Unsupported normalized command version",
                )
            approval_id = normalized_command["approval_id"]
            if not isinstance(approval_id, str):
                raise DomainError(422, "Invalid normalized command UUID")
            try:
                canonical_approval_id = str(UUID(approval_id))
            except ValueError as exc:
                raise DomainError(
                    422,
                    "Invalid normalized command UUID",
                ) from exc
            approve = normalized_command["approve"]
            if not isinstance(approve, bool):
                raise DomainError(422, "Invalid approval decision")
            return {
                "name": "approval_decide",
                "version": 1,
                "approval_id": canonical_approval_id,
                "approve": approve,
            }

        if name == "run":
            if set(normalized_command) != _RUN_COMMAND_KEYS:
                raise DomainError(422, "Invalid normalized command fields")
            version = normalized_command["version"]
            if isinstance(version, bool) or not isinstance(version, int) or version != 1:
                raise DomainError(422, "Unsupported normalized command version")
            canonical: dict[str, Any] = {
                "name": "run",
                "version": 1,
            }
            for field_name in ("project_id", "session_id"):
                value = normalized_command[field_name]
                if not isinstance(value, str):
                    raise DomainError(422, "Invalid normalized command UUID")
                try:
                    canonical[field_name] = str(UUID(value))
                except ValueError as exc:
                    raise DomainError(422, "Invalid normalized command UUID") from exc
            template_id = normalized_command["template_id"]
            if not isinstance(template_id, str) or not _TEMPLATE_ID.fullmatch(template_id):
                raise DomainError(422, "Invalid normalized command template")
            canonical["template_id"] = template_id
            return canonical

        if name == "status":
            if set(normalized_command) != _STATUS_COMMAND_KEYS:
                raise DomainError(422, "Invalid normalized command fields")
            version = normalized_command["version"]
            if isinstance(version, bool) or not isinstance(version, int) or version != 1:
                raise DomainError(422, "Unsupported normalized command version")
            task_id = normalized_command["task_id"]
            if not isinstance(task_id, str):
                raise DomainError(422, "Invalid normalized command UUID")
            try:
                canonical_task_id = str(UUID(task_id))
            except ValueError as exc:
                raise DomainError(422, "Invalid normalized command UUID") from exc
            return {
                "name": "status",
                "version": 1,
                "task_id": canonical_task_id,
            }

        if name in _CONVERSATION_SIMPLE_COMMANDS:
            if set(normalized_command) != {"name", "version"}:
                raise DomainError(422, "Invalid normalized command fields")
            version = normalized_command["version"]
            if (
                isinstance(version, bool)
                or not isinstance(version, int)
                or version != 1
            ):
                raise DomainError(
                    422,
                    "Unsupported normalized command version",
                )
            return {"name": name, "version": 1}

        if name in {"conversation_new", "conversation_rename"}:
            expected_keys = (
                _CONVERSATION_NEW_KEYS
                if name == "conversation_new"
                else _CONVERSATION_RENAME_KEYS
            )
            if set(normalized_command) != expected_keys:
                raise DomainError(422, "Invalid normalized command fields")
            version = normalized_command["version"]
            if (
                isinstance(version, bool)
                or not isinstance(version, int)
                or version != 1
            ):
                raise DomainError(
                    422,
                    "Unsupported normalized command version",
                )
            title = normalized_command["title"]
            if name == "conversation_new" and title is None:
                return {"name": name, "version": 1, "title": None}
            if (
                not isinstance(title, str)
                or not title.strip()
                or len(title) > 200
            ):
                raise DomainError(422, "Invalid conversation title")
            return {
                "name": name,
                "version": 1,
                "title": title.strip(),
            }

        if name in {"conversation_switch", "conversation_restore"}:
            if set(normalized_command) != _CONVERSATION_SELECTOR_KEYS:
                raise DomainError(422, "Invalid normalized command fields")
            version = normalized_command["version"]
            if (
                isinstance(version, bool)
                or not isinstance(version, int)
                or version != 1
            ):
                raise DomainError(
                    422,
                    "Unsupported normalized command version",
                )
            selector = normalized_command["selector"]
            if not isinstance(selector, str) or not selector:
                raise DomainError(422, "Invalid conversation selector")
            if selector.isdigit():
                if int(selector) < 1 or str(int(selector)) != selector:
                    raise DomainError(422, "Invalid conversation selector")
            else:
                try:
                    if str(UUID(selector)) != selector:
                        raise ValueError
                except ValueError as exc:
                    raise DomainError(
                        422,
                        "Invalid conversation selector",
                    ) from exc
            return {
                "name": name,
                "version": 1,
                "selector": selector,
            }

        if name == NATURAL_LANGUAGE_TASK_COMMAND:
            if set(normalized_command) != _NATURAL_LANGUAGE_TASK_KEYS:
                raise DomainError(422, "Invalid normalized command fields")
            version = normalized_command["version"]
            if (
                isinstance(version, bool)
                or not isinstance(version, int)
                or version != 1
            ):
                raise DomainError(422, "Unsupported normalized command version")
            text = normalized_command["text"]
            if (
                not isinstance(text, str)
                or not text.strip()
                or len(text) > MAX_TASK_INTENT_PROMPT_CHARACTERS
            ):
                raise DomainError(422, "Invalid natural language task text")
            return {
                "name": NATURAL_LANGUAGE_TASK_COMMAND,
                "version": 1,
                "text": text,
            }

        raise DomainError(422, "Unsupported normalized command")

    def next_recoverable_inbound_id(
        self,
        connector_id: UUID,
        *,
        excluded_ids: frozenset[UUID] = frozenset(),
    ) -> UUID | None:
        """Return the oldest committed command that still needs processing."""
        statement = select(ChannelInboundMessage.id).where(
            ChannelInboundMessage.connector_id == connector_id,
            ChannelInboundMessage.command_status == "received",
        )
        if excluded_ids:
            statement = statement.where(
                ChannelInboundMessage.id.not_in(excluded_ids)
            )
        return self.db.scalar(
            statement.order_by(
                ChannelInboundMessage.created_at.asc(),
                ChannelInboundMessage.id.asc(),
            ).limit(1)
        )

    def load_task_preparation_request(
        self,
        connector_id: UUID,
        inbound_id: UUID,
    ) -> InboundPreparationRequest | None:
        """Read one received command without claiming or mutating it."""
        inbound = self.db.scalar(
            select(ChannelInboundMessage)
            .where(
                ChannelInboundMessage.id == inbound_id,
                ChannelInboundMessage.connector_id == connector_id,
                ChannelInboundMessage.command_status == "received",
            )
            .execution_options(populate_existing=True)
        )
        if inbound is None:
            return None
        try:
            canonical = self._normalize_persisted_command(
                inbound.normalized_command  # type: ignore[arg-type]
            )
            routing = self._persisted_routing_metadata(inbound)
        except DomainError:
            return InboundPreparationRequest(
                connector_id=connector_id,
                inbound_id=inbound_id,
                user_id=None,
                identity_id=None,
                command_name="invalid",
                text=None,
                routing_state=inbound.result_code,
            )
        try:
            _connector, identity, user = self._load_processing_context(
                connector_id,
                inbound,
            )
        except _InboundRejected:
            user_id = None
            identity_id = None
            selected_project_id = None
        else:
            user_id = user.id
            identity_id = identity.id
            selected_project_id = identity.selected_project_id
        return InboundPreparationRequest(
            connector_id=connector_id,
            inbound_id=inbound_id,
            user_id=user_id,
            identity_id=identity_id,
            command_name=canonical["name"],
            text=canonical.get("text"),
            selected_project_id=selected_project_id,
            routing_state=inbound.result_code,
            routing=routing,
        )

    def _process_status_command(
        self,
        inbound: ChannelInboundMessage,
        user: User,
        canonical: Mapping[str, Any],
    ) -> InboundProcessingResult:
        task_id: UUID | None = None
        result_code = "task_unavailable"
        try:
            task = self.task_service.get(user, UUID(canonical["task_id"]))
        except DomainError as exc:
            if exc.status_code not in {403, 404}:
                raise
        else:
            task_id = task.id
            result_code = "status_returned"

        inbound.command_status = "completed"
        inbound.result_code = result_code
        inbound.completed_at = utc_now()
        self.db.flush()
        self.outbox_service.enqueue_status_response(
            inbound.id,
            task_id=task_id,
        )
        return InboundProcessingResult(
            outcome="completed",
            inbound_id=inbound.id,
            task_id=task_id,
            result_code=result_code,
        )

    def _finish_task_command(
        self,
        inbound: ChannelInboundMessage,
        *,
        result_code: str,
        message: str,
    ) -> InboundProcessingResult:
        inbound.command_status = "completed"
        inbound.result_code = result_code
        inbound.completed_at = utc_now()
        self.db.flush()
        self.outbox_service.enqueue_task_command_response(
            inbound.id,
            message,
        )
        self.db.flush()
        return InboundProcessingResult(
            outcome="completed",
            inbound_id=inbound.id,
            result_code=result_code,
        )

    def _process_approval_list(
        self,
        inbound: ChannelInboundMessage,
        user: User,
    ) -> InboundProcessingResult:
        approvals = self.approval_service.list(
            user,
            offset=0,
            limit=_TASK_COMMAND_LIMIT + 1,
            status="pending",
        )
        selected = approvals[:_TASK_COMMAND_LIMIT]
        if not selected:
            message = "当前没有待审批任务。"
        else:
            lines = ["**待审批任务**"]
            for index, approval in enumerate(selected, start=1):
                task = self.task_service.get(user, approval.task_id)
                agent = self._safe_text(
                    task.agent_type,
                    fallback="未指定",
                    limit=40,
                )
                approval_status = self._safe_text(
                    approval.status,
                    fallback="unknown",
                    limit=40,
                )
                lines.extend(
                    [
                        f"{index}. Approval：{str(approval.id)[:8]}…",
                        f"   Approval ID：{approval.id}",
                        f"   Task ID：{task.id}",
                        f"   摘要：{self._task_summary(task)}",
                        f"   Agent：{agent}",
                        f"   执行目标：{self._task_target_label(task, user)}",
                        f"   风险：{self._approval_risk(approval)}",
                        "   创建时间："
                        f"{self._format_timestamp(approval.created_at)}",
                        f"   审批状态：{approval_status}",
                    ]
                )
                if is_project_write_task(task) and task.project_id is not None:
                    project = self.db.get(Project, task.project_id)
                    if project is not None and project.owner_id == user.id:
                        write_capability = (
                            "project.file_create（受控）"
                            if is_controlled_project_file_create_task(task)
                            else "workspace-write"
                        )
                        lines.extend(
                            [
                                f"   写入能力：{write_capability}",
                                f"   Project：{project.name}",
                                f"   根目录：{project.root_path}",
                            ]
                        )
                request_details = approval.request_details
                file_operations = (
                    request_details.get("file_operations")
                    if isinstance(request_details, Mapping)
                    else None
                )
                if isinstance(file_operations, list) and file_operations:
                    lines.append(
                        "   文件操作集 SHA256："
                        f"{request_details.get('file_operation_set_sha256')}"
                    )
                    for operation in file_operations:
                        if not isinstance(operation, Mapping):
                            continue
                        preview = operation.get("content_preview")
                        preview_text = (
                            self._safe_text(
                                preview,
                                fallback="无",
                                limit=160,
                            )
                            if preview is not None
                            else "无"
                        )
                        lines.extend(
                            [
                                "   文件操作："
                                f"{operation.get('operation')} "
                                f"{operation.get('relative_path')}",
                                "     编码："
                                f"{operation.get('encoding')}；"
                                "大小："
                                f"{operation.get('content_size')}；"
                                "overwrite："
                                f"{operation.get('overwrite')}",
                                "     SHA256："
                                f"{operation.get('content_sha256')}",
                                f"     内容预览：{preview_text}",
                            ]
                        )
            if len(approvals) > _TASK_COMMAND_LIMIT:
                lines.append(
                    f"仅显示最近 {_TASK_COMMAND_LIMIT} 条，"
                    "还有更多待审批任务。"
                )
            message = "\n".join(lines)
        return self._finish_task_command(
            inbound,
            result_code="approvals_listed",
            message=message,
        )

    def _process_approval_decision(
        self,
        inbound: ChannelInboundMessage,
        user: User,
        canonical: Mapping[str, Any],
    ) -> InboundProcessingResult:
        approval_id = UUID(canonical["approval_id"])
        approve = bool(canonical["approve"])
        try:
            approval = self.approval_service.decide(
                user,
                approval_id,
                approve=approve,
                reason=(
                    "Approved via WeCom command"
                    if approve
                    else "Rejected via WeCom command"
                ),
            )
        except DomainError as exc:
            if _is_sqlite_busy_domain_error(exc):
                raise
            if exc.status_code in {403, 404}:
                return self._finish_task_command(
                    inbound,
                    result_code="approval_unavailable",
                    message="审批不存在或不可用。",
                )
            if exc.status_code == 409:
                return self._finish_task_command(
                    inbound,
                    result_code="approval_conflict",
                    message=(
                        "审批未生效：该审批已处理，或任务状态与"
                        "安全策略当前不允许此操作。"
                    ),
                )
            raise

        task = self.task_service.get(user, approval.task_id)
        if approve:
            result_code = "approval_approved"
            message = (
                f"已批准审批。\nApproval ID：{approval.id}\n"
                f"Task ID：{task.id}\n任务状态：{task.status}\n"
                "任务将由现有调度流程处理。"
            )
        else:
            result_code = "approval_rejected"
            message = (
                f"已拒绝审批。\nApproval ID：{approval.id}\n"
                f"Task ID：{task.id}\n任务状态：{task.status}\n"
                "对应任务不会执行。"
            )
        return self._finish_task_command(
            inbound,
            result_code=result_code,
            message=message,
        )

    def _process_task_list(
        self,
        inbound: ChannelInboundMessage,
        user: User,
    ) -> InboundProcessingResult:
        tasks = self.task_service.list(
            user,
            offset=0,
            limit=_TASK_COMMAND_LIMIT + 1,
            project_id=None,
            session_id=None,
            status=None,
        )
        selected = tasks[:_TASK_COMMAND_LIMIT]
        if not selected:
            message = "当前没有任务。"
        else:
            lines = ["**最近任务**"]
            for index, task in enumerate(selected, start=1):
                status = self._safe_text(
                    task.status,
                    fallback="unknown",
                    limit=40,
                )
                lines.extend(
                    [
                        f"{index}. Task ID：{task.id}",
                        f"   摘要：{self._task_summary(task)}",
                        "   Project/Conversation："
                        f"{self._task_target_label(task, user)}",
                        f"   状态：{status}",
                        "   创建时间："
                        f"{self._format_timestamp(task.created_at)}",
                    ]
                )
            if len(tasks) > _TASK_COMMAND_LIMIT:
                lines.append(
                    f"仅显示最近 {_TASK_COMMAND_LIMIT} 条任务。"
                )
            message = "\n".join(lines)
        return self._finish_task_command(
            inbound,
            result_code="tasks_listed",
            message=message,
        )

    def _authorize_ingress(
        self,
        connector_id: UUID,
        platform_user_id: str,
    ) -> tuple[ChannelConnector, ChannelIdentity, User]:
        connector = self.db.get(ChannelConnector, connector_id)
        if connector is None:
            raise DomainError(404, "Channel connector not found")
        if not connector.enabled:
            raise DomainError(403, "Channel connector is disabled")
        identity = self.db.scalar(
            select(ChannelIdentity).where(
                ChannelIdentity.connector_id == connector.id,
                ChannelIdentity.platform_user_id == platform_user_id,
                ChannelIdentity.revoked_at.is_(None),
            )
        )
        if identity is None or not identity.enabled:
            raise DomainError(403, "Channel identity is not authorized")
        user = self.db.get(User, identity.user_id)
        if user is None or user.status != "active":
            raise DomainError(403, "RemoteAgent user is not active")
        return connector, identity, user

    def record_inbound(
        self,
        connector_id: UUID,
        platform_user_id: str,
        platform_message_id: str,
        normalized_command: Mapping[str, Any],
    ) -> InboundRecordResult:
        platform_user_id = self._validate_platform_user_id(platform_user_id)
        platform_message_id = self._validate_platform_message_id(platform_message_id)
        canonical_command = self._normalize_command(normalized_command)
        try:
            with transaction(self.db):
                connector, identity, _user = self._authorize_ingress(
                    connector_id,
                    platform_user_id,
                )
                inbound = ChannelInboundMessage(
                    connector_id=connector.id,
                    identity_id=identity.id,
                    platform_message_id=platform_message_id,
                    command_status="received",
                    normalized_command=canonical_command,
                )
                self.db.add(inbound)
                self.db.flush()
        except IntegrityError:
            # The failed insert has been rolled back by transaction()'s
            # SAVEPOINT or owned transaction before this lookup runs.
            existing = self.db.scalar(
                select(ChannelInboundMessage).where(
                    ChannelInboundMessage.connector_id == connector_id,
                    ChannelInboundMessage.platform_message_id == platform_message_id,
                )
            )
            if existing is None:
                raise
            try:
                existing_command = self._normalize_persisted_command(
                    existing.normalized_command  # type: ignore[arg-type]
                )
            except DomainError:
                raise DomainError(
                    409,
                    "message_identifier_conflict",
                ) from None
            if (
                existing.identity_id != identity.id
                or existing_command != canonical_command
            ):
                raise DomainError(409, "message_identifier_conflict")
            return InboundRecordResult(
                outcome="duplicate",
                inbound_id=existing.id,
                command_status=existing.command_status,
                result_code=existing.result_code,
            )
        return InboundRecordResult(
            outcome="created",
            inbound_id=inbound.id,
            command_status="received",
            result_code=None,
        )

    def _load_processing_context(
        self,
        connector_id: UUID,
        inbound: ChannelInboundMessage,
    ) -> tuple[ChannelConnector, ChannelIdentity, User]:
        connector = self.db.scalar(
            select(ChannelConnector)
            .where(ChannelConnector.id == connector_id)
            .execution_options(populate_existing=True)
        )
        if connector is None or connector.id != inbound.connector_id:
            raise _InboundRejected("connector_unavailable")
        if not connector.enabled:
            raise _InboundRejected("connector_disabled")
        identity = self.db.scalar(
            select(ChannelIdentity)
            .where(ChannelIdentity.id == inbound.identity_id)
            .execution_options(populate_existing=True)
        )
        if identity is None or identity.connector_id != connector.id:
            raise _InboundRejected("identity_unavailable")
        if not identity.enabled or identity.revoked_at is not None:
            raise _InboundRejected("identity_disabled")
        user = self.db.scalar(
            select(User)
            .where(User.id == identity.user_id)
            .execution_options(populate_existing=True)
        )
        if user is None or user.status != "active":
            raise _InboundRejected("user_inactive")
        return connector, identity, user

    def _load_active_conversation_binding(
        self,
        inbound: ChannelInboundMessage,
        identity: ChannelIdentity,
        user: User,
    ) -> tuple[ConversationChannelBinding, Conversation] | None:
        binding = self.db.scalar(
            select(ConversationChannelBinding).where(
                ConversationChannelBinding.connector_id
                == inbound.connector_id,
                ConversationChannelBinding.identity_id == identity.id,
                ConversationChannelBinding.status == "active",
                ConversationChannelBinding.conversation_type == "direct",
            )
        )
        if binding is None:
            return None
        conversation = self.db.get(
            Conversation,
            binding.conversation_id,
        )
        if (
            conversation is None
            or conversation.user_id != identity.user_id
            or conversation.user_id != user.id
        ):
            raise _InboundRejected("resource_unavailable")
        if conversation.status != "active":
            raise _InboundRejected("resource_unavailable")
        return binding, conversation

    def prepare_conversation_submission(
        self,
        connector_id: UUID,
        inbound_id: UUID,
    ) -> (
        PreparedConversationSubmission
        | PreparedConversationManagementSubmission
        | RejectedTaskSubmission
        | None
    ):
        """Prepare bound Conversation routing before an inbound write claim."""
        return self._prepare_conversation_submission(
            connector_id,
            inbound_id,
            clarify_archived=True,
        )

    def prepare_execution_conversation_submission(
        self,
        connector_id: UUID,
        inbound_id: UUID,
        *,
        expected_binding_id: UUID | None = None,
        expected_conversation_id: UUID | None = None,
    ) -> (
        PreparedConversationSubmission
        | RejectedTaskSubmission
        | None
    ):
        """Prepare an execution turn without blocking an unbound task."""
        prepared = self._prepare_conversation_submission(
            connector_id,
            inbound_id,
            clarify_archived=False,
            expected_binding_id=expected_binding_id,
            expected_conversation_id=expected_conversation_id,
        )
        if isinstance(prepared, PreparedConversationManagementSubmission):
            return None
        return prepared

    def validate_execute_conversation_target(
        self,
        connector_id: UUID,
        inbound_id: UUID,
        *,
        expected_binding_id: UUID,
        expected_conversation_id: UUID,
    ) -> bool:
        inbound = self.db.scalar(
            select(ChannelInboundMessage).where(
                ChannelInboundMessage.id == inbound_id,
                ChannelInboundMessage.connector_id == connector_id,
                ChannelInboundMessage.command_status == "received",
            )
        )
        if inbound is None:
            return False
        try:
            _connector, identity, user = self._load_processing_context(
                connector_id,
                inbound,
            )
            loaded = self._load_active_conversation_binding(
                inbound,
                identity,
                user,
            )
        except _InboundRejected:
            return False
        return bool(
            loaded is not None
            and loaded[0].id == expected_binding_id
            and loaded[1].id == expected_conversation_id
        )

    def load_natural_language_route_context(
        self,
        connector_id: UUID,
        inbound_id: UUID,
    ) -> NaturalLanguageRouteContext | None:
        inbound = self.db.scalar(
            select(ChannelInboundMessage).where(
                ChannelInboundMessage.id == inbound_id,
                ChannelInboundMessage.connector_id == connector_id,
                ChannelInboundMessage.command_status == "received",
            )
        )
        if inbound is None:
            return None
        try:
            canonical = self._normalize_persisted_command(
                inbound.normalized_command  # type: ignore[arg-type]
            )
        except DomainError:
            return None
        if (
            canonical["name"] != NATURAL_LANGUAGE_TASK_COMMAND
            or not isinstance(canonical.get("text"), str)
        ):
            return None
        try:
            _connector, identity, user = self._load_processing_context(
                connector_id,
                inbound,
            )
            loaded = self._load_active_conversation_binding(
                inbound,
                identity,
                user,
            )
        except _InboundRejected as rejected:
            raise DomainError(409, rejected.result_code) from None
        binding_id: UUID | None = None
        conversation_id: UUID | None = None
        history_text = ""
        if loaded is not None:
            binding, conversation = loaded
            binding_id = binding.id
            conversation_id = conversation.id
            try:
                history_text = (
                    ConversationContextBuilder(
                        self.db,
                        self.settings,
                    )
                    .build_for_conversation(
                        conversation.id,
                        user.id,
                    )
                    .history_text
                )
            except DomainError:
                raise DomainError(
                    409,
                    "chat_context_unavailable",
                ) from None
        return NaturalLanguageRouteContext(
            connector_id=connector_id,
            inbound_id=inbound.id,
            user_id=user.id,
            text=canonical["text"],
            binding_id=binding_id,
            conversation_id=conversation_id,
            history_text=history_text,
        )

    def claim_natural_language_route(
        self,
        connector_id: UUID,
        inbound_id: UUID,
        *,
        pending_state: str,
        binding_id: UUID | None,
        conversation_id: UUID | None,
    ) -> bool:
        """Persist the single allowed route-classification attempt."""
        with transaction(self.db):
            inbound = self.db.scalar(
                select(ChannelInboundMessage)
                .where(
                    ChannelInboundMessage.id == inbound_id,
                    ChannelInboundMessage.connector_id == connector_id,
                    ChannelInboundMessage.command_status == "received",
                )
                .execution_options(populate_existing=True)
            )
            if inbound is None or inbound.result_code is not None:
                return False
            routed_command = self._command_with_routing_metadata(
                inbound.normalized_command,  # type: ignore[arg-type]
                state=pending_state,
                binding_id=binding_id,
                conversation_id=conversation_id,
            )
            claimed = self.db.execute(
                update(ChannelInboundMessage)
                .where(
                    ChannelInboundMessage.id == inbound_id,
                    ChannelInboundMessage.connector_id == connector_id,
                    ChannelInboundMessage.command_status == "received",
                    ChannelInboundMessage.result_code.is_(None),
                )
                .values(
                    result_code=pending_state,
                    normalized_command=routed_command,
                )
            )
            return claimed.rowcount == 1

    def set_natural_language_route_state(
        self,
        connector_id: UUID,
        inbound_id: UUID,
        *,
        expected_state: str,
        new_state: str,
    ) -> bool:
        with transaction(self.db):
            inbound = self.db.scalar(
                select(ChannelInboundMessage)
                .where(
                    ChannelInboundMessage.id == inbound_id,
                    ChannelInboundMessage.connector_id == connector_id,
                    ChannelInboundMessage.command_status == "received",
                )
                .execution_options(populate_existing=True)
            )
            if inbound is None or inbound.result_code != expected_state:
                return False
            routing = self._persisted_routing_metadata(inbound)
            if (
                not routing.present
                or not routing.valid
                or routing.state != expected_state
            ):
                return False
            routed_command = self._command_with_routing_metadata(
                inbound.normalized_command,  # type: ignore[arg-type]
                state=new_state,
                binding_id=routing.binding_id,
                conversation_id=routing.conversation_id,
            )
            changed = self.db.execute(
                update(ChannelInboundMessage)
                .where(
                    ChannelInboundMessage.id == inbound_id,
                    ChannelInboundMessage.connector_id == connector_id,
                    ChannelInboundMessage.command_status == "received",
                    ChannelInboundMessage.result_code == expected_state,
                )
                .values(
                    result_code=new_state,
                    normalized_command=routed_command,
                )
            )
            return changed.rowcount == 1

    def prepare_chat_submission(
        self,
        connector_id: UUID,
        inbound_id: UUID,
        *,
        route: ChatRoute,
        expected_binding_id: UUID,
        expected_conversation_id: UUID,
    ) -> PreparedChatSubmission | None:
        if route not in {ChatRoute.CHAT, ChatRoute.CLARIFY}:
            raise ValueError("Chat route must be chat or clarify")
        inbound = self.db.scalar(
            select(ChannelInboundMessage).where(
                ChannelInboundMessage.id == inbound_id,
                ChannelInboundMessage.connector_id == connector_id,
                ChannelInboundMessage.command_status == "received",
            )
        )
        if inbound is None:
            return None
        try:
            canonical = self._normalize_persisted_command(
                inbound.normalized_command  # type: ignore[arg-type]
            )
            _connector, identity, user = self._load_processing_context(
                connector_id,
                inbound,
            )
            loaded = self._load_active_conversation_binding(
                inbound,
                identity,
                user,
            )
        except (DomainError, _InboundRejected):
            return None
        if (
            canonical["name"] != NATURAL_LANGUAGE_TASK_COMMAND
            or not isinstance(canonical.get("text"), str)
        ):
            return None
        if (
            loaded is None
            or loaded[0].id != expected_binding_id
            or loaded[1].id != expected_conversation_id
        ):
            raise DomainError(409, "chat_target_unavailable")
        binding, conversation = loaded
        return PreparedChatSubmission(
            connector_id=connector_id,
            inbound_id=inbound.id,
            binding_id=binding.id,
            identity_id=identity.id,
            user_id=user.id,
            conversation_id=conversation.id,
            content=canonical["text"],
            client_message_id=f"wecom:{inbound.id}",
            route=route,
        )

    def _finish_chat_without_turn(
        self,
        inbound: ChannelInboundMessage,
        *,
        result_code: str,
        message: str,
    ) -> ChatStartResult:
        inbound.command_status = "rejected"
        inbound.result_code = result_code
        inbound.completed_at = utc_now()
        self.db.flush()
        self.outbox_service.enqueue_chat_response(
            inbound.id,
            message,
        )
        self.db.flush()
        return ChatStartResult(
            outcome="rejected",
            inbound_id=inbound.id,
            result_code=result_code,
        )

    def begin_chat_submission(
        self,
        connector_id: UUID,
        inbound_id: UUID,
        prepared: PreparedChatSubmission,
    ) -> ChatStartResult:
        if (
            prepared.connector_id != connector_id
            or prepared.inbound_id != inbound_id
        ):
            raise RuntimeError("Prepared chat submission does not match inbound")
        with transaction(self.db):
            claimed = self.db.execute(
                update(ChannelInboundMessage)
                .where(
                    ChannelInboundMessage.id == inbound_id,
                    ChannelInboundMessage.connector_id == connector_id,
                    ChannelInboundMessage.command_status == "received",
                )
                .values(
                    command_status="processing",
                    processing_started_at=utc_now(),
                )
            )
            if claimed.rowcount != 1:
                return ChatStartResult(
                    outcome="not_claimed",
                    inbound_id=inbound_id,
                )
            inbound = self.db.scalar(
                select(ChannelInboundMessage)
                .where(ChannelInboundMessage.id == inbound_id)
                .execution_options(populate_existing=True)
            )
            if inbound is None:
                raise RuntimeError("Claimed inbound message disappeared")
            try:
                canonical = self._normalize_persisted_command(
                    inbound.normalized_command  # type: ignore[arg-type]
                )
                _connector, identity, user = (
                    self._load_processing_context(
                        connector_id,
                        inbound,
                    )
                )
            except _InboundRejected as rejected:
                result = self._finish_rejected(
                    inbound,
                    outcome="rejected",
                    result_code=rejected.result_code,
                )
                return ChatStartResult(
                    outcome="rejected",
                    inbound_id=inbound.id,
                    result_code=result.result_code,
                )
            if (
                canonical["name"] != NATURAL_LANGUAGE_TASK_COMMAND
                or canonical.get("text") != prepared.content
                or identity.id != prepared.identity_id
                or user.id != prepared.user_id
            ):
                return self._finish_chat_without_turn(
                    inbound,
                    result_code="chat_conflict",
                    message="聊天请求状态已变化，未创建任务，请重新发送。",
                )
            try:
                loaded = self._load_active_conversation_binding(
                    inbound,
                    identity,
                    user,
                )
            except _InboundRejected:
                loaded = None
            if (
                loaded is None
                or loaded[0].id != prepared.binding_id
                or loaded[1].id != prepared.conversation_id
            ):
                return self._finish_chat_without_turn(
                    inbound,
                    result_code="chat_conversation_required",
                    message=CHAT_NO_CONVERSATION_MESSAGE,
                )
            _binding, conversation = loaded
            try:
                turn = self.conversation_message_service.begin_chat_turn(
                    user,
                    conversation.id,
                    content=prepared.content,
                    client_message_id=prepared.client_message_id,
                    source_inbound_message_id=inbound.id,
                )
            except DomainError as exc:
                if _is_sqlite_busy_domain_error(exc):
                    raise
                if exc.detail == "conversation_busy":
                    return self._finish_chat_without_turn(
                        inbound,
                        result_code="conversation_busy",
                        message=CHAT_BUSY_MESSAGE,
                    )
                if exc.detail == "conversation_archived":
                    return self._finish_chat_without_turn(
                        inbound,
                        result_code="chat_conversation_required",
                        message=CHAT_NO_CONVERSATION_MESSAGE,
                    )
                raise
            if not turn.created:
                return self._finish_chat_without_turn(
                    inbound,
                    result_code="chat_turn_conflict",
                    message=(
                        "聊天请求状态冲突，未创建任务，请重新发送。"
                    ),
                )
            history_text = (
                ConversationContextBuilder(
                    self.db,
                    self.settings,
                )
                .build_for_conversation(
                    conversation.id,
                    user.id,
                    before_sequence=turn.user_message.sequence,
                )
                .history_text
            )
            return ChatStartResult(
                outcome="started",
                inbound_id=inbound.id,
                conversation_id=conversation.id,
                user_message_id=turn.user_message.id,
                assistant_message_id=turn.assistant_message.id,
                user_sequence=turn.user_message.sequence,
                history_text=history_text,
                content=turn.user_message.content,
            )

    def _load_chat_terminal_owner(
        self,
        inbound: ChannelInboundMessage,
    ) -> tuple[ChannelIdentity, User]:
        identity = self.db.get(ChannelIdentity, inbound.identity_id)
        if (
            identity is None
            or identity.connector_id != inbound.connector_id
        ):
            raise DomainError(
                409,
                "Inbound identity relationship is inconsistent",
            )
        user = self.db.get(User, identity.user_id)
        if user is None:
            raise DomainError(409, "Inbound user is unavailable")
        return identity, user

    def _chat_turn_for_processing_inbound(
        self,
        inbound: ChannelInboundMessage,
    ) -> tuple[User, ConversationChatTurn]:
        _identity, user = self._load_chat_terminal_owner(inbound)
        turn = self.conversation_message_service.get_chat_turn_for_inbound(
            user,
            inbound.id,
        )
        if turn is None:
            raise DomainError(409, "chat_turn_unavailable")
        return user, turn

    def store_chat_success(
        self,
        connector_id: UUID,
        inbound_id: UUID,
        *,
        content: str,
        result_code: str,
    ) -> None:
        with transaction(self.db):
            inbound = self.db.scalar(
                select(ChannelInboundMessage)
                .where(
                    ChannelInboundMessage.id == inbound_id,
                    ChannelInboundMessage.connector_id == connector_id,
                    ChannelInboundMessage.command_status == "processing",
                )
                .execution_options(populate_existing=True)
            )
            if inbound is None:
                raise DomainError(409, "chat inbound is not processing")
            user, turn = self._chat_turn_for_processing_inbound(inbound)
            self.conversation_message_service.complete_chat_assistant(
                user,
                turn.assistant_message.id,
                content=content,
                result_code=result_code,
            )

    def store_chat_failure(
        self,
        connector_id: UUID,
        inbound_id: UUID,
        *,
        content: str,
        result_code: str,
        error_code: str | None = None,
    ) -> None:
        with transaction(self.db):
            inbound = self.db.scalar(
                select(ChannelInboundMessage)
                .where(
                    ChannelInboundMessage.id == inbound_id,
                    ChannelInboundMessage.connector_id == connector_id,
                    ChannelInboundMessage.command_status == "processing",
                )
                .execution_options(populate_existing=True)
            )
            if inbound is None:
                raise DomainError(409, "chat inbound is not processing")
            user, turn = self._chat_turn_for_processing_inbound(inbound)
            self.conversation_message_service.fail_chat_assistant(
                user,
                turn.assistant_message.id,
                content=content,
                result_code=result_code,
                error_code=error_code,
            )

    def _finalize_chat_turn(
        self,
        inbound: ChannelInboundMessage,
        turn: ConversationChatTurn,
    ) -> InboundProcessingResult:
        assistant = turn.assistant_message
        if assistant.task_id is not None:
            raise DomainError(409, "chat assistant message is inconsistent")
        if assistant.status == "completed":
            outcome: Literal["completed", "failed"] = "completed"
        elif assistant.status == "failed":
            outcome = "failed"
        else:
            raise DomainError(409, "chat response is not finalized")
        metadata = (
            assistant.metadata_json
            if isinstance(assistant.metadata_json, Mapping)
            else {}
        )
        raw_result_code = metadata.get("result_code")
        if (
            isinstance(raw_result_code, str)
            and re.fullmatch(r"[a-z0-9_]{1,80}", raw_result_code)
        ):
            result_code = raw_result_code
        else:
            result_code = (
                "chat_responded"
                if outcome == "completed"
                else "chat_unavailable"
            )
        inbound.command_status = outcome
        inbound.result_code = result_code
        inbound.completed_at = utc_now()
        self.db.flush()
        self.outbox_service.enqueue_chat_response(
            inbound.id,
            assistant.content,
        )
        self.db.flush()
        return InboundProcessingResult(
            outcome=outcome,
            inbound_id=inbound.id,
            result_code=result_code,
        )

    def finalize_chat_inbound(
        self,
        connector_id: UUID,
        inbound_id: UUID,
    ) -> InboundProcessingResult:
        with transaction(self.db):
            inbound = self.db.scalar(
                select(ChannelInboundMessage)
                .where(
                    ChannelInboundMessage.id == inbound_id,
                    ChannelInboundMessage.connector_id == connector_id,
                    ChannelInboundMessage.command_status == "processing",
                )
                .execution_options(populate_existing=True)
            )
            if inbound is None:
                raise DomainError(409, "chat inbound is not processing")
            _user, turn = self._chat_turn_for_processing_inbound(inbound)
            return self._finalize_chat_turn(inbound, turn)

    def next_recoverable_chat_inbound_id(
        self,
        connector_id: UUID,
        *,
        excluded_ids: frozenset[UUID] = frozenset(),
    ) -> UUID | None:
        statement = (
            select(ChannelInboundMessage.id)
            .join(
                ConversationMessage,
                ConversationMessage.source_inbound_message_id
                == ChannelInboundMessage.id,
            )
            .where(
                ChannelInboundMessage.connector_id == connector_id,
                ChannelInboundMessage.command_status == "processing",
                ConversationMessage.role == "user",
                ConversationMessage.status == "completed",
                ConversationMessage.task_id.is_(None),
            )
        )
        if excluded_ids:
            statement = statement.where(
                ChannelInboundMessage.id.not_in(excluded_ids)
            )
        return self.db.scalar(
            statement.order_by(
                ChannelInboundMessage.created_at.asc(),
                ChannelInboundMessage.id.asc(),
            ).limit(1)
        )

    def recover_chat_inbound(
        self,
        connector_id: UUID,
        inbound_id: UUID,
    ) -> InboundProcessingResult:
        with transaction(self.db):
            inbound = self.db.scalar(
                select(ChannelInboundMessage)
                .where(
                    ChannelInboundMessage.id == inbound_id,
                    ChannelInboundMessage.connector_id == connector_id,
                    ChannelInboundMessage.command_status == "processing",
                )
                .execution_options(populate_existing=True)
            )
            if inbound is None:
                return InboundProcessingResult(
                    outcome="not_claimed",
                    inbound_id=inbound_id,
                )
            user, turn = self._chat_turn_for_processing_inbound(inbound)
            assistant = turn.assistant_message
            if assistant.status == "pending":
                assistant = (
                    self.conversation_message_service.fail_chat_assistant(
                        user,
                        assistant.id,
                        content=CHAT_INTERRUPTED_MESSAGE,
                        result_code="chat_interrupted",
                        error_code="worker_interrupted",
                    )
                )
                turn = ConversationChatTurn(
                    conversation_id=turn.conversation_id,
                    user_message=turn.user_message,
                    assistant_message=assistant,
                    created=False,
                )
            return self._finalize_chat_turn(inbound, turn)

    def _prepare_conversation_submission(
        self,
        connector_id: UUID,
        inbound_id: UUID,
        *,
        clarify_archived: bool,
        expected_binding_id: UUID | None = None,
        expected_conversation_id: UUID | None = None,
    ) -> (
        PreparedConversationSubmission
        | PreparedConversationManagementSubmission
        | RejectedTaskSubmission
        | None
    ):
        inbound = self.db.scalar(
            select(ChannelInboundMessage).where(
                ChannelInboundMessage.id == inbound_id,
                ChannelInboundMessage.connector_id == connector_id,
                ChannelInboundMessage.command_status == "received",
            )
        )
        if inbound is None:
            return None
        try:
            canonical = self._normalize_persisted_command(
                inbound.normalized_command  # type: ignore[arg-type]
            )
        except DomainError:
            return None
        if canonical["name"] != NATURAL_LANGUAGE_TASK_COMMAND:
            return None

        binding = self.db.scalar(
            select(ConversationChannelBinding).where(
                ConversationChannelBinding.connector_id
                == inbound.connector_id,
                ConversationChannelBinding.identity_id
                == inbound.identity_id,
                ConversationChannelBinding.status == "active",
                ConversationChannelBinding.conversation_type == "direct",
            )
        )
        if binding is None:
            if expected_binding_id is not None:
                return RejectedTaskSubmission(
                    TaskSubmissionFailureCode.CHAT_TARGET_UNAVAILABLE
                )
            has_archived_managed_conversation = self.db.scalar(
                select(ConversationChannelBinding.id)
                .join(
                    Conversation,
                    Conversation.id
                    == ConversationChannelBinding.conversation_id,
                )
                .where(
                    ConversationChannelBinding.connector_id
                    == inbound.connector_id,
                    ConversationChannelBinding.identity_id
                    == inbound.identity_id,
                    ConversationChannelBinding.conversation_type == "direct",
                    Conversation.status == "archived",
                )
                .limit(1)
            )
            if (
                clarify_archived
                and has_archived_managed_conversation is not None
            ):
                return PreparedConversationManagementSubmission(
                    ConversationManagementIntent(
                        action="clarify",
                        clarification=NO_ACTIVE_CONVERSATION_MESSAGE,
                    )
                )
            return None
        try:
            _connector, identity, user = self._load_processing_context(
                connector_id,
                inbound,
            )
        except _InboundRejected:
            return RejectedTaskSubmission(
                TaskSubmissionFailureCode.INBOUND_UNAUTHORIZED
            )
        try:
            loaded = self._load_active_conversation_binding(
                inbound,
                identity,
                user,
            )
        except _InboundRejected:
            return RejectedTaskSubmission(
                TaskSubmissionFailureCode.TASK_TARGET_UNAVAILABLE
            )
        if loaded is None:
            if expected_binding_id is not None:
                return RejectedTaskSubmission(
                    TaskSubmissionFailureCode.CHAT_TARGET_UNAVAILABLE
                )
            return None
        active_binding, conversation = loaded
        if (
            expected_binding_id is not None
            and (
                active_binding.id != expected_binding_id
                or conversation.id != expected_conversation_id
            )
        ):
            return RejectedTaskSubmission(
                TaskSubmissionFailureCode.CHAT_TARGET_UNAVAILABLE
            )
        try:
            prepared = (
                self.conversation_message_service
                .prepare_projectless_user_message(
                    user,
                    conversation.id,
                    content=canonical["text"],
                    client_message_id=f"wecom:{inbound.id}",
                    source_inbound_message_id=inbound.id,
                )
            )
        except DomainError as exc:
            if _is_sqlite_busy_domain_error(exc):
                raise
            return RejectedTaskSubmission(
                TaskSubmissionFailureCode.TASK_TARGET_UNAVAILABLE
            )
        return PreparedConversationSubmission(
            binding_id=active_binding.id,
            connector_id=connector_id,
            identity_id=identity.id,
            conversation_id=conversation.id,
            prepared_message=prepared,
        )

    def _resolve_template(
        self,
        normalized_command: object,
    ) -> tuple[dict[str, Any], ChannelTaskTemplate]:
        try:
            canonical = self._normalize_command(normalized_command)  # type: ignore[arg-type]
        except DomainError as exc:
            raise _InboundRejected("invalid_command") from exc
        if canonical["name"] != "run":
            raise _InboundRejected("invalid_command")
        template = self._templates.get(canonical["template_id"])
        if template is None:
            raise _InboundRejected("unknown_template")
        return canonical, template

    @staticmethod
    def _finish_rejected(
        inbound: ChannelInboundMessage,
        *,
        outcome: str,
        result_code: str,
    ) -> InboundProcessingResult:
        now = utc_now()
        inbound.command_status = outcome
        inbound.result_code = result_code
        inbound.completed_at = now
        return InboundProcessingResult(
            outcome=outcome,  # type: ignore[arg-type]
            inbound_id=inbound.id,
            result_code=result_code,
        )

    def _reconcile_existing_link(
        self,
        inbound: ChannelInboundMessage,
        identity: ChannelIdentity,
        user: User,
    ) -> InboundProcessingResult:
        link = self.db.scalar(
            select(ChannelTaskLink).where(
                ChannelTaskLink.origin_inbound_message_id == inbound.id
            )
        )
        if link is None:
            raise _InboundRejected("missing_link")
        task = self.db.get(Task, link.task_id)
        if (
            link.connector_id != inbound.connector_id
            or link.identity_id != identity.id
            or task is None
            or task.user_id != user.id
            or task.user_id != identity.user_id
        ):
            raise RuntimeError("Channel task link invariant mismatch")
        inbound.command_status = "completed"
        inbound.result_code = "already_linked"
        inbound.completed_at = utc_now()
        return InboundProcessingResult(
            outcome="completed",
            inbound_id=inbound.id,
            task_id=task.id,
            result_code="already_linked",
        )

    def _enqueue_terminal_response(
        self,
        inbound: ChannelInboundMessage,
        result: InboundProcessingResult,
    ) -> None:
        # Production SessionLocal disables autoflush. Make the terminal state
        # visible to the same transaction before OutboxService loads it.
        self.db.flush()
        if result.outcome == "completed":
            if result.task_id is not None and result.result_code == "already_linked":
                existing_response = self.db.scalar(
                    select(ChannelOutboxMessage.id).where(
                        ChannelOutboxMessage.source_inbound_message_id
                        == inbound.id
                    )
                )
                if existing_response is not None:
                    return
                task = self.db.get(Task, result.task_id)
                if task is not None and task.status not in {
                    "pending_approval",
                    "queued",
                }:
                    self.outbox_service.enqueue_status_response(
                        inbound.id,
                        task_id=task.id,
                    )
                    return
            self.outbox_service.enqueue_inbound_response(
                inbound.id,
                task_id=result.task_id,
            )
            return
        if (
            result.outcome in {"rejected", "failed"}
            and result.result_code in _RESPONSE_FAILURE_CODES
        ):
            self.outbox_service.enqueue_inbound_response(inbound.id)

    def _process_conversation_management(
        self,
        inbound: ChannelInboundMessage,
        identity: ChannelIdentity,
        user: User,
        intent: ConversationManagementIntent,
    ) -> InboundProcessingResult:
        try:
            result = ConversationManagementService(self.db).execute(
                user,
                connector_id=inbound.connector_id,
                identity_id=identity.id,
                intent=intent,
            )
        except DomainError as exc:
            if _is_sqlite_busy_domain_error(exc):
                raise
            result_code = "conversation_clarification"
            message = "无法完成聊天操作，请检查输入后重试。"
        else:
            result_code = result.result_code
            message = result.message
        inbound.command_status = "completed"
        inbound.result_code = result_code
        inbound.completed_at = utc_now()
        # Production SessionLocal disables autoflush. Make the completed state
        # visible before OutboxService reloads the inbound row.
        self.db.flush()
        self.outbox_service.enqueue_conversation_management_response(
            inbound.id,
            message,
        )
        self.db.flush()
        return InboundProcessingResult(
            outcome="completed",
            inbound_id=inbound.id,
            result_code=result_code,
        )

    def _process_project_management(
        self,
        inbound: ChannelInboundMessage,
        identity: ChannelIdentity,
        user: User,
        intent: ProjectManagementIntent,
    ) -> InboundProcessingResult:
        try:
            result = ProjectManagementService(
                self.db,
                self.settings,
            ).execute(
                user,
                connector_id=inbound.connector_id,
                identity_id=identity.id,
                intent=intent,
            )
        except DomainError as exc:
            result_code = "project_management_failed"
            message = (
                "无法完成 Project 操作。"
                if exc.status_code not in {404, 409}
                else (
                    "Project 当前有未完成任务，无法归档。"
                    if exc.detail == "Project has non-terminal tasks"
                    else "Project 操作未执行，请检查目标、状态或目录。"
                )
            )
        else:
            result_code = result.result_code
            message = result.message
        inbound.command_status = "completed"
        inbound.result_code = result_code
        inbound.completed_at = utc_now()
        self.db.flush()
        self.outbox_service.enqueue_project_management_response(
            inbound.id,
            message,
        )
        self.db.flush()
        return InboundProcessingResult(
            outcome="completed",
            inbound_id=inbound.id,
            result_code=result_code,
            task_id=None,
        )

    def _create_conversation_task_for_inbound(
        self,
        inbound: ChannelInboundMessage,
        identity: ChannelIdentity,
        user: User,
        binding: ConversationChannelBinding,
        conversation: Conversation,
        prepared: PreparedConversationSubmission,
    ) -> InboundProcessingResult:
        prepared_message = prepared.prepared_message
        if (
            prepared.binding_id != binding.id
            or prepared.connector_id != inbound.connector_id
            or prepared.identity_id != identity.id
            or prepared.conversation_id != conversation.id
            or prepared_message.user_id != user.id
            or prepared_message.conversation_id != conversation.id
            or prepared_message.source_inbound_message_id != inbound.id
        ):
            raise RuntimeError("Prepared conversation submission invariant mismatch")
        try:
            turn = self.conversation_message_service.append_user_message(
                user,
                conversation.id,
                content=prepared_message.content,
                client_message_id=prepared_message.client_message_id,
                source_inbound_message_id=inbound.id,
                prepared_projectless=prepared_message,
            )
        except DomainError as exc:
            if _is_sqlite_busy_domain_error(exc):
                raise
            outcome, result_code = _classify_task_domain_error(exc)
            result = self._finish_rejected(
                inbound,
                outcome=outcome,
                result_code=result_code,
            )
            self._enqueue_terminal_response(inbound, result)
            self.db.flush()
            return result

        task = turn.task
        if (
            task.user_id != identity.user_id
            or task.user_id != user.id
            or turn.conversation_id != conversation.id
        ):
            raise RuntimeError("Conversation task owner invariant mismatch")
        link = ChannelTaskLink(
            task_id=task.id,
            connector_id=inbound.connector_id,
            identity_id=identity.id,
            origin_inbound_message_id=inbound.id,
        )
        self.db.add(link)
        self.db.flush()

        inbound.command_status = "completed"
        inbound.result_code = "task_created"
        inbound.completed_at = utc_now()
        result = InboundProcessingResult(
            outcome="completed",
            inbound_id=inbound.id,
            task_id=task.id,
            result_code="task_created",
        )
        self._enqueue_terminal_response(inbound, result)
        self.db.flush()
        return result

    def _create_task_for_inbound(
        self,
        inbound: ChannelInboundMessage,
        identity: ChannelIdentity,
        user: User,
        *,
        project_id: UUID,
        session_id: UUID,
        agent_type: str | None,
        task_type: str,
        description: str,
        priority: int,
        timeout_seconds: int | None,
        propagate_task_domain_error: bool = False,
        project_write: bool = False,
        file_operations: tuple[dict[str, Any], ...] | None = None,
    ) -> InboundProcessingResult:
        try:
            if project_write:
                if not file_operations:
                    raise DomainError(
                        409,
                        "file_operation_clarification_required",
                    )
                task = self.task_service.create_project_file_operation_task(
                    user,
                    project_id=project_id,
                    session_id=session_id,
                    agent_type=agent_type,
                    task_type=task_type,
                    description=description,
                    priority=priority,
                    timeout_seconds=timeout_seconds,
                    operations=list(file_operations),
                )
            else:
                task = self.task_service.create(
                    user,
                    project_id=project_id,
                    session_id=session_id,
                    agent_type=agent_type,
                    task_type=task_type,
                    description=description,
                    priority=priority,
                    timeout_seconds=timeout_seconds,
                    validation=None,
                )
        except DomainError as exc:
            if propagate_task_domain_error:
                raise
            if _is_sqlite_busy_domain_error(exc):
                raise
            outcome, result_code = _classify_task_domain_error(exc)
            result = self._finish_rejected(
                inbound,
                outcome=outcome,
                result_code=result_code,
            )
            self._enqueue_terminal_response(inbound, result)
            self.db.flush()
            return result

        if task.user_id != identity.user_id or user.id != identity.user_id:
            raise RuntimeError("Channel task owner invariant mismatch")

        link = ChannelTaskLink(
            task_id=task.id,
            connector_id=inbound.connector_id,
            identity_id=identity.id,
            origin_inbound_message_id=inbound.id,
        )
        self.db.add(link)
        self.db.flush()

        inbound.command_status = "completed"
        inbound.result_code = "task_created"
        inbound.completed_at = utc_now()
        result = InboundProcessingResult(
            outcome="completed",
            inbound_id=inbound.id,
            task_id=task.id,
            result_code="task_created",
        )
        self._enqueue_terminal_response(inbound, result)
        self.db.flush()
        return result

    def _create_project_task_for_inbound(
        self,
        inbound: ChannelInboundMessage,
        identity: ChannelIdentity,
        user: User,
        prepared: PreparedProjectTaskSubmission,
    ) -> InboundProcessingResult:
        if (
            prepared.connector_id != inbound.connector_id
            or prepared.inbound_id != inbound.id
            or prepared.identity_id != identity.id
            or identity.user_id != user.id
        ):
            raise RuntimeError("Project task preparation invariant mismatch")
        try:
            with transaction(self.db):
                project = ProjectService(self.db, self.settings).get(
                    user,
                    prepared.project_id,
                )
                if project.status != "active":
                    raise DomainError(409, "Project is inactive")
                ProjectService(
                    self.db,
                    self.settings,
                ).validate_usable_path(project)
                if prepared.write_requested:
                    if not self.settings.codex_workspace_write_capable:
                        raise DomainError(
                            409,
                            "project_write_disabled",
                        )
                    if project.project_type != "managed":
                        raise DomainError(
                            409,
                            "project_write_requires_managed",
                        )
                    snapshot = capture_project_snapshot(
                        project.root_path
                    )
                    if not snapshot.complete:
                        raise DomainError(
                            409,
                            "project_path_unsafe",
                        )
                session = SessionService(self.db, self.settings).create(
                    user,
                    project_id=project.id,
                    title=f"WeCom project task: {project.name}"[:200],
                )
                return self._create_task_for_inbound(
                    inbound,
                    identity,
                    user,
                    project_id=project.id,
                    session_id=session.id,
                    agent_type=_NATURAL_LANGUAGE_AGENT_TYPE,
                    task_type=_NATURAL_LANGUAGE_TASK_TYPE,
                    description=prepared.prompt,
                    priority=_NATURAL_LANGUAGE_PRIORITY,
                    timeout_seconds=_NATURAL_LANGUAGE_TIMEOUT_SECONDS,
                    propagate_task_domain_error=True,
                    project_write=prepared.write_requested,
                    file_operations=prepared.file_operations,
                )
        except DomainError as exc:
            if _is_sqlite_busy_domain_error(exc):
                raise
            result_code = (
                exc.detail
                if exc.detail
                in {
                    "project_write_disabled",
                    "project_write_requires_managed",
                    "project_path_unsafe",
                }
                else "resource_unavailable"
            )
            result = self._finish_rejected(
                inbound,
                outcome="rejected",
                result_code=result_code,
            )
            self._enqueue_terminal_response(inbound, result)
            self.db.flush()
            return result

    def process_task_creation(
        self,
        connector_id: UUID,
        inbound_id: UUID,
        *,
        prepared_submission: (
            PreparedTaskSubmission | RejectedTaskSubmission | None
        ) = None,
        prepared_conversation_submission: (
            PreparedConversationSubmission | None
        ) = None,
        prepared_unbound_submission: (
            PreparedUnboundTaskSubmission | None
        ) = None,
        prepared_management_submission: (
            PreparedConversationManagementSubmission | None
        ) = None,
        prepared_project_management_submission: (
            PreparedProjectManagementSubmission | None
        ) = None,
        prepared_project_task_submission: (
            PreparedProjectTaskSubmission | None
        ) = None,
    ) -> InboundProcessingResult:
        if self.task_service.db is not self.db:
            raise RuntimeError("TaskService no longer shares the Channel Session")
        if sum(
            item is not None
            for item in (
                prepared_submission,
                prepared_conversation_submission,
                prepared_unbound_submission,
                prepared_management_submission,
                prepared_project_management_submission,
                prepared_project_task_submission,
            )
        ) > 1:
            raise RuntimeError(
                "An inbound message cannot prepare two task routes"
            )
        with transaction(self.db):
            claimed = self.db.execute(
                update(ChannelInboundMessage)
                .where(
                    ChannelInboundMessage.id == inbound_id,
                    ChannelInboundMessage.connector_id == connector_id,
                    ChannelInboundMessage.command_status == "received",
                )
                .values(
                    command_status="processing",
                    processing_started_at=utc_now(),
                )
            )
            if claimed.rowcount != 1:
                return InboundProcessingResult(
                    outcome="not_claimed",
                    inbound_id=inbound_id,
                )
            inbound = self.db.scalar(
                select(ChannelInboundMessage)
                .where(ChannelInboundMessage.id == inbound_id)
                .execution_options(populate_existing=True)
            )
            if inbound is None:
                raise RuntimeError("Claimed inbound message disappeared")

            try:
                _connector, identity, user = self._load_processing_context(
                    connector_id,
                    inbound,
                )
            except _InboundRejected as rejected:
                result = self._finish_rejected(
                    inbound,
                    outcome="rejected",
                    result_code=rejected.result_code,
                )
                self.db.flush()
                return result

            existing_link = self.db.scalar(
                select(ChannelTaskLink).where(
                    ChannelTaskLink.origin_inbound_message_id == inbound.id
                )
            )
            if existing_link is not None:
                try:
                    result = self._reconcile_existing_link(inbound, identity, user)
                except _InboundRejected as rejected:
                    result = self._finish_rejected(
                        inbound,
                        outcome="failed",
                        result_code=rejected.result_code,
                    )
                self._enqueue_terminal_response(inbound, result)
                self.db.flush()
                return result

            try:
                canonical = self._normalize_persisted_command(
                    inbound.normalized_command  # type: ignore[arg-type]
                )
            except DomainError:
                result = self._finish_rejected(
                    inbound,
                    outcome="rejected",
                    result_code="invalid_command",
                )
                self._enqueue_terminal_response(inbound, result)
                self.db.flush()
                return result

            if canonical["name"] == "approval_list":
                return self._process_approval_list(
                    inbound,
                    user,
                )

            if canonical["name"] == "approval_decide":
                return self._process_approval_decision(
                    inbound,
                    user,
                    canonical,
                )

            if canonical["name"] == "task_list":
                return self._process_task_list(
                    inbound,
                    user,
                )

            if canonical["name"] == "status":
                return self._process_status_command(
                    inbound,
                    user,
                    canonical,
                )

            if canonical["name"].startswith("project_"):
                project_actions = {
                    "project_list": ProjectManagementIntent(
                        action="list",
                        status_filter=canonical.get("status", "all"),
                    ),
                    "project_current": ProjectManagementIntent(
                        action="current",
                    ),
                    "project_clear": ProjectManagementIntent(
                        action="clear",
                    ),
                    "project_create": ProjectManagementIntent(
                        action="create",
                        name=canonical.get("project_name"),
                        root_path=canonical.get("root_path"),
                    ),
                    "project_detail": ProjectManagementIntent(
                        action="detail",
                        selector=canonical.get("selector"),
                    ),
                    "project_switch": ProjectManagementIntent(
                        action="switch",
                        selector=canonical.get("selector"),
                    ),
                    "project_rename": ProjectManagementIntent(
                        action="rename",
                        selector=canonical.get("selector"),
                        name=canonical.get("new_name"),
                    ),
                    "project_archive": ProjectManagementIntent(
                        action="archive",
                        selector=canonical.get("selector"),
                    ),
                    "project_restore": ProjectManagementIntent(
                        action="restore",
                        selector=canonical.get("selector"),
                    ),
                }
                return self._process_project_management(
                    inbound,
                    identity,
                    user,
                    project_actions[canonical["name"]],
                )

            command_management_intent = (
                ConversationManagementIntent.from_command(canonical)
            )
            if command_management_intent is not None:
                return self._process_conversation_management(
                    inbound,
                    identity,
                    user,
                    command_management_intent,
                )

            if canonical["name"] == NATURAL_LANGUAGE_TASK_COMMAND:
                if (
                    isinstance(prepared_submission, RejectedTaskSubmission)
                    and prepared_submission.code
                    in _CHAT_ROUTE_FAILURE_CODES
                ):
                    result = self._finish_rejected(
                        inbound,
                        outcome=prepared_submission.outcome,
                        result_code=prepared_submission.code.value,
                    )
                    self._enqueue_terminal_response(inbound, result)
                    self.db.flush()
                    return result
                if prepared_management_submission is not None:
                    return self._process_conversation_management(
                        inbound,
                        identity,
                        user,
                        prepared_management_submission.intent,
                    )
                if prepared_project_management_submission is not None:
                    return self._process_project_management(
                        inbound,
                        identity,
                        user,
                        prepared_project_management_submission.intent,
                    )
                if prepared_project_task_submission is not None:
                    return self._create_project_task_for_inbound(
                        inbound,
                        identity,
                        user,
                        prepared_project_task_submission,
                    )
                if prepared_unbound_submission is not None:
                    submission = prepared_unbound_submission.submission
                    if (
                        prepared_unbound_submission.connector_id != connector_id
                        or prepared_unbound_submission.inbound_id != inbound_id
                        or not isinstance(submission, PreparedTaskSubmission)
                    ):
                        raise RuntimeError(
                            "Prepared unbound task submission invariant mismatch"
                        )
                    routing = self._persisted_routing_metadata(inbound)
                    if (
                        inbound.result_code
                        not in {
                            ROUTE_STATE_EXECUTE,
                            ROUTE_STATE_EXECUTE_READ,
                        }
                        or not routing.present
                        or not routing.valid
                        or routing.state != inbound.result_code
                        or routing.binding_id is not None
                        or routing.conversation_id is not None
                    ):
                        result = self._finish_rejected(
                            inbound,
                            outcome="rejected",
                            result_code=(
                                TaskSubmissionFailureCode.CHAT_TARGET_UNAVAILABLE.value
                            ),
                        )
                        self._enqueue_terminal_response(inbound, result)
                        self.db.flush()
                        return result
                    return self._create_task_for_inbound(
                        inbound,
                        identity,
                        user,
                        project_id=submission.project_id,
                        session_id=submission.session_id,
                        agent_type=_NATURAL_LANGUAGE_AGENT_TYPE,
                        task_type=_NATURAL_LANGUAGE_TASK_TYPE,
                        description=submission.prompt,
                        priority=_NATURAL_LANGUAGE_PRIORITY,
                        timeout_seconds=_NATURAL_LANGUAGE_TIMEOUT_SECONDS,
                    )
                try:
                    active_conversation = (
                        self._load_active_conversation_binding(
                            inbound,
                            identity,
                            user,
                        )
                    )
                except _InboundRejected as rejected:
                    result = self._finish_rejected(
                        inbound,
                        outcome="rejected",
                        result_code=rejected.result_code,
                    )
                    self._enqueue_terminal_response(inbound, result)
                    self.db.flush()
                    return result

                if active_conversation is not None:
                    if prepared_conversation_submission is None:
                        if isinstance(
                            prepared_submission,
                            RejectedTaskSubmission,
                        ):
                            result = self._finish_rejected(
                                inbound,
                                outcome=prepared_submission.outcome,
                                result_code=prepared_submission.code.value,
                            )
                            self._enqueue_terminal_response(inbound, result)
                            self.db.flush()
                            return result
                        raise RuntimeError(
                            "Conversation binding requires prepared submission"
                        )
                    binding, conversation = active_conversation
                    if (
                        prepared_conversation_submission.binding_id
                        != binding.id
                        or prepared_conversation_submission.conversation_id
                        != conversation.id
                    ):
                        result = self._finish_rejected(
                            inbound,
                            outcome="rejected",
                            result_code="resource_unavailable",
                        )
                        self._enqueue_terminal_response(inbound, result)
                        self.db.flush()
                        return result
                    return self._create_conversation_task_for_inbound(
                        inbound,
                        identity,
                        user,
                        binding,
                        conversation,
                        prepared_conversation_submission,
                    )

                if prepared_conversation_submission is not None:
                    result = self._finish_rejected(
                        inbound,
                        outcome="rejected",
                        result_code="resource_unavailable",
                    )
                    self._enqueue_terminal_response(inbound, result)
                    self.db.flush()
                    return result

                if isinstance(prepared_submission, PreparedTaskSubmission):
                    return self._create_task_for_inbound(
                        inbound,
                        identity,
                        user,
                        project_id=prepared_submission.project_id,
                        session_id=prepared_submission.session_id,
                        agent_type=_NATURAL_LANGUAGE_AGENT_TYPE,
                        task_type=_NATURAL_LANGUAGE_TASK_TYPE,
                        description=prepared_submission.prompt,
                        priority=_NATURAL_LANGUAGE_PRIORITY,
                        timeout_seconds=_NATURAL_LANGUAGE_TIMEOUT_SECONDS,
                    )
                if isinstance(prepared_submission, RejectedTaskSubmission):
                    result = self._finish_rejected(
                        inbound,
                        outcome=prepared_submission.outcome,
                        result_code=prepared_submission.code.value,
                    )
                else:
                    result = self._finish_rejected(
                        inbound,
                        outcome="failed",
                        result_code=(
                            TaskSubmissionFailureCode.TASK_INTENT_UNAVAILABLE.value
                        ),
                    )
                self._enqueue_terminal_response(inbound, result)
                self.db.flush()
                return result

            try:
                canonical, template = self._resolve_template(canonical)
            except _InboundRejected as rejected:
                result = self._finish_rejected(
                    inbound,
                    outcome="rejected",
                    result_code=rejected.result_code,
                )
                self._enqueue_terminal_response(inbound, result)
                self.db.flush()
                return result

            return self._create_task_for_inbound(
                inbound,
                identity,
                user,
                project_id=UUID(canonical["project_id"]),
                session_id=UUID(canonical["session_id"]),
                agent_type=template.agent_type,
                task_type=template.task_type,
                description=template.description,
                priority=template.priority,
                timeout_seconds=template.timeout_seconds,
            )
