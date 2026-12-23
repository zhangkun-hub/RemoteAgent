"""Durable channel inbox persistence and atomic task creation."""

from __future__ import annotations

import re
import sqlite3
from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any, Literal
from uuid import UUID

from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.orm import Session

from backend.channels.task_intent import (
    MAX_TASK_INTENT_PROMPT_CHARACTERS,
    NATURAL_LANGUAGE_TASK_COMMAND,
    PreparedTaskSubmission,
    RejectedTaskSubmission,
    TaskSubmissionFailureCode,
)
from backend.security.policy_engine import KNOWN_TASK_TYPES
from backend.services.channel_outbox_service import ChannelOutboxService
from backend.services.conversation_message_service import (
    ConversationMessageService,
    PreparedProjectlessUserMessage,
)
from backend.services.conversation_management_service import (
    ConversationManagementIntent,
    ConversationManagementService,
    NO_ACTIVE_CONVERSATION_MESSAGE,
)
from backend.services.db import transaction
from backend.services.errors import DomainError
from backend.services.task_service import TaskService
from backend.settings import Settings, get_settings
from backend.storage.models import (
    ChannelConnector,
    ChannelIdentity,
    ChannelInboundMessage,
    ChannelOutboxMessage,
    ChannelTaskLink,
    Conversation,
    ConversationChannelBinding,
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
_NATURAL_LANGUAGE_TASK_KEYS = frozenset({"name", "version", "text"})
_CONVERSATION_NEW_KEYS = frozenset({"name", "version", "title"})
_CONVERSATION_RENAME_KEYS = frozenset({"name", "version", "title"})
_CONVERSATION_SELECTOR_KEYS = frozenset(
    {"name", "version", "selector"}
)
_CONVERSATION_SIMPLE_COMMANDS = {
    "conversation_list",
    "conversation_current",
    "conversation_archive",
    "conversation_help",
}
_RESPONSE_FAILURE_CODES = frozenset(
    {
        "invalid_command",
        "unknown_template",
        "resource_unavailable",
        "invalid_task_command",
        "task_conflict_or_policy",
        "task_failed",
    }
) | frozenset(code.value for code in TaskSubmissionFailureCode)
_NATURAL_LANGUAGE_AGENT_TYPE = "codex"
_NATURAL_LANGUAGE_TASK_TYPE = "agent_task"
_NATURAL_LANGUAGE_PRIORITY = 5
_NATURAL_LANGUAGE_TIMEOUT_SECONDS = 300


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
class InboundPreparationRequest:
    connector_id: UUID
    inbound_id: UUID
    user_id: UUID | None
    command_name: str
    text: str | None


@dataclass(frozen=True, slots=True)
class PreparedConversationSubmission:
    binding_id: UUID
    connector_id: UUID
    identity_id: UUID
    conversation_id: UUID
    prepared_message: PreparedProjectlessUserMessage


@dataclass(frozen=True, slots=True, repr=False)
class PreparedConversationManagementSubmission:
    intent: ConversationManagementIntent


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
    def _normalize_command(normalized_command: Mapping[str, Any]) -> dict[str, Any]:
        if not isinstance(normalized_command, Mapping):
            raise DomainError(422, "Invalid normalized command")
        name = normalized_command.get("name")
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
            canonical = self._normalize_command(
                inbound.normalized_command  # type: ignore[arg-type]
            )
        except DomainError:
            return InboundPreparationRequest(
                connector_id=connector_id,
                inbound_id=inbound_id,
                user_id=None,
                command_name="invalid",
                text=None,
            )
        try:
            _connector, _identity, user = self._load_processing_context(
                connector_id,
                inbound,
            )
        except _InboundRejected:
            user_id = None
        else:
            user_id = user.id
        return InboundPreparationRequest(
            connector_id=connector_id,
            inbound_id=inbound_id,
            user_id=user_id,
            command_name=canonical["name"],
            text=canonical.get("text"),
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
            if (
                existing.identity_id != identity.id
                or existing.normalized_command != canonical_command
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
            canonical = self._normalize_command(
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
            if has_archived_managed_conversation is not None:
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
            return None
        active_binding, conversation = loaded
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
    ) -> InboundProcessingResult:
        try:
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
        prepared_management_submission: (
            PreparedConversationManagementSubmission | None
        ) = None,
    ) -> InboundProcessingResult:
        if self.task_service.db is not self.db:
            raise RuntimeError("TaskService no longer shares the Channel Session")
        if sum(
            item is not None
            for item in (
                prepared_submission,
                prepared_conversation_submission,
                prepared_management_submission,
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
                canonical = self._normalize_command(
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

            if canonical["name"] == "status":
                return self._process_status_command(
                    inbound,
                    user,
                    canonical,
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
                if prepared_management_submission is not None:
                    return self._process_conversation_management(
                        inbound,
                        identity,
                        user,
                        prepared_management_submission.intent,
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
