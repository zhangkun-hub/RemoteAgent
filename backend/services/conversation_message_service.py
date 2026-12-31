"""Conversation messages and Project or Projectless task execution."""

from __future__ import annotations

from dataclasses import dataclass
import os
from uuid import UUID

from sqlalchemy import func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from backend.channels.chat import CHAT_RESPONSE_CHARACTER_LIMIT
from backend.security.redaction import redact_text
from backend.services.conversation_projection import (
    ASSISTANT_CONTENT_LIMIT,
    project_task_assistant_message,
)
from backend.services.conversation_workspace_service import (
    ConversationWorkspaceService,
)
from backend.services.db import transaction
from backend.services.errors import DomainError
from backend.services.session_service import SessionService
from backend.services.task_service import TaskService
from backend.services.task_state_machine import append_event
from backend.settings import Settings, get_settings
from backend.storage.models import (
    Approval,
    Conversation,
    ConversationMessage,
    Project,
    SessionRecord,
    Task,
    TaskEvent,
    User,
    HpcJob,
    HpcJobSpec,
)
from backend.storage.models.base import utc_now

USER_CONTENT_LIMIT = 32_000
CLIENT_MESSAGE_ID_LIMIT = 128
NATURAL_LANGUAGE_TIMEOUT_SECONDS = 300
_NATURAL_LANGUAGE_AGENT_TYPE = "codex"
_NATURAL_LANGUAGE_TASK_TYPE = "agent_task"
_NATURAL_LANGUAGE_PRIORITY = 5
_HPC_TASK_TYPE = "hpc_slurm"
_ACTIVE_TASK_STATUSES = ("pending_approval", "queued", "running")
_TERMINAL_TASK_STATUSES = (
    "succeeded",
    "failed",
    "cancelled",
    "timed_out",
    "interrupted",
)


@dataclass(frozen=True)
class ConversationTurnResult:
    conversation_id: UUID
    user_message: ConversationMessage
    assistant_message: ConversationMessage
    task: Task
    approval: Approval
    created: bool

    @property
    def task_id(self) -> UUID:
        return self.task.id

    @property
    def task_status(self) -> str:
        return self.task.status

    @property
    def approval_id(self) -> UUID:
        return self.approval.id

    @property
    def approval_status(self) -> str:
        return self.approval.status


@dataclass(frozen=True)
class ConversationChatTurn:
    conversation_id: UUID
    user_message: ConversationMessage
    assistant_message: ConversationMessage
    created: bool


@dataclass(frozen=True)
class _WorkspacePreflight:
    workspace_root: str | None


@dataclass(frozen=True)
class PreparedProjectlessUserMessage:
    user_id: UUID
    conversation_id: UUID
    content: str
    client_message_id: str
    source_inbound_message_id: UUID | None
    workspace_root: str | None


class ConversationMessageService:
    def __init__(
        self,
        db: Session,
        *,
        settings: Settings | None = None,
        task_service: TaskService | None = None,
        workspace_service: ConversationWorkspaceService | None = None,
    ):
        self.db = db
        self.settings = settings or get_settings()
        self.task_service = task_service or TaskService(db, self.settings)
        self.workspace_service = (
            workspace_service
            or ConversationWorkspaceService(self.settings)
        )

    @staticmethod
    def _normalize_content(content: str) -> str:
        if not isinstance(content, str):
            raise DomainError(422, "Message content must be a string")
        normalized = content.strip()
        if not normalized:
            raise DomainError(422, "Message content cannot be empty")
        if len(content) > USER_CONTENT_LIMIT:
            raise DomainError(422, "Message content is too long")
        return normalized

    @staticmethod
    def _normalize_client_id(client_message_id: str) -> str:
        if not isinstance(client_message_id, str):
            raise DomainError(422, "client_message_id must be a string")
        normalized = client_message_id.strip()
        if not normalized:
            raise DomainError(422, "client_message_id cannot be empty")
        if len(client_message_id) > CLIENT_MESSAGE_ID_LIMIT:
            raise DomainError(422, "client_message_id is too long")
        return normalized

    def _owned_conversation(
        self,
        user: User,
        conversation_id: UUID,
        *,
        active_only: bool = False,
        reserve_write: bool = False,
    ) -> Conversation:
        if reserve_write:
            self.db.execute(
                update(Conversation)
                .where(
                    Conversation.id == conversation_id,
                    Conversation.user_id == user.id,
                    *(
                        (Conversation.status == "active",)
                        if active_only
                        else ()
                    ),
                )
                .values(updated_at=Conversation.updated_at)
            )
        conversation = self.db.scalar(
            select(Conversation)
            .where(
                Conversation.id == conversation_id,
                Conversation.user_id == user.id,
            )
            .execution_options(populate_existing=True)
        )
        if conversation is None:
            raise DomainError(404, "Conversation not found")
        if active_only and conversation.status != "active":
            raise DomainError(409, "conversation_archived")
        return conversation

    def _reconcile_pending_for_conversation(
        self,
        conversation_id: UUID,
    ) -> int:
        rows = list(
            self.db.execute(
                select(ConversationMessage, Task)
                .join(Task, ConversationMessage.task_id == Task.id)
                .where(
                    ConversationMessage.conversation_id == conversation_id,
                    ConversationMessage.role == "assistant",
                    ConversationMessage.status == "pending",
                    Task.status.in_(_TERMINAL_TASK_STATUSES),
                )
                .execution_options(populate_existing=True)
            )
        )
        updated = 0
        for _message, task in rows:
            if project_task_assistant_message(self.db, task):
                updated += 1
        return updated

    def reconcile_pending_assistant_messages(
        self,
        user: User,
        conversation_id: UUID,
    ) -> int:
        with transaction(self.db):
            conversation = self._owned_conversation(
                user,
                conversation_id,
                reserve_write=True,
            )
            updated = self._reconcile_pending_for_conversation(conversation.id)
            self.db.flush()
        return updated

    def _resolve_project_session(
        self,
        user: User,
        conversation: Conversation,
        project_id: UUID,
        session_id: UUID,
    ) -> tuple[Project, SessionRecord]:
        project = self.db.scalar(
            select(Project).where(
                Project.id == project_id,
                Project.owner_id == user.id,
            )
        )
        if project is None:
            raise DomainError(404, "Project not found")
        if project.status != "active":
            raise DomainError(409, "Project is inactive")

        remote_session = self.db.scalar(
            select(SessionRecord)
            .where(
                SessionRecord.id == session_id,
                SessionRecord.user_id == user.id,
            )
            .execution_options(populate_existing=True)
        )
        if remote_session is None:
            raise DomainError(404, "Session not found")
        if remote_session.project_id != project.id:
            raise DomainError(
                409,
                "Session does not belong to the requested project",
            )
        if remote_session.status != "active":
            raise DomainError(409, "Session is closed")
        if remote_session.workspace_root is not None:
            raise DomainError(409, "Unsupported session execution context")
        other_active_session = self.db.scalar(
            select(SessionRecord.id)
            .where(
                SessionRecord.conversation_id == conversation.id,
                SessionRecord.status == "active",
                SessionRecord.id != remote_session.id,
            )
            .limit(1)
        )
        if other_active_session is not None:
            raise DomainError(
                409,
                "Conversation already has an active session",
            )
        if remote_session.conversation_id is None:
            remote_session.conversation_id = conversation.id
            self.db.flush()
        elif remote_session.conversation_id != conversation.id:
            raise DomainError(
                409,
                "Session is already linked to another conversation",
            )
        return project, remote_session

    def _preflight_projectless_turn(
        self,
        user: User,
        conversation_id: UUID,
        *,
        content: str,
        client_message_id: str,
    ) -> _WorkspacePreflight:
        """Read committed state in a separate session before filesystem work."""
        read_db = Session(
            bind=self.db.get_bind(),
            autoflush=False,
            expire_on_commit=False,
        )
        try:
            conversation = read_db.scalar(
                select(Conversation).where(
                    Conversation.id == conversation_id,
                    Conversation.user_id == user.id,
                )
            )
            if conversation is None:
                raise DomainError(404, "Conversation not found")
            if conversation.status != "active":
                raise DomainError(409, "conversation_archived")
            existing = read_db.scalar(
                select(ConversationMessage).where(
                    ConversationMessage.conversation_id
                    == conversation.id,
                    ConversationMessage.client_message_id
                    == client_message_id,
                )
            )
            if existing is not None:
                if (
                    existing.role != "user"
                    or existing.content != content
                ):
                    raise DomainError(409, "idempotency_conflict")
                return _WorkspacePreflight(
                    workspace_root=None,
                )
            pending_assistant = read_db.scalar(
                select(ConversationMessage.id)
                .where(
                    ConversationMessage.conversation_id
                    == conversation.id,
                    ConversationMessage.role == "assistant",
                    ConversationMessage.status == "pending",
                )
                .limit(1)
            )
            active_task = read_db.scalar(
                select(Task.id)
                .join(
                    ConversationMessage,
                    ConversationMessage.task_id == Task.id,
                )
                .where(
                    ConversationMessage.conversation_id
                    == conversation.id,
                    Task.status.in_(_ACTIVE_TASK_STATUSES),
                )
                .limit(1)
            )
            if pending_assistant is not None or active_task is not None:
                raise DomainError(409, "conversation_busy")
            active_sessions = list(
                read_db.scalars(
                    select(SessionRecord)
                    .where(
                        SessionRecord.conversation_id
                        == conversation.id,
                        SessionRecord.status == "active",
                    )
                    .execution_options(populate_existing=True)
                )
            )
            if len(active_sessions) > 1:
                raise DomainError(409, "workspace_unavailable")
            existing_root: str | None = None
            if active_sessions:
                active_session = active_sessions[0]
                if (
                    active_session.user_id != user.id
                    or active_session.project_id is not None
                    or not active_session.workspace_root
                ):
                    raise DomainError(
                        409,
                        "Conversation already has an active Project Session",
                    )
                existing_root = active_session.workspace_root
        finally:
            read_db.close()

        if existing_root is not None:
            existing_workspace = (
                self.workspace_service.validate_existing_workspace(
                    existing_root,
                    conversation_id,
                )
            )
            return _WorkspacePreflight(
                workspace_root=str(existing_workspace),
            )
        workspace = self.workspace_service.ensure_workspace(
            conversation_id
        )
        workspace = self.workspace_service.validate_existing_workspace(
            workspace,
            conversation_id,
        )
        return _WorkspacePreflight(
            workspace_root=str(workspace),
        )

    def _load_turn(
        self,
        *,
        conversation_id: UUID,
        user_message: ConversationMessage,
        created: bool,
    ) -> ConversationTurnResult:
        if user_message.task_id is None:
            raise DomainError(409, "conversation_turn_incomplete")
        task = self.db.scalar(
            select(Task)
            .where(Task.id == user_message.task_id)
            .execution_options(populate_existing=True)
        )
        assistant = self.db.scalar(
            select(ConversationMessage)
            .where(
                ConversationMessage.task_id == user_message.task_id,
                ConversationMessage.role == "assistant",
            )
            .execution_options(populate_existing=True)
        )
        approval = self.db.scalar(
            select(Approval)
            .where(Approval.task_id == user_message.task_id)
            .execution_options(populate_existing=True)
        )
        if task is None or assistant is None or approval is None:
            raise DomainError(409, "conversation_turn_incomplete")
        return ConversationTurnResult(
            conversation_id=conversation_id,
            user_message=user_message,
            assistant_message=assistant,
            task=task,
            approval=approval,
            created=created,
        )

    def prepare_projectless_user_message(
        self,
        user: User,
        conversation_id: UUID,
        *,
        content: str,
        client_message_id: str,
        source_inbound_message_id: UUID | None = None,
    ) -> PreparedProjectlessUserMessage:
        """Prepare filesystem work before entering an inbound write transaction."""
        normalized_content = self._normalize_content(content)
        normalized_client_id = self._normalize_client_id(client_message_id)
        if (
            source_inbound_message_id is not None
            and not isinstance(source_inbound_message_id, UUID)
        ):
            raise DomainError(
                422,
                "source_inbound_message_id must be a UUID",
            )
        preflight = self._preflight_projectless_turn(
            user,
            conversation_id,
            content=normalized_content,
            client_message_id=normalized_client_id,
        )
        return PreparedProjectlessUserMessage(
            user_id=user.id,
            conversation_id=conversation_id,
            content=normalized_content,
            client_message_id=normalized_client_id,
            source_inbound_message_id=source_inbound_message_id,
            workspace_root=preflight.workspace_root,
        )

    def _assistant_for_chat_user(
        self,
        user_message: ConversationMessage,
    ) -> ConversationMessage:
        assistant = self.db.scalar(
            select(ConversationMessage)
            .where(
                ConversationMessage.conversation_id
                == user_message.conversation_id,
                ConversationMessage.sequence
                == user_message.sequence + 1,
                ConversationMessage.role == "assistant",
                ConversationMessage.task_id.is_(None),
            )
            .execution_options(populate_existing=True)
        )
        if assistant is None:
            raise DomainError(409, "conversation_turn_incomplete")
        return assistant

    def get_chat_turn_for_inbound(
        self,
        user: User,
        inbound_id: UUID,
    ) -> ConversationChatTurn | None:
        user_message = self.db.scalar(
            select(ConversationMessage)
            .join(
                Conversation,
                Conversation.id
                == ConversationMessage.conversation_id,
            )
            .where(
                Conversation.user_id == user.id,
                ConversationMessage.source_inbound_message_id == inbound_id,
                ConversationMessage.role == "user",
                ConversationMessage.task_id.is_(None),
            )
            .execution_options(populate_existing=True)
        )
        if user_message is None:
            return None
        assistant = self._assistant_for_chat_user(user_message)
        return ConversationChatTurn(
            conversation_id=user_message.conversation_id,
            user_message=user_message,
            assistant_message=assistant,
            created=False,
        )

    def begin_chat_turn(
        self,
        user: User,
        conversation_id: UUID,
        *,
        content: str,
        client_message_id: str,
        source_inbound_message_id: UUID,
    ) -> ConversationChatTurn:
        """Persist one taskless user message and pending assistant message."""
        normalized_content = self._normalize_content(content)
        normalized_client_id = self._normalize_client_id(
            client_message_id
        )
        if not isinstance(source_inbound_message_id, UUID):
            raise DomainError(
                422,
                "source_inbound_message_id must be a UUID",
            )
        try:
            with transaction(self.db):
                conversation = self._owned_conversation(
                    user,
                    conversation_id,
                    active_only=True,
                    reserve_write=True,
                )
                existing = self.db.scalar(
                    select(ConversationMessage)
                    .where(
                        ConversationMessage.conversation_id
                        == conversation.id,
                        ConversationMessage.client_message_id
                        == normalized_client_id,
                    )
                    .execution_options(populate_existing=True)
                )
                if existing is not None:
                    if (
                        existing.role != "user"
                        or existing.content != normalized_content
                        or existing.source_inbound_message_id
                        != source_inbound_message_id
                        or existing.task_id is not None
                    ):
                        raise DomainError(409, "idempotency_conflict")
                    assistant = self._assistant_for_chat_user(existing)
                    return ConversationChatTurn(
                        conversation_id=conversation.id,
                        user_message=existing,
                        assistant_message=assistant,
                        created=False,
                    )

                pending_assistant = self.db.scalar(
                    select(ConversationMessage.id)
                    .where(
                        ConversationMessage.conversation_id
                        == conversation.id,
                        ConversationMessage.role == "assistant",
                        ConversationMessage.status == "pending",
                    )
                    .limit(1)
                )
                active_task = self.db.scalar(
                    select(Task.id)
                    .join(
                        ConversationMessage,
                        ConversationMessage.task_id == Task.id,
                    )
                    .where(
                        ConversationMessage.conversation_id
                        == conversation.id,
                        Task.status.in_(_ACTIVE_TASK_STATUSES),
                    )
                    .limit(1)
                )
                if pending_assistant is not None or active_task is not None:
                    raise DomainError(409, "conversation_busy")

                last_sequence = (
                    self.db.scalar(
                        select(func.max(ConversationMessage.sequence)).where(
                            ConversationMessage.conversation_id
                            == conversation.id
                        )
                    )
                    or 0
                )
                now = utc_now()
                user_message = ConversationMessage(
                    conversation_id=conversation.id,
                    sequence=last_sequence + 1,
                    role="user",
                    content=normalized_content,
                    status="completed",
                    task_id=None,
                    client_message_id=normalized_client_id,
                    source_inbound_message_id=source_inbound_message_id,
                    created_at=now,
                    updated_at=now,
                )
                assistant_message = ConversationMessage(
                    conversation_id=conversation.id,
                    sequence=last_sequence + 2,
                    role="assistant",
                    content="",
                    status="pending",
                    task_id=None,
                    created_at=now,
                    updated_at=now,
                )
                self.db.add_all([user_message, assistant_message])
                conversation.last_message_at = now
                conversation.updated_at = now
                self.db.flush()
                return ConversationChatTurn(
                    conversation_id=conversation.id,
                    user_message=user_message,
                    assistant_message=assistant_message,
                    created=True,
                )
        except IntegrityError as exc:
            raise DomainError(
                409,
                "Conversation update conflicted; refresh and retry",
            ) from exc

    @staticmethod
    def _normalize_chat_assistant_content(content: object) -> str:
        if not isinstance(content, str):
            raise DomainError(422, "Chat response must be a string")
        normalized = redact_text(content).strip()
        if not normalized:
            raise DomainError(422, "Chat response cannot be empty")
        if len(normalized) > CHAT_RESPONSE_CHARACTER_LIMIT:
            raise DomainError(422, "Chat response is too long")
        return normalized

    def _transition_chat_assistant(
        self,
        user: User,
        message_id: UUID,
        *,
        status: str,
        content: str,
        metadata: dict,
    ) -> ConversationMessage:
        normalized = self._normalize_chat_assistant_content(content)
        with transaction(self.db):
            message = self._owned_message(user, message_id)
            if message.role != "assistant" or message.task_id is not None:
                raise DomainError(
                    409,
                    "Chat assistant message is inconsistent",
                )
            if message.status == status:
                if message.content == normalized:
                    return message
                raise DomainError(409, "Chat message already finalized")
            if message.status != "pending":
                raise DomainError(409, "Chat message was already finalized")
            changed = self.db.execute(
                update(ConversationMessage)
                .where(
                    ConversationMessage.id == message.id,
                    ConversationMessage.role == "assistant",
                    ConversationMessage.status == "pending",
                    ConversationMessage.task_id.is_(None),
                )
                .values(
                    status=status,
                    content=normalized,
                    metadata_json=metadata,
                    updated_at=utc_now(),
                )
            )
            if changed.rowcount != 1:
                raise DomainError(
                    409,
                    "Chat message changed concurrently",
                )
            self.db.refresh(message)
        return message

    def complete_chat_assistant(
        self,
        user: User,
        message_id: UUID,
        *,
        content: str,
        result_code: str,
    ) -> ConversationMessage:
        return self._transition_chat_assistant(
            user,
            message_id,
            status="completed",
            content=content,
            metadata={
                "mode": "chat",
                "result_code": result_code,
            },
        )

    def fail_chat_assistant(
        self,
        user: User,
        message_id: UUID,
        *,
        content: str,
        result_code: str,
        error_code: str | None = None,
    ) -> ConversationMessage:
        metadata = {
            "mode": "chat",
            "result_code": result_code,
        }
        if error_code is not None:
            metadata["error_code"] = error_code
        return self._transition_chat_assistant(
            user,
            message_id,
            status="failed",
            content=content,
            metadata=metadata,
        )

    def append_user_message(
        self,
        user: User,
        conversation_id: UUID,
        *,
        content: str,
        client_message_id: str,
        project_id: UUID | None = None,
        session_id: UUID | None = None,
        source_inbound_message_id: UUID | None = None,
        prepared_projectless: PreparedProjectlessUserMessage | None = None,
        execution_backend: str = "local",
        hpc_job_spec: HpcJobSpec | None = None,
        hpc_task_type: str = _HPC_TASK_TYPE,
        hpc_task_id: UUID | None = None,
        hpc_approval_context: dict[str, object] | None = None,
        hpc_artifact_event: dict[str, object] | None = None,
    ) -> ConversationTurnResult:
        normalized_content = self._normalize_content(content)
        normalized_client_id = self._normalize_client_id(client_message_id)
        if execution_backend not in {"local", "hpc"}:
            raise DomainError(422, "Unsupported execution backend")
        if execution_backend == "hpc":
            if project_id is not None or session_id is not None:
                raise DomainError(
                    422,
                    "HPC tasks cannot target a Project Session",
                )
            if not isinstance(hpc_job_spec, HpcJobSpec):
                raise DomainError(422, "HPC job specification is required")
            if hpc_task_type not in {"hpc_slurm", "hpc_dmrg"}:
                raise DomainError(422, "Unsupported HPC task type")
            if hpc_task_type == "hpc_dmrg":
                if (
                    not isinstance(hpc_task_id, UUID)
                    or hpc_approval_context is None
                    or hpc_artifact_event is None
                ):
                    raise DomainError(
                        422,
                        "DMRG task artifacts are incomplete",
                    )
            elif any(
                value is not None
                for value in (
                    hpc_task_id,
                    hpc_approval_context,
                    hpc_artifact_event,
                )
            ):
                raise DomainError(
                    422,
                    "HPC artifact metadata requires hpc_dmrg",
                )
        elif hpc_job_spec is not None:
            raise DomainError(
                422,
                "HPC job specification requires hpc execution backend",
            )
        elif (
            hpc_task_type != _HPC_TASK_TYPE
            or hpc_task_id is not None
            or hpc_approval_context is not None
            or hpc_artifact_event is not None
        ):
            raise DomainError(
                422,
                "HPC task metadata requires hpc execution backend",
            )
        if (project_id is None) != (session_id is None):
            raise DomainError(
                422,
                "project_id and session_id must be provided together",
            )
        if prepared_projectless is not None:
            if project_id is not None or session_id is not None:
                raise DomainError(
                    422,
                    "Prepared Projectless messages cannot include a Project",
                )
            if (
                prepared_projectless.user_id != user.id
                or prepared_projectless.conversation_id != conversation_id
                or prepared_projectless.content != normalized_content
                or prepared_projectless.client_message_id
                != normalized_client_id
                or prepared_projectless.source_inbound_message_id
                != source_inbound_message_id
            ):
                raise DomainError(
                    409,
                    "Prepared Projectless message does not match the request",
                )
        workspace_preflight: _WorkspacePreflight | None = None
        if project_id is None:
            if prepared_projectless is None:
                workspace_preflight = self._preflight_projectless_turn(
                    user,
                    conversation_id,
                    content=normalized_content,
                    client_message_id=normalized_client_id,
                )
            else:
                workspace_preflight = _WorkspacePreflight(
                    workspace_root=prepared_projectless.workspace_root,
                )
        try:
            with transaction(self.db):
                conversation = self._owned_conversation(
                    user,
                    conversation_id,
                    active_only=True,
                    reserve_write=True,
                )

                existing = self.db.scalar(
                    select(ConversationMessage).where(
                        ConversationMessage.conversation_id == conversation.id,
                        ConversationMessage.client_message_id
                        == normalized_client_id,
                    )
                )
                if existing is not None:
                    if (
                        existing.role != "user"
                        or existing.content != normalized_content
                        or existing.source_inbound_message_id
                        != source_inbound_message_id
                    ):
                        raise DomainError(409, "idempotency_conflict")
                    existing_task = (
                        self.db.get(Task, existing.task_id)
                        if existing.task_id is not None
                        else None
                    )
                    if (
                        existing_task is None
                        or existing_task.execution_backend
                        != execution_backend
                        or (
                            execution_backend == "hpc"
                            and existing_task.task_type
                            != hpc_task_type
                        )
                    ):
                        raise DomainError(409, "idempotency_conflict")
                    if execution_backend == "hpc":
                        assert hpc_job_spec is not None
                        existing_job = self.db.scalar(
                            select(HpcJob).where(
                                HpcJob.task_id == existing_task.id
                            )
                        )
                        if (
                            existing_job is None
                            or existing_job.remote_workdir
                            != hpc_job_spec.remote_workdir
                            or existing_job.script_path
                            != hpc_job_spec.script_path
                            or existing_job.stdout_path
                            != hpc_job_spec.stdout_path
                            or existing_job.stderr_path
                            != hpc_job_spec.stderr_path
                        ):
                            raise DomainError(
                                409,
                                "idempotency_conflict",
                            )
                        if hpc_artifact_event is not None:
                            frozen_events = list(
                                self.db.scalars(
                                    select(TaskEvent).where(
                                        TaskEvent.task_id
                                        == existing_task.id,
                                        TaskEvent.event_type
                                        == "hpc.dmrg_artifacts_frozen",
                                    )
                                )
                            )
                            if len(frozen_events) != 1:
                                raise DomainError(
                                    409,
                                    "idempotency_conflict",
                                )
                            existing_metadata = frozen_events[
                                0
                            ].metadata_json
                            if (
                                not isinstance(existing_metadata, dict)
                                or existing_metadata.get(
                                    "artifact_sha256"
                                )
                                != hpc_artifact_event.get(
                                    "artifact_sha256"
                                )
                                or existing_metadata.get("job_name")
                                != hpc_artifact_event.get("job_name")
                            ):
                                raise DomainError(
                                    409,
                                    "idempotency_conflict",
                                )
                    return self._load_turn(
                        conversation_id=conversation.id,
                        user_message=existing,
                        created=False,
                    )

                pending_assistant = self.db.scalar(
                    select(ConversationMessage.id)
                    .where(
                        ConversationMessage.conversation_id
                        == conversation.id,
                        ConversationMessage.role == "assistant",
                        ConversationMessage.status == "pending",
                    )
                    .limit(1)
                )
                active_task = self.db.scalar(
                    select(Task.id)
                    .join(
                        ConversationMessage,
                        ConversationMessage.task_id == Task.id,
                    )
                    .where(
                        ConversationMessage.conversation_id
                        == conversation.id,
                        Task.status.in_(_ACTIVE_TASK_STATUSES),
                    )
                    .limit(1)
                )
                if pending_assistant is not None or active_task is not None:
                    raise DomainError(409, "conversation_busy")

                project: Project | None
                if project_id is not None:
                    project, remote_session = self._resolve_project_session(
                        user,
                        conversation,
                        project_id,
                        session_id,
                    )
                else:
                    if (
                        workspace_preflight is None
                        or workspace_preflight.workspace_root is None
                    ):
                        raise DomainError(503, "workspace_unavailable")
                    remote_session = SessionService(
                        self.db,
                        self.settings,
                    )._create_projectless_with_verified_workspace(
                        user,
                        conversation_id=conversation.id,
                        workspace_root=(
                            workspace_preflight.workspace_root
                        ),
                        title=conversation.title,
                    )
                    if os.path.normcase(
                        os.path.normpath(
                            remote_session.workspace_root or ""
                        )
                    ) != os.path.normcase(
                        os.path.normpath(
                            workspace_preflight.workspace_root
                        )
                    ):
                        raise DomainError(503, "workspace_unavailable")
                    project = None
                last_sequence = (
                    self.db.scalar(
                        select(func.max(ConversationMessage.sequence)).where(
                            ConversationMessage.conversation_id
                            == conversation.id
                        )
                    )
                    or 0
                )
                now = utc_now()
                user_message = ConversationMessage(
                    conversation_id=conversation.id,
                    sequence=last_sequence + 1,
                    role="user",
                    content=normalized_content,
                    status="completed",
                    task_id=None,
                    client_message_id=normalized_client_id,
                    source_inbound_message_id=source_inbound_message_id,
                    created_at=now,
                    updated_at=now,
                )
                self.db.add(user_message)
                self.db.flush()

                if execution_backend == "hpc":
                    assert hpc_job_spec is not None
                    expected_job_name = f"ra-{hpc_task_id.hex[:24]}" if isinstance(hpc_task_id, UUID) else None
                    if (
                        hpc_artifact_event is not None
                        and hpc_artifact_event.get("job_name")
                        != expected_job_name
                    ):
                        raise DomainError(
                            422,
                            "HPC artifact job name mismatch",
                        )
                    task = self.task_service.create_hpc_task(
                        user,
                        task_id=hpc_task_id,
                        project_id=None,
                        session_id=remote_session.id,
                        task_type=hpc_task_type,
                        description=normalized_content,
                        priority=_NATURAL_LANGUAGE_PRIORITY,
                        timeout_seconds=None,
                    )
                    self.db.add(
                        HpcJob(
                            task_id=task.id,
                            job_name=(
                                expected_job_name
                                if expected_job_name is not None
                                else f"ra-{task.id.hex[:24]}"
                            ),
                            remote_workdir=hpc_job_spec.remote_workdir,
                            script_path=hpc_job_spec.script_path,
                            stdout_path=hpc_job_spec.stdout_path,
                            stderr_path=hpc_job_spec.stderr_path,
                        )
                    )
                    self.db.flush()
                else:
                    task = self.task_service.create(
                        user,
                        project_id=(
                            project.id if project is not None else None
                        ),
                        session_id=remote_session.id,
                        agent_type=_NATURAL_LANGUAGE_AGENT_TYPE,
                        task_type=_NATURAL_LANGUAGE_TASK_TYPE,
                        description=normalized_content,
                        priority=_NATURAL_LANGUAGE_PRIORITY,
                        timeout_seconds=NATURAL_LANGUAGE_TIMEOUT_SECONDS,
                    )
                approvals = list(
                    self.db.scalars(
                        select(Approval).where(Approval.task_id == task.id)
                    )
                )
                if len(approvals) != 1:
                    raise DomainError(409, "Task approval could not be created")
                approval = approvals[0]
                if hpc_approval_context is not None:
                    request_details = dict(approval.request_details)
                    request_details["hpc"] = hpc_approval_context
                    approval.request_details = request_details
                    self.db.flush()
                if hpc_artifact_event is not None:
                    append_event(
                        self.db,
                        task,
                        "hpc.dmrg_artifacts_frozen",
                        "DMRG submission artifacts frozen",
                        hpc_artifact_event,
                    )

                user_message.task_id = task.id
                assistant_message = ConversationMessage(
                    conversation_id=conversation.id,
                    sequence=last_sequence + 2,
                    role="assistant",
                    content="",
                    status="pending",
                    task_id=task.id,
                    created_at=now,
                    updated_at=now,
                )
                self.db.add(assistant_message)
                conversation.last_message_at = now
                conversation.updated_at = now
                self.db.flush()
                return ConversationTurnResult(
                    conversation_id=conversation.id,
                    user_message=user_message,
                    assistant_message=assistant_message,
                    task=task,
                    approval=approval,
                    created=True,
                )
        except IntegrityError as exc:
            raise DomainError(
                409,
                "Conversation update conflicted; refresh and retry",
            ) from exc

    def list_messages(
        self,
        user: User,
        conversation_id: UUID,
        *,
        after_sequence: int,
        limit: int,
    ) -> list[ConversationMessage]:
        if after_sequence < 0 or limit < 1 or limit > 200:
            raise DomainError(422, "Invalid message pagination")
        with self.db.no_autoflush:
            conversation = self._owned_conversation(user, conversation_id)
            return list(
                self.db.scalars(
                    select(ConversationMessage)
                    .where(
                        ConversationMessage.conversation_id == conversation.id,
                        ConversationMessage.sequence > after_sequence,
                    )
                    .order_by(ConversationMessage.sequence.asc())
                    .limit(limit)
                )
            )

    def _owned_message(
        self,
        user: User,
        message_id: UUID,
    ) -> ConversationMessage:
        message = self.db.scalar(
            select(ConversationMessage)
            .join(
                Conversation,
                ConversationMessage.conversation_id == Conversation.id,
            )
            .where(
                ConversationMessage.id == message_id,
                Conversation.user_id == user.id,
            )
        )
        if message is None:
            raise DomainError(404, "Conversation message not found")
        return message

    def associate_task(
        self,
        user: User,
        message_id: UUID,
        task_id: UUID,
    ) -> ConversationMessage:
        with transaction(self.db):
            message = self._owned_message(user, message_id)
            task = self.db.scalar(
                select(Task).where(
                    Task.id == task_id,
                    Task.user_id == user.id,
                )
            )
            if task is None:
                raise DomainError(404, "Task not found")
            if message.task_id is not None and message.task_id != task.id:
                raise DomainError(409, "Conversation message is already associated with a task")
            task_session = self.db.get(SessionRecord, task.session_id)
            if (
                task_session is None
                or task_session.conversation_id != message.conversation_id
            ):
                raise DomainError(
                    409,
                    "Task does not belong to the message conversation",
                )
            cross_conversation = self.db.scalar(
                select(ConversationMessage.id)
                .where(
                    ConversationMessage.task_id == task.id,
                    ConversationMessage.conversation_id
                    != message.conversation_id,
                )
                .limit(1)
            )
            if cross_conversation is not None:
                raise DomainError(
                    409,
                    "Task is already associated with another conversation",
                )
            message.task_id = task.id
            self.db.flush()
        return message

    def complete_assistant_message(
        self,
        user: User,
        message_id: UUID,
        content: str,
    ) -> ConversationMessage:
        normalized = content.strip() if isinstance(content, str) else ""
        if not normalized:
            normalized = "最终答案为空。"
        return self._transition_assistant_message(
            user,
            message_id,
            status="completed",
            content=normalized[:ASSISTANT_CONTENT_LIMIT],
            metadata=None,
        )

    def fail_assistant_message(
        self,
        user: User,
        message_id: UUID,
        *,
        error_code: str | None = None,
    ) -> ConversationMessage:
        metadata = {"error_code": error_code} if error_code else None
        return self._transition_assistant_message(
            user,
            message_id,
            status="failed",
            content="任务执行失败。",
            metadata=metadata,
        )

    def cancel_assistant_message(
        self,
        user: User,
        message_id: UUID,
    ) -> ConversationMessage:
        return self._transition_assistant_message(
            user,
            message_id,
            status="cancelled",
            content="任务已取消。",
            metadata={"error_code": "task_cancelled"},
        )

    def _transition_assistant_message(
        self,
        user: User,
        message_id: UUID,
        *,
        status: str,
        content: str,
        metadata: dict | None,
    ) -> ConversationMessage:
        with transaction(self.db):
            message = self._owned_message(user, message_id)
            if message.role != "assistant":
                raise DomainError(409, "Only assistant messages can transition")
            if message.task_id is None:
                raise DomainError(409, "Conversation message has no task")
            if message.status == "pending":
                self.db.execute(
                    update(ConversationMessage)
                    .where(
                        ConversationMessage.id == message.id,
                        ConversationMessage.role == "assistant",
                        ConversationMessage.status == "pending",
                    )
                    .values(
                        status=status,
                        content=content.strip(),
                        metadata_json=metadata,
                        updated_at=utc_now(),
                    )
                )
            self.db.refresh(message)
        return message
