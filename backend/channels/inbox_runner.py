"""Bounded, cancellable runner for WeCom inbound commands."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping
from dataclasses import dataclass
import re
import sqlite3
import threading
import time
from typing import Any
from uuid import UUID

from sqlalchemy.exc import IntegrityError, OperationalError

from backend.channels.chat import (
    CHAT_CLARIFICATION_MESSAGE,
    CHAT_FAILURE_MESSAGES,
    ROUTE_STATE_CHAT,
    ROUTE_STATE_CLARIFY,
    ROUTE_STATE_EXECUTE,
    ROUTE_STATE_EXECUTE_READ,
    ROUTE_STATE_EXECUTE_WRITE,
    ROUTE_STATE_FAILED,
    ROUTE_STATE_PENDING,
    ChatAdapterError,
    ChatModelAdapter,
    ChatRoute,
)
from backend.channels.commands import CommandParseError, parse_command
from backend.channels.conversation_management_intent import (
    parse_conversation_management_intent,
)
from backend.channels.inbound import (
    InboxWorkerSummary,
    InboundRejectedError,
    QueuedInboundCommand,
)
from backend.channels.task_intent import (
    NATURAL_LANGUAGE_TASK_COMMAND,
    PreparedTaskSubmission,
    RejectedTaskSubmission,
    TaskIntentErrorCode,
    TaskIntentInterpreter,
    TaskIntentInterpreterError,
    TaskIntentValidationError,
    TaskSubmissionFailureCode,
    TaskTargetResolutionCode,
    TaskTargetResolver,
    validate_task_intent,
)
from backend.channels.wecom_client import WeComClientHandle
from backend.channels.wecom_inbound import WeComInboundAdapter
from backend.channels.project_management_intent import (
    parse_project_management_intent,
)
from backend.channels.project_target_resolver import (
    ProjectTargetResolutionCode,
    ProjectTargetResolver,
)
from backend.channels.file_operation_intent import (
    parse_file_operation_intent,
)
from backend.services.channel_inbox_service import (
    ChannelInboxService,
    ChannelTaskTemplate,
    InboundProcessingResult,
    InboundRecordResult,
    PersistedRoutingMetadata,
    PreparedChatSubmission,
    PreparedConversationSubmission,
    PreparedConversationManagementSubmission,
    PreparedProjectManagementSubmission,
    PreparedProjectTaskSubmission,
    PreparedUnboundTaskSubmission,
)
from backend.services.project_management_service import ProjectManagementIntent
from backend.services.errors import DomainError
from backend.services.task_service import TaskService
from backend.settings import Settings
from backend.storage.models import User


_FIXED_RESULT_CODE = re.compile(r"[a-z0-9_]{1,80}")
_BUSY_CODES = frozenset({sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED})
_TERMINAL_DUPLICATE_CODES = {
    "completed": "already_completed",
    "failed": "already_failed",
    "rejected": "already_rejected",
}
_TRANSIENT_RECOVERY_BACKOFF = (1.0, 2.0, 4.0, 8.0, 15.0, 30.0)
_DETERMINISTIC_RECOVERY_BACKOFF = (5.0, 30.0, 120.0, 300.0)
_RECOVERY_LIVE_BURST_LIMIT = 4


@dataclass(frozen=True, slots=True)
class _PersistedExecuteRoute:
    binding_id: UUID | None
    conversation_id: UUID | None
    write_requested: bool = False


@dataclass(frozen=True, slots=True, repr=False)
class InboundConnectionToken:
    generation: int

    def __repr__(self) -> str:
        return f"InboundConnectionToken(generation={self.generation})"


@dataclass(frozen=True, slots=True)
class InboundSubmitResult:
    accepted: bool
    code: str


@dataclass(frozen=True, slots=True)
class InboxRunResult:
    outcome: str
    inbound_id: UUID | None
    result_code: str | None
    retryable: bool

    @classmethod
    def from_summary(cls, summary: InboxWorkerSummary) -> "InboxRunResult":
        return cls(
            outcome=summary.outcome,
            inbound_id=summary.inbound_id,
            result_code=summary.result_code,
            retryable=summary.retryable,
        )


@dataclass(frozen=True, slots=True, repr=False)
class _QueuedInboxEntry:
    item: QueuedInboundCommand
    generation: int | None

    def __repr__(self) -> str:
        return (
            "QueuedInboxEntry("
            f"generation={self.generation}, "
            "item=<redacted>)"
        )


@dataclass(slots=True)
class _RecoveryDeferral:
    next_attempt_at: float
    attempts: int
    error_code: str
    requires_review: bool = False


class InboxRunner:
    def __init__(
        self,
        session_factory: Callable[[], Any],
        connector_id: UUID,
        expected_bot_id: str,
        *,
        templates: Mapping[str, ChannelTaskTemplate] | None = None,
        settings: Settings | None = None,
        queue_capacity: int = 100,
        event_sink: Callable[[str], None] | None = None,
        recovery_clock: Callable[[], float] | None = None,
        task_intent_interpreter: TaskIntentInterpreter | None = None,
        chat_adapter: ChatModelAdapter | None = None,
        natural_language_routing_enabled: bool = False,
    ) -> None:
        if (
            isinstance(queue_capacity, bool)
            or not isinstance(queue_capacity, int)
            or not 1 <= queue_capacity <= 10_000
        ):
            raise ValueError("Invalid inbound queue capacity")
        self._connector_id = connector_id
        self._adapter = WeComInboundAdapter(connector_id, expected_bot_id)
        self._session_factory = session_factory
        self._templates = dict(templates) if templates is not None else None
        self._settings = settings
        self._event_sink = event_sink
        self._task_intent_interpreter = task_intent_interpreter
        self._chat_adapter = chat_adapter
        self._natural_language_routing_enabled = (
            natural_language_routing_enabled
        )
        self._recovery_clock = recovery_clock or time.monotonic
        self._state_lock = threading.Lock()
        self._generation = 0
        self._active_token: InboundConnectionToken | None = None
        self._active_handle: WeComClientHandle | None = None
        self._queue: asyncio.Queue[
            _QueuedInboxEntry | QueuedInboundCommand
        ] = asyncio.Queue(maxsize=queue_capacity)
        self._pending_item: QueuedInboundCommand | None = None
        self._pending_generation: int | None = None
        self._inflight_item: QueuedInboundCommand | None = None
        self._inflight_generation: int | None = None
        self._inflight_task: asyncio.Task[InboxWorkerSummary] | None = None
        self._stale_generation_dropped = 0
        self._recovery_deferrals: dict[UUID, _RecoveryDeferral] = {}
        self._recovery_query_next_attempt = 0.0
        self._recovery_query_attempts = 0
        self._recovery_query_error_code: str | None = None
        self._live_since_recovery = 0

    @property
    def stale_generation_dropped_count(self) -> int:
        return self._stale_generation_dropped

    def _emit(self, code: str) -> None:
        if self._event_sink is None:
            return
        try:
            self._event_sink(code)
        except Exception:
            pass

    @staticmethod
    def _handle_is_available(handle: WeComClientHandle | None) -> bool:
        if handle is None:
            return False
        try:
            if bool(handle.closed):
                return False
            return bool(handle.client.is_connected)
        except Exception:
            return False

    def activate_connection(
        self,
        handle: WeComClientHandle,
    ) -> InboundConnectionToken:
        if handle is None or getattr(handle, "client", None) is None:
            raise ValueError("A WeCom client handle is required")
        with self._state_lock:
            if self._inflight_task is not None:
                raise RuntimeError(
                    "Cannot activate a connection while inbox work is in flight"
                )
            self._generation += 1
            token = InboundConnectionToken(self._generation)
            dropped = self._discard_generations_locked(
                {self._generation},
                include_pending=True,
            )
            self._active_token = token
            self._active_handle = handle
        if dropped:
            self._emit("stale_generation_dropped")
        return token

    def invalidate_connection(
        self,
        token: InboundConnectionToken,
        *,
        discard_queued: bool = False,
    ) -> int:
        dropped = 0
        with self._state_lock:
            if self._active_token == token:
                if discard_queued:
                    dropped = self._discard_generations_locked(
                        {token.generation},
                        include_pending=True,
                    )
                self._active_token = None
                self._active_handle = None
        if dropped:
            self._emit("stale_generation_dropped")
        return dropped

    def _discard_generations_locked(
        self,
        kept_generations: set[int],
        *,
        include_pending: bool,
    ) -> int:
        dropped = 0
        retained: list[_QueuedInboundEntry | QueuedInboundCommand] = []
        while not self._queue.empty():
            entry = self._queue.get_nowait()
            generation = (
                entry.generation
                if isinstance(entry, _QueuedInboxEntry)
                else None
            )
            if (
                generation is not None
                and generation not in kept_generations
            ):
                dropped += 1
                continue
            retained.append(entry)
        for entry in retained:
            self._queue.put_nowait(entry)
        if (
            include_pending
            and self._pending_item is not None
            and self._pending_generation is not None
            and self._pending_generation not in kept_generations
        ):
            self._pending_item = None
            self._pending_generation = None
            dropped += 1
        self._stale_generation_dropped += dropped
        return dropped

    def _connection_state(
        self,
        token: InboundConnectionToken,
        *,
        require_connected: bool = True,
    ) -> str | None:
        with self._state_lock:
            if (
                self._active_token != token
                or self._active_handle is None
            ):
                return "stale_connection"
            handle = self._active_handle
        if require_connected and not self._handle_is_available(handle):
            return "connection_unavailable"
        return None

    def _submit_rejected(self, code: str) -> InboundSubmitResult:
        self._emit(code)
        return InboundSubmitResult(accepted=False, code=code)

    def submit_frame(
        self,
        token: InboundConnectionToken,
        frame: object,
    ) -> InboundSubmitResult:
        return self._submit_frame(
            token,
            frame,
            require_connected=True,
        )

    def submit_staged_frame(
        self,
        token: InboundConnectionToken,
        frame: object,
    ) -> InboundSubmitResult:
        return self._submit_frame(
            token,
            frame,
            require_connected=False,
        )

    def _submit_frame(
        self,
        token: InboundConnectionToken,
        frame: object,
        *,
        require_connected: bool,
    ) -> InboundSubmitResult:
        try:
            connection_failure = self._connection_state(
                token,
                require_connected=require_connected,
            )
            if connection_failure is not None:
                return self._submit_rejected(connection_failure)

            message = self._adapter.parse_text_frame(frame)
            try:
                normalized = parse_command(message.text)
            except CommandParseError:
                if (
                    message.text.lstrip().startswith("/")
                    or not message.text.strip()
                ):
                    return self._submit_rejected("invalid_command")
                normalized = {
                    "name": NATURAL_LANGUAGE_TASK_COMMAND,
                    "version": 1,
                    "text": message.text,
                }

            item = QueuedInboundCommand(
                connector_id=message.connector_id,
                platform_message_id=message.platform_message_id,
                platform_user_id=message.platform_user_id,
                normalized_command=normalized,
            )

            accepted = False
            with self._state_lock:
                if self._active_token != token:
                    code = "stale_connection"
                elif (
                    require_connected
                    and not self._handle_is_available(self._active_handle)
                ):
                    code = "connection_unavailable"
                elif self._queue.full():
                    code = "queue_full"
                else:
                    try:
                        self._queue.put_nowait(
                            _QueuedInboxEntry(
                                item=item,
                                generation=token.generation,
                            )
                        )
                    except asyncio.QueueFull:
                        code = "queue_full"
                    else:
                        accepted = True
            if accepted:
                self._emit("accepted")
                return InboundSubmitResult(accepted=True, code="accepted")
            return self._submit_rejected(code)
        except InboundRejectedError as error:
            return self._submit_rejected(error.error_code)
        except Exception:
            return self._submit_rejected("invalid_frame")

    def _new_inbox_service(self, db: Any) -> ChannelInboxService:
        return ChannelInboxService(
            db,
            task_service=TaskService(db, self._settings),
            templates=self._templates,
            settings=self._settings,
        )

    def _record_inbound(
        self,
        item: QueuedInboundCommand,
    ) -> InboundRecordResult:
        with self._session_factory() as db:
            return self._new_inbox_service(db).record_inbound(
                connector_id=item.connector_id,
                platform_user_id=item.platform_user_id,
                platform_message_id=item.platform_message_id,
                normalized_command=item.normalized_command,
            )

    def _process_task_creation(
        self,
        connector_id: UUID,
        inbound_id: UUID,
        *,
        prepared_submission: (
            PreparedTaskSubmission
            | PreparedUnboundTaskSubmission
            | PreparedProjectTaskSubmission
            | PreparedConversationSubmission
            | RejectedTaskSubmission
            | None
        ) = None,
    ) -> InboundProcessingResult:
        with self._session_factory() as db:
            service = self._new_inbox_service(db)
            if isinstance(
                prepared_submission,
                PreparedConversationSubmission,
            ):
                return service.process_task_creation(
                    connector_id,
                    inbound_id,
                    prepared_conversation_submission=prepared_submission,
                )
            if isinstance(
                prepared_submission,
                PreparedUnboundTaskSubmission,
            ):
                return service.process_task_creation(
                    connector_id,
                    inbound_id,
                    prepared_unbound_submission=prepared_submission,
                )
            if isinstance(
                prepared_submission,
                PreparedProjectTaskSubmission,
            ):
                return service.process_task_creation(
                    connector_id,
                    inbound_id,
                    prepared_project_task_submission=prepared_submission,
                )
            if isinstance(
                prepared_submission,
                PreparedProjectManagementSubmission,
            ):
                return service.process_task_creation(
                    connector_id,
                    inbound_id,
                    prepared_project_management_submission=prepared_submission,
                )
            if isinstance(
                prepared_submission,
                PreparedConversationManagementSubmission,
            ):
                return service.process_task_creation(
                    connector_id,
                    inbound_id,
                    prepared_management_submission=prepared_submission,
                )
            if prepared_submission is None:
                return service.process_task_creation(
                    connector_id,
                    inbound_id,
                )
            return service.process_task_creation(
                connector_id,
                inbound_id,
                prepared_submission=prepared_submission,
            )

    def _process_chat_submission(
        self,
        connector_id: UUID,
        inbound_id: UUID,
        prepared: PreparedChatSubmission,
    ) -> InboundProcessingResult:
        with self._session_factory() as db:
            started = (
                self._new_inbox_service(db)
                .begin_chat_submission(
                    connector_id,
                    inbound_id,
                    prepared,
                )
            )
        if started.outcome == "not_claimed":
            return InboundProcessingResult(
                outcome="not_claimed",
                inbound_id=inbound_id,
            )
        if started.outcome == "rejected":
            return InboundProcessingResult(
                outcome="rejected",
                inbound_id=inbound_id,
                result_code=started.result_code,
            )
        if started.content is None:
            raise RuntimeError("Started chat turn is missing user content")

        if prepared.route is ChatRoute.CLARIFY:
            with self._session_factory() as db:
                self._new_inbox_service(db).store_chat_success(
                    connector_id,
                    inbound_id,
                    content=CHAT_CLARIFICATION_MESSAGE,
                    result_code="chat_clarified",
                )
        else:
            adapter = self._chat_adapter
            if adapter is None:
                error_code = "chat_unavailable"
                failure_text = CHAT_FAILURE_MESSAGES[error_code]
                with self._session_factory() as db:
                    self._new_inbox_service(db).store_chat_failure(
                        connector_id,
                        inbound_id,
                        content=failure_text,
                        result_code=error_code,
                        error_code=error_code,
                    )
            else:
                try:
                    answer = adapter.respond(
                        text=started.content,
                        history_text=started.history_text,
                    )
                except ChatAdapterError as error:
                    error_code = error.code.value
                    failure_text = CHAT_FAILURE_MESSAGES.get(
                        error_code,
                        CHAT_FAILURE_MESSAGES["chat_unavailable"],
                    )
                    with self._session_factory() as db:
                        self._new_inbox_service(db).store_chat_failure(
                            connector_id,
                            inbound_id,
                            content=failure_text,
                            result_code=error_code,
                            error_code=error_code,
                        )
                except Exception:
                    error_code = "chat_unavailable"
                    failure_text = CHAT_FAILURE_MESSAGES[error_code]
                    with self._session_factory() as db:
                        self._new_inbox_service(db).store_chat_failure(
                            connector_id,
                            inbound_id,
                            content=failure_text,
                            result_code=error_code,
                            error_code=error_code,
                        )
                else:
                    with self._session_factory() as db:
                        self._new_inbox_service(db).store_chat_success(
                            connector_id,
                            inbound_id,
                            content=answer,
                            result_code="chat_responded",
                        )

        with self._session_factory() as db:
            return (
                self._new_inbox_service(db)
                .finalize_chat_inbound(
                    connector_id,
                    inbound_id,
                )
            )

    def _prepare_task_submission(
        self,
        connector_id: UUID,
        inbound_id: UUID,
        *,
        known_command: Mapping[str, Any] | None = None,
    ) -> (
        PreparedTaskSubmission
        | PreparedConversationSubmission
        | PreparedConversationManagementSubmission
        | PreparedChatSubmission
        | PreparedUnboundTaskSubmission
        | PreparedProjectManagementSubmission
        | PreparedProjectTaskSubmission
        | RejectedTaskSubmission
        | None
    ):
        if (
            known_command is not None
            and known_command.get("name") != NATURAL_LANGUAGE_TASK_COMMAND
        ):
            return None
        with self._session_factory() as db:
            request = self._new_inbox_service(db).load_task_preparation_request(
                connector_id,
                inbound_id,
            )
        if request is None or request.command_name != NATURAL_LANGUAGE_TASK_COMMAND:
            return None
        if request.user_id is None:
            return RejectedTaskSubmission(
                TaskSubmissionFailureCode.INBOUND_UNAUTHORIZED
            )
        conversation_management_intent = parse_conversation_management_intent(
            request.text
        )
        project_management_intent = parse_project_management_intent(
            request.text
        )
        if (
            conversation_management_intent is not None
            and project_management_intent is not None
        ):
            return PreparedProjectManagementSubmission(
                ProjectManagementIntent(
                    action="clarify",
                    clarification=(
                        "这条消息同时包含 Project 和聊天管理操作。"
                        "请一次只指定一个动作。"
                    ),
                )
            )
        if project_management_intent is not None:
            return PreparedProjectManagementSubmission(
                project_management_intent
            )
        if conversation_management_intent is not None:
            return PreparedConversationManagementSubmission(
                conversation_management_intent
            )
        if self._natural_language_routing_enabled:
            routed = self._route_natural_language_submission(
                connector_id,
                inbound_id,
                routing_state=request.routing_state,
                routing=request.routing,
            )
            if isinstance(routed, _PersistedExecuteRoute):
                if (
                    routed.binding_id is not None
                    or routed.conversation_id is not None
                ):
                    with self._session_factory() as db:
                        target_valid = (
                            self._new_inbox_service(db)
                            .validate_execute_conversation_target(
                                connector_id,
                                inbound_id,
                                expected_binding_id=routed.binding_id,
                                expected_conversation_id=routed.conversation_id,
                            )
                        )
                    if not target_valid:
                        return RejectedTaskSubmission(
                            TaskSubmissionFailureCode.CHAT_TARGET_UNAVAILABLE
                        )
                resolved = self._resolve_project_task(
                    request,
                    prompt=request.text,
                    write_requested=routed.write_requested,
                )
                if (
                    isinstance(
                        resolved,
                        PreparedProjectTaskSubmission,
                    )
                    and routed.write_requested
                ):
                    operations = parse_file_operation_intent(
                        request.text
                    )
                    if operations is None:
                        with self._session_factory() as db:
                            changed = (
                                self._new_inbox_service(db)
                                .set_natural_language_route_state(
                                    connector_id,
                                    inbound_id,
                                    expected_state=(
                                        ROUTE_STATE_EXECUTE_WRITE
                                    ),
                                    new_state=ROUTE_STATE_CLARIFY,
                                )
                            )
                        if not changed:
                            return RejectedTaskSubmission(
                                TaskSubmissionFailureCode.CHAT_ROUTE_UNAVAILABLE
                            )
                        return self._continue_routed_submission(
                            connector_id,
                            inbound_id,
                            ChatRoute.CLARIFY,
                            binding_id=routed.binding_id,
                            conversation_id=routed.conversation_id,
                        )
                    return PreparedProjectTaskSubmission(
                        connector_id=resolved.connector_id,
                        inbound_id=resolved.inbound_id,
                        identity_id=resolved.identity_id,
                        project_id=resolved.project_id,
                        prompt=resolved.prompt,
                        write_requested=True,
                        file_operations=operations,
                    )
                return resolved
            if routed is not None:
                return routed
        else:
            with self._session_factory() as db:
                conversation_submission = (
                    self._new_inbox_service(db)
                    .prepare_conversation_submission(
                        connector_id,
                        inbound_id,
                    )
                )
            if conversation_submission is not None:
                return conversation_submission
        interpreter = self._task_intent_interpreter
        if interpreter is None:
            return RejectedTaskSubmission(
                TaskSubmissionFailureCode.TASK_INTENT_UNAVAILABLE
            )
        if not isinstance(request.text, str):
            return RejectedTaskSubmission(
                TaskSubmissionFailureCode.INVALID_TASK_INTENT
            )
        try:
            interpreted = interpreter.interpret(request.text)
        except TaskIntentInterpreterError as error:
            if error.code is TaskIntentErrorCode.INTERPRETER_TIMEOUT:
                return RejectedTaskSubmission(
                    TaskSubmissionFailureCode.TASK_INTENT_TIMEOUT
                )
            return RejectedTaskSubmission(
                TaskSubmissionFailureCode.TASK_INTENT_UNAVAILABLE
            )
        except (TaskIntentValidationError, ValueError):
            return RejectedTaskSubmission(
                TaskSubmissionFailureCode.INVALID_TASK_INTENT
            )
        except Exception:
            return RejectedTaskSubmission(
                TaskSubmissionFailureCode.TASK_INTENT_UNAVAILABLE
            )
        try:
            intent = validate_task_intent(interpreted)
        except TaskIntentValidationError:
            return RejectedTaskSubmission(
                TaskSubmissionFailureCode.INVALID_TASK_INTENT
            )
        if self._settings is None:
            return RejectedTaskSubmission(
                TaskSubmissionFailureCode.TASK_INTENT_UNAVAILABLE
            )
        with self._session_factory() as db:
            user = db.get(User, request.user_id)
            if user is None or user.status != "active":
                return RejectedTaskSubmission(
                    TaskSubmissionFailureCode.INBOUND_UNAUTHORIZED
                )
            resolution = TaskTargetResolver(db, self._settings).resolve(
                user,
                intent,
            )
        if resolution.resolved:
            assert resolution.project_id is not None
            assert resolution.session_id is not None
            return PreparedTaskSubmission(
                prompt=intent.prompt,
                project_id=resolution.project_id,
                session_id=resolution.session_id,
            )
        failure = {
            TaskTargetResolutionCode.PROJECT_NOT_FOUND: (
                TaskSubmissionFailureCode.PROJECT_NOT_FOUND
            ),
            TaskTargetResolutionCode.PROJECT_AMBIGUOUS: (
                TaskSubmissionFailureCode.PROJECT_AMBIGUOUS
            ),
            TaskTargetResolutionCode.SESSION_NOT_FOUND: (
                TaskSubmissionFailureCode.SESSION_NOT_FOUND
            ),
            TaskTargetResolutionCode.SESSION_AMBIGUOUS: (
                TaskSubmissionFailureCode.SESSION_AMBIGUOUS
            ),
            TaskTargetResolutionCode.SESSION_PROJECT_MISMATCH: (
                TaskSubmissionFailureCode.SESSION_PROJECT_MISMATCH
            ),
            TaskTargetResolutionCode.OWNER_MISMATCH: (
                TaskSubmissionFailureCode.TASK_TARGET_UNAVAILABLE
            ),
        }.get(
            resolution.outcome,
            TaskSubmissionFailureCode.INVALID_TASK_INTENT,
        )
        return RejectedTaskSubmission(failure)

    def _resolve_project_task(
        self,
        request: Any,
        *,
        prompt: str,
        write_requested: bool = False,
    ):
        if self._settings is None or request.identity_id is None:
            return RejectedTaskSubmission(
                TaskSubmissionFailureCode.TASK_TARGET_UNAVAILABLE
            )
        with self._session_factory() as db:
            user = db.get(User, request.user_id)
            if user is None or user.status != "active":
                return RejectedTaskSubmission(
                    TaskSubmissionFailureCode.INBOUND_UNAUTHORIZED
                )
            resolution = ProjectTargetResolver(
                db,
                self._settings,
            ).resolve(
                user,
                original_text=request.text,
                selected_project_id=request.selected_project_id,
            )
            if not resolution.resolved:
                return self._rejected_project_resolution(resolution.code)
            assert resolution.project_id is not None
            return PreparedProjectTaskSubmission(
                connector_id=request.connector_id,
                inbound_id=request.inbound_id,
                identity_id=request.identity_id,
                project_id=resolution.project_id,
                prompt=prompt,
                write_requested=write_requested,
            )

    @staticmethod
    def _rejected_project_resolution(
        code: ProjectTargetResolutionCode,
    ) -> RejectedTaskSubmission:
        failure = {
            ProjectTargetResolutionCode.REQUIRED: (
                TaskSubmissionFailureCode.PROJECT_REQUIRED
            ),
            ProjectTargetResolutionCode.NOT_FOUND: (
                TaskSubmissionFailureCode.PROJECT_NOT_FOUND
            ),
            ProjectTargetResolutionCode.AMBIGUOUS: (
                TaskSubmissionFailureCode.PROJECT_AMBIGUOUS
            ),
            ProjectTargetResolutionCode.INACTIVE: (
                TaskSubmissionFailureCode.PROJECT_INACTIVE
            ),
        }.get(
            code,
            TaskSubmissionFailureCode.TASK_TARGET_UNAVAILABLE,
        )
        return RejectedTaskSubmission(failure)

    def _route_natural_language_submission(
        self,
        connector_id: UUID,
        inbound_id: UUID,
        *,
        routing_state: str | None,
        routing: PersistedRoutingMetadata,
    ) -> (
        PreparedChatSubmission
        | PreparedConversationSubmission
        | _PersistedExecuteRoute
        | RejectedTaskSubmission
        | None
    ):
        if routing_state in {
            ROUTE_STATE_PENDING,
            ROUTE_STATE_FAILED,
        }:
            return RejectedTaskSubmission(
                TaskSubmissionFailureCode.CHAT_ROUTE_UNAVAILABLE
            )
        route_by_state = {
            ROUTE_STATE_CHAT: ChatRoute.CHAT,
            ROUTE_STATE_EXECUTE: ChatRoute.EXECUTE_READ,
            ROUTE_STATE_EXECUTE_READ: ChatRoute.EXECUTE_READ,
            ROUTE_STATE_EXECUTE_WRITE: ChatRoute.EXECUTE_WRITE,
            ROUTE_STATE_CLARIFY: ChatRoute.CLARIFY,
        }
        if routing_state is None and routing.present:
            return RejectedTaskSubmission(
                TaskSubmissionFailureCode.CHAT_ROUTE_UNAVAILABLE
            )
        if routing_state is not None:
            route = route_by_state.get(routing_state)
            if route is None:
                return RejectedTaskSubmission(
                    TaskSubmissionFailureCode.CHAT_ROUTE_UNAVAILABLE
                )
            if (
                not routing.present
                or not routing.valid
                or routing.state != routing_state
            ):
                return RejectedTaskSubmission(
                    TaskSubmissionFailureCode.CHAT_TARGET_UNAVAILABLE
                )
            return self._continue_routed_submission(
                connector_id,
                inbound_id,
                route,
                binding_id=routing.binding_id,
                conversation_id=routing.conversation_id,
            )

        adapter = self._chat_adapter
        if adapter is None:
            return RejectedTaskSubmission(
                TaskSubmissionFailureCode.CHAT_DISABLED
            )
        try:
            with self._session_factory() as db:
                context = (
                    self._new_inbox_service(db)
                    .load_natural_language_route_context(
                        connector_id,
                        inbound_id,
                    )
                )
        except DomainError:
            return RejectedTaskSubmission(
                TaskSubmissionFailureCode.CHAT_ROUTE_UNAVAILABLE
            )
        if context is None:
            return RejectedTaskSubmission(
                TaskSubmissionFailureCode.INBOUND_UNAUTHORIZED
            )
        with self._session_factory() as db:
            claimed = (
                self._new_inbox_service(db)
                .claim_natural_language_route(
                    connector_id,
                    inbound_id,
                    pending_state=ROUTE_STATE_PENDING,
                    binding_id=context.binding_id,
                    conversation_id=context.conversation_id,
                )
            )
        if not claimed:
            return RejectedTaskSubmission(
                TaskSubmissionFailureCode.CHAT_ROUTE_UNAVAILABLE
            )
        try:
            route = adapter.classify(
                text=context.text,
                history_text=context.history_text,
            )
        except Exception:
            self._store_failed_route(connector_id, inbound_id)
            return RejectedTaskSubmission(
                TaskSubmissionFailureCode.CHAT_ROUTE_UNAVAILABLE
            )
        if route not in {
            ChatRoute.CHAT,
            ChatRoute.EXECUTE,
            ChatRoute.EXECUTE_READ,
            ChatRoute.EXECUTE_WRITE,
            ChatRoute.CLARIFY,
        }:
            self._store_failed_route(connector_id, inbound_id)
            return RejectedTaskSubmission(
                TaskSubmissionFailureCode.CHAT_ROUTE_UNAVAILABLE
            )
        route_state = {
            ChatRoute.CHAT: ROUTE_STATE_CHAT,
            ChatRoute.EXECUTE: ROUTE_STATE_EXECUTE_READ,
            ChatRoute.EXECUTE_READ: ROUTE_STATE_EXECUTE_READ,
            ChatRoute.EXECUTE_WRITE: ROUTE_STATE_EXECUTE_WRITE,
            ChatRoute.CLARIFY: ROUTE_STATE_CLARIFY,
        }[route]
        with self._session_factory() as db:
            stored = (
                self._new_inbox_service(db)
                .set_natural_language_route_state(
                    connector_id,
                    inbound_id,
                    expected_state=ROUTE_STATE_PENDING,
                    new_state=route_state,
                )
            )
        if not stored:
            return RejectedTaskSubmission(
                TaskSubmissionFailureCode.CHAT_ROUTE_UNAVAILABLE
            )
        return self._continue_routed_submission(
            connector_id,
            inbound_id,
            route,
            binding_id=context.binding_id,
            conversation_id=context.conversation_id,
        )

    def _store_failed_route(
        self,
        connector_id: UUID,
        inbound_id: UUID,
    ) -> None:
        with self._session_factory() as db:
            self._new_inbox_service(
                db
            ).set_natural_language_route_state(
                connector_id,
                inbound_id,
                expected_state=ROUTE_STATE_PENDING,
                new_state=ROUTE_STATE_FAILED,
            )

    def _continue_routed_submission(
        self,
        connector_id: UUID,
        inbound_id: UUID,
        route: ChatRoute,
        *,
        binding_id: UUID | None,
        conversation_id: UUID | None,
    ) -> (
        PreparedChatSubmission
        | PreparedConversationSubmission
        | _PersistedExecuteRoute
        | RejectedTaskSubmission
        | None
    ):
        if route in {
            ChatRoute.EXECUTE,
            ChatRoute.EXECUTE_READ,
            ChatRoute.EXECUTE_WRITE,
        }:
            write_requested = route is ChatRoute.EXECUTE_WRITE
            if binding_id is None and conversation_id is None:
                return _PersistedExecuteRoute(
                    None,
                    None,
                    write_requested=write_requested,
                )
            if binding_id is None or conversation_id is None:
                return RejectedTaskSubmission(
                    TaskSubmissionFailureCode.CHAT_TARGET_UNAVAILABLE
                )
            return _PersistedExecuteRoute(
                binding_id,
                conversation_id,
                write_requested=write_requested,
            )
        if route not in {ChatRoute.CHAT, ChatRoute.CLARIFY}:
            return RejectedTaskSubmission(
                TaskSubmissionFailureCode.CHAT_ROUTE_UNAVAILABLE
            )
        if binding_id is None and conversation_id is None:
            return RejectedTaskSubmission(
                TaskSubmissionFailureCode.CHAT_CONVERSATION_REQUIRED
            )
        if binding_id is None or conversation_id is None:
            return RejectedTaskSubmission(
                TaskSubmissionFailureCode.CHAT_TARGET_UNAVAILABLE
            )
        if route is ChatRoute.CHAT and self._chat_adapter is None:
            return RejectedTaskSubmission(
                TaskSubmissionFailureCode.CHAT_DISABLED
            )
        try:
            with self._session_factory() as db:
                prepared = (
                    self._new_inbox_service(db)
                    .prepare_chat_submission(
                        connector_id,
                        inbound_id,
                        route=route,
                        expected_binding_id=binding_id,
                        expected_conversation_id=conversation_id,
                    )
                )
        except DomainError:
            return RejectedTaskSubmission(
                TaskSubmissionFailureCode.CHAT_TARGET_UNAVAILABLE
            )
        if prepared is None:
            return RejectedTaskSubmission(
                TaskSubmissionFailureCode.CHAT_TARGET_UNAVAILABLE
            )
        return prepared

    def _active_recovery_deferrals(self, now: float) -> frozenset[UUID]:
        return frozenset(
            inbound_id
            for inbound_id, state in self._recovery_deferrals.items()
            if state.next_attempt_at > now
        )

    def _defer_recovery(
        self,
        inbound_id: UUID,
        error: BaseException,
        *,
        now: float,
    ) -> InboxWorkerSummary:
        previous = self._recovery_deferrals.get(inbound_id)
        attempts = 1 if previous is None else previous.attempts + 1
        busy = self._is_sqlite_busy(error)
        transient = busy or isinstance(
            error,
            (
                OperationalError,
                sqlite3.OperationalError,
                OSError,
                TimeoutError,
            ),
        )
        deterministic = isinstance(
            error,
            (DomainError, IntegrityError, ValueError, TypeError, KeyError),
        )
        if transient:
            delay = _TRANSIENT_RECOVERY_BACKOFF[
                min(attempts - 1, len(_TRANSIENT_RECOVERY_BACKOFF) - 1)
            ]
            error_code = "database_busy" if busy else "recovery_retryable"
            requires_review = False
        elif deterministic:
            review_threshold = len(_DETERMINISTIC_RECOVERY_BACKOFF)
            requires_review = attempts >= review_threshold
            delay = _DETERMINISTIC_RECOVERY_BACKOFF[
                min(attempts - 1, review_threshold - 1)
            ]
            error_code = (
                "recovery_requires_review"
                if requires_review
                else "recovery_deferred"
            )
        else:
            requires_review = True
            delay = float("inf")
            error_code = "recovery_requires_review"
        self._recovery_deferrals[inbound_id] = _RecoveryDeferral(
            next_attempt_at=(
                float("inf") if requires_review and not transient else now + delay
            ),
            attempts=attempts,
            error_code=error_code,
            requires_review=requires_review,
        )
        return InboxWorkerSummary(
            outcome="deferred",
            inbound_id=inbound_id,
            result_code=error_code,
            retryable=not requires_review or transient,
        )

    def _defer_recovery_lookup(
        self,
        error: BaseException,
        *,
        now: float,
    ) -> InboxWorkerSummary:
        self._recovery_query_attempts += 1
        busy = self._is_sqlite_busy(error)
        transient = busy or isinstance(
            error,
            (
                OperationalError,
                sqlite3.OperationalError,
                OSError,
                TimeoutError,
            ),
        )
        if transient:
            delay = _TRANSIENT_RECOVERY_BACKOFF[
                min(
                    self._recovery_query_attempts - 1,
                    len(_TRANSIENT_RECOVERY_BACKOFF) - 1,
                )
            ]
            error_code = "database_busy" if busy else "recovery_retryable"
        else:
            delay = float("inf")
            error_code = "recovery_requires_review"
        self._recovery_query_next_attempt = (
            float("inf") if delay == float("inf") else now + delay
        )
        self._recovery_query_error_code = error_code
        return InboxWorkerSummary(
            outcome="deferred",
            inbound_id=None,
            result_code=error_code,
            retryable=delay != float("inf"),
        )

    def _recover_next_persisted(self) -> InboxWorkerSummary:
        now = self._recovery_clock()
        if now < self._recovery_query_next_attempt:
            return InboxWorkerSummary(
                outcome="deferred",
                inbound_id=None,
                result_code=self._recovery_query_error_code,
                retryable=(
                    self._recovery_query_error_code
                    != "recovery_requires_review"
                ),
            )
        try:
            with self._session_factory() as db:
                service = self._new_inbox_service(db)
                deferred = self._active_recovery_deferrals(now)
                chat_inbound_id = (
                    service.next_recoverable_chat_inbound_id(
                        self._connector_id,
                        excluded_ids=deferred,
                    )
                )
                if chat_inbound_id is not None:
                    inbound_id = chat_inbound_id
                    recovering_chat = True
                else:
                    inbound_id = service.next_recoverable_inbound_id(
                        self._connector_id,
                        excluded_ids=deferred,
                    )
                    recovering_chat = False
        except Exception as error:
            return self._defer_recovery_lookup(error, now=now)
        self._recovery_query_attempts = 0
        self._recovery_query_next_attempt = 0.0
        self._recovery_query_error_code = None
        if inbound_id is None:
            return InboxWorkerSummary(
                outcome="empty",
                inbound_id=None,
                result_code=None,
                retryable=False,
            )

        try:
            if recovering_chat:
                with self._session_factory() as db:
                    processed = (
                        self._new_inbox_service(db).recover_chat_inbound(
                            self._connector_id,
                            inbound_id,
                        )
                    )
            else:
                prepared = self._prepare_task_submission(
                    self._connector_id,
                    inbound_id,
                )
                if isinstance(prepared, PreparedChatSubmission):
                    processed = self._process_chat_submission(
                        self._connector_id,
                        inbound_id,
                        prepared,
                    )
                elif prepared is None:
                    processed = self._process_task_creation(
                        self._connector_id,
                        inbound_id,
                    )
                else:
                    processed = self._process_task_creation(
                        self._connector_id,
                        inbound_id,
                        prepared_submission=prepared,
                    )
        except Exception as error:
            return self._defer_recovery(
                inbound_id,
                error,
                now=self._recovery_clock(),
            )

        self._recovery_deferrals.pop(inbound_id, None)
        if processed.outcome == "not_claimed":
            return InboxWorkerSummary(
                outcome="not_claimed",
                inbound_id=inbound_id,
                result_code="not_claimed",
                retryable=False,
            )
        if processed.outcome in {"completed", "rejected", "failed"}:
            return InboxWorkerSummary(
                outcome=processed.outcome,
                inbound_id=inbound_id,
                result_code=self._safe_result_code(processed.result_code),
                retryable=False,
            )
        return self._defer_recovery(
            inbound_id,
            RuntimeError("unknown recovery outcome"),
            now=self._recovery_clock(),
        )

    async def _run_persisted_recovery(self) -> InboxWorkerSummary:
        try:
            return await asyncio.to_thread(self._recover_next_persisted)
        except asyncio.CancelledError:
            raise
        except Exception:
            return InboxWorkerSummary(
                outcome="deferred",
                inbound_id=None,
                result_code="recovery_worker_unavailable",
                retryable=True,
            )

    async def recover_persisted_once(self) -> InboxRunResult:
        """Run one persisted recovery step before live transport work."""
        task = self._inflight_task
        if task is None:
            task = asyncio.create_task(self._run_persisted_recovery())
            self._inflight_task = task
        summary = await self._await_inflight(task)
        return InboxRunResult.from_summary(summary)

    @staticmethod
    def _is_sqlite_busy(error: BaseException) -> bool:
        seen: set[int] = set()
        current: BaseException | None = error
        while current is not None and id(current) not in seen:
            seen.add(id(current))
            candidates = [current]
            original = getattr(current, "orig", None)
            if isinstance(original, BaseException):
                candidates.append(original)
            for candidate in candidates:
                code = getattr(candidate, "sqlite_errorcode", None)
                if isinstance(code, int) and (code & 0xFF) in _BUSY_CODES:
                    return True
            current = current.__cause__
        return False

    @staticmethod
    def _safe_result_code(value: object) -> str:
        if isinstance(value, str) and _FIXED_RESULT_CODE.fullmatch(value):
            return value
        return "unknown_result"

    def _record_error_summary(
        self,
        error: BaseException,
    ) -> InboxWorkerSummary:
        if self._is_sqlite_busy(error):
            return InboxWorkerSummary(
                outcome="retryable",
                inbound_id=None,
                result_code="database_busy",
                retryable=True,
            )
        if isinstance(error, DomainError):
            if error.status_code == 403:
                code = "inbound_unauthorized"
            elif error.status_code == 404:
                code = "connector_unavailable"
            elif error.detail == "message_identifier_conflict":
                code = "message_identifier_conflict"
            elif error.status_code == 422:
                code = "invalid_command"
            else:
                code = "inbound_conflict"
            return InboxWorkerSummary(
                outcome="rejected",
                inbound_id=None,
                result_code=code,
                retryable=False,
            )
        return InboxWorkerSummary(
            outcome="internal_error",
            inbound_id=None,
            result_code="internal_error",
            retryable=False,
        )

    def _process_error_summary(
        self,
        error: BaseException,
        inbound_id: UUID,
    ) -> InboxWorkerSummary:
        if self._is_sqlite_busy(error):
            code = "database_busy"
            return InboxWorkerSummary(
                outcome="retryable",
                inbound_id=inbound_id,
                result_code=code,
                retryable=True,
            )
        return InboxWorkerSummary(
            outcome="internal_error",
            inbound_id=inbound_id,
            result_code="internal_error",
            retryable=False,
        )

    def _process_item(self, item: QueuedInboundCommand) -> InboxWorkerSummary:
        try:
            recorded = self._record_inbound(item)
        except Exception as error:
            return self._record_error_summary(error)

        if recorded.outcome == "duplicate":
            if (
                recorded.command_status == "processing"
                or (
                    recorded.command_status == "received"
                    and recorded.result_code == ROUTE_STATE_PENDING
                )
            ):
                return InboxWorkerSummary(
                    outcome="duplicate_in_progress",
                    inbound_id=recorded.inbound_id,
                    result_code="processing",
                    retryable=False,
                )
            terminal_code = _TERMINAL_DUPLICATE_CODES.get(
                recorded.command_status
            )
            if terminal_code is not None:
                return InboxWorkerSummary(
                    outcome="duplicate_terminal",
                    inbound_id=recorded.inbound_id,
                    result_code=terminal_code,
                    retryable=False,
                )
            if recorded.command_status != "received":
                return InboxWorkerSummary(
                    outcome="internal_error",
                    inbound_id=recorded.inbound_id,
                    result_code="unknown_inbound_status",
                    retryable=False,
                )

        try:
            prepared = self._prepare_task_submission(
                item.connector_id,
                recorded.inbound_id,
                known_command=item.normalized_command,
            )
        except Exception as error:
            return self._process_error_summary(error, recorded.inbound_id)

        try:
            if isinstance(prepared, PreparedChatSubmission):
                processed = self._process_chat_submission(
                    item.connector_id,
                    recorded.inbound_id,
                    prepared,
                )
            elif prepared is None:
                processed = self._process_task_creation(
                    item.connector_id,
                    recorded.inbound_id,
                )
            else:
                processed = self._process_task_creation(
                    item.connector_id,
                    recorded.inbound_id,
                    prepared_submission=prepared,
                )
        except Exception as error:
            return self._process_error_summary(error, recorded.inbound_id)

        if processed.outcome == "not_claimed":
            return InboxWorkerSummary(
                outcome="duplicate_in_progress",
                inbound_id=recorded.inbound_id,
                result_code="not_claimed",
                retryable=False,
            )
        if processed.outcome in {"completed", "rejected", "failed"}:
            return InboxWorkerSummary(
                outcome=processed.outcome,
                inbound_id=recorded.inbound_id,
                result_code=self._safe_result_code(processed.result_code),
                retryable=False,
            )
        return InboxWorkerSummary(
            outcome="internal_error",
            inbound_id=recorded.inbound_id,
            result_code="unknown_processing_outcome",
            retryable=False,
        )

    async def _run_worker(
        self,
        item: QueuedInboundCommand,
    ) -> InboxWorkerSummary:
        try:
            return await asyncio.to_thread(self._process_item, item)
        except asyncio.CancelledError:
            raise
        except Exception:
            return InboxWorkerSummary(
                outcome="internal_error",
                inbound_id=None,
                result_code="worker_unavailable",
                retryable=False,
            )

    def _active_generation(self) -> int | None:
        with self._state_lock:
            token = self._active_token
            return token.generation if token is not None else None

    def _take_next_entry(
        self,
    ) -> tuple[QueuedInboundCommand, int | None] | None:
        active_generation = self._active_generation()
        if self._pending_item is not None:
            item = self._pending_item
            generation = self._pending_generation
            self._pending_item = None
            self._pending_generation = None
            if (
                active_generation is not None
                and generation is not None
                and generation != active_generation
            ):
                self._stale_generation_dropped += 1
                self._emit("stale_generation_dropped")
            else:
                return item, generation

        dropped = 0
        while True:
            try:
                entry = self._queue.get_nowait()
            except asyncio.QueueEmpty:
                break
            if isinstance(entry, _QueuedInboxEntry):
                item = entry.item
                generation = entry.generation
            else:
                item = entry
                generation = None
            if (
                active_generation is not None
                and generation is not None
                and generation != active_generation
            ):
                dropped += 1
                continue
            if dropped:
                self._stale_generation_dropped += dropped
                self._emit("stale_generation_dropped")
            return item, generation
        if dropped:
            self._stale_generation_dropped += dropped
            self._emit("stale_generation_dropped")
        return None

    def _take_next_item(self) -> QueuedInboundCommand | None:
        entry = self._take_next_entry()
        if entry is None:
            return None
        return entry[0]

    async def _await_inflight(
        self,
        task: asyncio.Task[InboxWorkerSummary],
    ) -> InboxWorkerSummary:
        try:
            summary = await asyncio.shield(task)
        except asyncio.CancelledError:
            raise
        except BaseException:
            if self._inflight_task is task and task.done():
                self._inflight_task = None
                self._inflight_item = None
                self._inflight_generation = None
            raise
        if self._inflight_task is task:
            item = self._inflight_item
            generation = self._inflight_generation
            self._inflight_task = None
            self._inflight_item = None
            self._inflight_generation = None
            if summary.retryable and item is not None:
                active_generation = self._active_generation()
                if (
                    active_generation is not None
                    and generation is not None
                    and generation != active_generation
                ):
                    self._stale_generation_dropped += 1
                    self._emit("stale_generation_dropped")
                elif self._pending_item is None:
                    self._pending_item = item
                    self._pending_generation = generation
        return summary

    async def wait_until_idle(self) -> None:
        task = self._inflight_task
        if task is None:
            return
        await self._await_inflight(task)

    async def run_once(self) -> InboxRunResult:
        task = self._inflight_task
        if task is None:
            fairness_attempted = False
            recovery_summary: InboxWorkerSummary | None = None
            has_live_work = (
                self._pending_item is not None or not self._queue.empty()
            )
            if (
                has_live_work
                and self._live_since_recovery >= _RECOVERY_LIVE_BURST_LIMIT
            ):
                fairness_attempted = True
                task = asyncio.create_task(
                    self._run_persisted_recovery()
                )
                self._inflight_task = task
                recovery_summary = await self._await_inflight(task)
                self._live_since_recovery = 0
                if recovery_summary.outcome not in {
                    "empty",
                    "deferred",
                    "retryable",
                    "not_claimed",
                }:
                    self._emit(
                        recovery_summary.result_code
                        or recovery_summary.outcome
                    )
                    return InboxRunResult.from_summary(recovery_summary)
                task = None

            if task is None:
                entry = self._take_next_entry()
                if entry is None:
                    if fairness_attempted:
                        assert recovery_summary is not None
                        self._emit(
                            recovery_summary.result_code
                            or recovery_summary.outcome
                        )
                        return InboxRunResult.from_summary(
                            recovery_summary
                        )
                    self._live_since_recovery = 0
                    task = asyncio.create_task(
                        self._run_persisted_recovery()
                    )
                    self._inflight_task = task
                else:
                    if (
                        recovery_summary is not None
                        and recovery_summary.outcome
                        in {"deferred", "retryable"}
                    ):
                        self._emit(
                            recovery_summary.result_code
                            or recovery_summary.outcome
                        )
                    item, generation = entry
                    self._inflight_item = item
                    self._inflight_generation = generation
                    self._live_since_recovery += 1
                    task = asyncio.create_task(self._run_worker(item))
                    self._inflight_task = task

        summary = await self._await_inflight(task)
        self._emit(summary.result_code or summary.outcome)
        return InboxRunResult.from_summary(summary)
