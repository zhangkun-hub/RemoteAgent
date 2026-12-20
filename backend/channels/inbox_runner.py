"""Bounded, cancellable runner for WeCom inbound commands."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping
from dataclasses import dataclass
import re
import sqlite3
import threading
from typing import Any
from uuid import UUID

from backend.channels.commands import CommandParseError, parse_command
from backend.channels.inbound import (
    InboxWorkerSummary,
    InboundRejectedError,
    QueuedInboundCommand,
)
from backend.channels.wecom_client import WeComClientHandle
from backend.channels.wecom_inbound import WeComInboundAdapter
from backend.services.channel_inbox_service import (
    ChannelInboxService,
    ChannelTaskTemplate,
    InboundProcessingResult,
    InboundRecordResult,
)
from backend.services.errors import DomainError
from backend.services.task_service import TaskService
from backend.settings import Settings


_FIXED_RESULT_CODE = re.compile(r"[a-z0-9_]{1,80}")
_BUSY_CODES = frozenset({sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED})
_TERMINAL_DUPLICATE_CODES = {
    "completed": "already_completed",
    "failed": "already_failed",
    "rejected": "already_rejected",
}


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
    ) -> None:
        if (
            isinstance(queue_capacity, bool)
            or not isinstance(queue_capacity, int)
            or not 1 <= queue_capacity <= 10_000
        ):
            raise ValueError("Invalid inbound queue capacity")
        self._adapter = WeComInboundAdapter(connector_id, expected_bot_id)
        self._session_factory = session_factory
        self._templates = dict(templates) if templates is not None else None
        self._settings = settings
        self._event_sink = event_sink
        self._state_lock = threading.Lock()
        self._generation = 0
        self._active_token: InboundConnectionToken | None = None
        self._active_handle: WeComClientHandle | None = None
        self._queue: asyncio.Queue[QueuedInboundCommand] = asyncio.Queue(
            maxsize=queue_capacity
        )
        self._pending_item: QueuedInboundCommand | None = None
        self._inflight_item: QueuedInboundCommand | None = None
        self._inflight_task: asyncio.Task[InboxWorkerSummary] | None = None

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
            self._generation += 1
            token = InboundConnectionToken(self._generation)
            self._active_token = token
            self._active_handle = handle
            return token

    def invalidate_connection(self, token: InboundConnectionToken) -> None:
        with self._state_lock:
            if self._active_token == token:
                self._active_token = None
                self._active_handle = None

    def _connection_state(
        self,
        token: InboundConnectionToken,
    ) -> str | None:
        with self._state_lock:
            if self._active_token != token:
                return "stale_connection"
            handle = self._active_handle
        if not self._handle_is_available(handle):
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
        try:
            connection_failure = self._connection_state(token)
            if connection_failure is not None:
                return self._submit_rejected(connection_failure)

            message = self._adapter.parse_text_frame(frame)
            try:
                normalized = parse_command(message.text)
            except CommandParseError:
                return self._submit_rejected("invalid_command")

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
                elif not self._handle_is_available(self._active_handle):
                    code = "connection_unavailable"
                elif self._queue.full():
                    code = "queue_full"
                else:
                    try:
                        self._queue.put_nowait(item)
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
    ) -> InboundProcessingResult:
        with self._session_factory() as db:
            return self._new_inbox_service(db).process_task_creation(
                connector_id,
                inbound_id,
            )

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
            if recorded.command_status == "processing":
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
            processed = self._process_task_creation(
                item.connector_id,
                recorded.inbound_id,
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

    def _take_next_item(self) -> QueuedInboundCommand | None:
        if self._pending_item is not None:
            item = self._pending_item
            self._pending_item = None
            return item
        try:
            return self._queue.get_nowait()
        except asyncio.QueueEmpty:
            return None

    async def run_once(self) -> InboxRunResult:
        task = self._inflight_task
        if task is None:
            item = self._take_next_item()
            if item is None:
                return InboxRunResult(
                    outcome="empty",
                    inbound_id=None,
                    result_code=None,
                    retryable=False,
                )
            self._inflight_item = item
            task = asyncio.create_task(self._run_worker(item))
            self._inflight_task = task

        summary = await asyncio.shield(task)
        if self._inflight_task is task:
            item = self._inflight_item
            self._inflight_task = None
            self._inflight_item = None
            if summary.retryable and item is not None:
                if self._pending_item is None:
                    self._pending_item = item
        self._emit(summary.result_code or summary.outcome)
        return InboxRunResult.from_summary(summary)
