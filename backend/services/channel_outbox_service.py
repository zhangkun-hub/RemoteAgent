"""Durable channel outbox enqueue, leasing, retry, and completion."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Literal
from uuid import UUID, uuid4

from sqlalchemy import and_, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from backend.channels.task_intent import NATURAL_LANGUAGE_TASK_COMMAND
from backend.security.redaction import redact_text
from backend.services.db import transaction
from backend.services.errors import DomainError
from backend.storage.models import (
    ChannelConnector,
    ChannelIdentity,
    ChannelInboundMessage,
    ChannelOutboxMessage,
    ChannelTaskLink,
    Task,
    TaskEvent,
)
from backend.storage.models.base import utc_now


TASK_EVENT_NOTIFICATION_TYPES = frozenset(
    {
        "task.started",
        "task.succeeded",
        "task.failed",
        "task.cancelled",
        "task.timed_out",
        "task.interrupted",
    }
)

RETRYABLE_OUTBOX_ERROR_CODES = frozenset(
    {
        "network_unavailable",
        "request_timeout",
        "rate_limited",
        "temporary_platform_error",
    }
)

PERMANENT_OUTBOX_ERROR_CODES = frozenset(
    {
        "recipient_revoked",
        "recipient_inactive",
        "identity_disabled",
        "connector_disabled",
        "credential_missing",
        "credential_invalid",
        "bot_unavailable",
        "unsupported_message_format",
        "delivery_unknown",
        "permission_denied",
        "unknown_platform_error",
    }
)

INBOUND_FAILURE_MESSAGES = {
    "invalid_command": "无法处理该命令。",
    "unknown_template": "无法识别该任务模板。",
    "resource_unavailable": "无法创建任务：指定的项目或会话不可用。",
    "invalid_task_command": "无法创建任务：任务参数无效。",
    "task_conflict_or_policy": "无法创建任务：当前任务策略或状态不允许创建。",
    "task_failed": "无法创建任务。",
    "inbound_unauthorized": "当前企业微信身份或绑定用户不可用，无法创建任务。",
    "chat_disabled": "普通聊天功能未启用，未创建任务。",
    "chat_route_unavailable": (
        "暂时无法判断该消息是普通聊天还是执行任务，"
        "未创建任务，请稍后重试。"
    ),
    "chat_conversation_required": (
        "当前没有活动聊天，请先使用 /new 创建聊天。"
    ),
    "chat_target_unavailable": (
        "原聊天目标已变化或不可用，未创建任务，请重新发送。"
    ),
    "task_intent_timeout": "自然语言任务解析超时，未创建任务，请稍后重试。",
    "task_intent_unavailable": "自然语言任务解析暂不可用，未创建任务。",
    "invalid_task_intent": "无法识别该任务提交内容，请说明要执行的任务和已登记 Project。",
    "project_not_found": "未找到可用的已登记 Project，请提供准确的 Project 名称或完整路径。",
    "project_ambiguous": "匹配到多个 Project，请提供更明确的 Project 名称或完整路径。",
      "project_required": "当前没有默认 Project。请先切换 Project，或在任务中明确指定 Project。",
      "project_inactive": "目标 Project 已归档，请先恢复项目或切换到 active Project。",
    "project_write_disabled": "Project 文件写入功能当前已关闭，未创建写入任务。",
    "project_write_requires_managed": "只有 RemoteAgent 专用 managed Project 允许写入；mapped Project 始终只读。",
    "project_path_unsafe": "Project 路径未通过安全检查，未创建写入任务。",
    "session_not_found": "未找到该项目下可用的 active Session，请先通过 Mobile Web 创建 Session，或明确提供已有 Session。",
    "session_ambiguous": "当前 Project 存在多个 active Session，请明确选择要使用的 Session。",
    "session_project_mismatch": "指定的 Session 不属于该 Project，请重新选择 Session。",
    "task_target_unavailable": "指定的 Project 或 Session 不可用，请检查后重试。",
}
_INBOUND_FAILURE_MESSAGES = INBOUND_FAILURE_MESSAGES

_TASK_EVENT_MESSAGES = {
    "task.started": "任务已开始运行。Task ID: {task_id}",
    "task.succeeded": "任务已成功完成。Task ID: {task_id}",
    "task.failed": "任务执行失败。Task ID: {task_id}",
    "task.cancelled": "任务已取消。Task ID: {task_id}",
    "task.timed_out": "任务已超时。Task ID: {task_id}",
    "task.interrupted": "任务已中断。Task ID: {task_id}",
}

_TASK_EVENT_KINDS = {
    "task.started": "task_started",
    "task.succeeded": "task_succeeded",
    "task.failed": "task_failed",
    "task.cancelled": "task_cancelled",
    "task.timed_out": "task_timed_out",
    "task.interrupted": "task_interrupted",
}


@dataclass(frozen=True)
class OutboxEnqueueResult:
    outcome: Literal["created", "duplicate", "not_applicable"]
    outbox_id: UUID | None
    status: str | None = None


@dataclass(frozen=True)
class OutboxClaim:
    outbox_id: UUID
    connector_id: UUID
    identity_id: UUID
    message_kind: str
    message_type: str
    dedupe_key: str
    payload_summary: str | None
    task_id: UUID | None
    claim_owner: str
    claim_token: UUID
    attempt_count: int
    lease_expires_at: datetime


def _validate_owner(owner: str) -> str:
    if (
        not isinstance(owner, str)
        or not 1 <= len(owner) <= 128
        or any(ord(character) < 32 for character in owner)
    ):
        raise ValueError("Invalid outbox claim owner")
    return owner


def _validate_error_code(error_code: str, allowed: frozenset[str]) -> str:
    if error_code not in allowed:
        raise ValueError("Invalid outbox error code")
    return error_code


def _validate_message_type(message_type: str) -> str:
    if message_type not in {"text", "markdown"}:
        raise ValueError("Invalid outbox message type")
    return message_type


class ChannelOutboxService:
    def __init__(
        self,
        db: Session,
        *,
        clock: Callable[[], datetime] = utc_now,
        lease_seconds: int = 30,
        max_attempts: int = 5,
        retry_base_seconds: int = 30,
        retry_max_seconds: int = 3600,
    ) -> None:
        if lease_seconds <= 0 or max_attempts <= 0:
            raise ValueError("Outbox lease and max attempts must be positive")
        if retry_base_seconds <= 0 or retry_max_seconds < retry_base_seconds:
            raise ValueError("Invalid outbox retry delays")
        self.db = db
        self._clock = clock
        self.lease_seconds = lease_seconds
        self.max_attempts = max_attempts
        self.retry_base_seconds = retry_base_seconds
        self.retry_max_seconds = retry_max_seconds

    def _now(self) -> datetime:
        value = self._clock()
        if not isinstance(value, datetime) or value.tzinfo is None:
            raise ValueError("Outbox clock must return a timezone-aware datetime")
        return value

    def _require_caller_transaction(self) -> None:
        if not self.db.in_transaction():
            raise RuntimeError("Outbox enqueue requires a caller-owned transaction")

    @staticmethod
    def _matches_existing(
        existing: ChannelOutboxMessage,
        expected: ChannelOutboxMessage,
    ) -> bool:
        return (
            existing.connector_id == expected.connector_id
            and existing.identity_id == expected.identity_id
            and existing.message_kind == expected.message_kind
            and existing.message_type == expected.message_type
            and existing.dedupe_key == expected.dedupe_key
            and existing.source_inbound_message_id == expected.source_inbound_message_id
            and existing.source_task_event_id == expected.source_task_event_id
            and existing.task_id == expected.task_id
        )

    def _insert_or_duplicate(self, outbox: ChannelOutboxMessage) -> OutboxEnqueueResult:
        self._require_caller_transaction()
        try:
            with transaction(self.db):
                self.db.add(outbox)
                self.db.flush()
        except IntegrityError:
            conditions = [
                and_(
                    ChannelOutboxMessage.connector_id == outbox.connector_id,
                    ChannelOutboxMessage.dedupe_key == outbox.dedupe_key,
                )
            ]
            if outbox.source_inbound_message_id is not None:
                conditions.append(
                    ChannelOutboxMessage.source_inbound_message_id
                    == outbox.source_inbound_message_id
                )
            if outbox.source_task_event_id is not None:
                conditions.append(
                    ChannelOutboxMessage.source_task_event_id
                    == outbox.source_task_event_id
                )
            existing = self.db.scalar(
                select(ChannelOutboxMessage)
                .where(or_(*conditions))
                .execution_options(populate_existing=True)
            )
            if existing is None:
                raise
            if not self._matches_existing(existing, outbox):
                raise DomainError(409, "outbox_dedupe_conflict") from None
            return OutboxEnqueueResult(
                outcome="duplicate",
                outbox_id=existing.id,
                status=existing.status,
            )
        return OutboxEnqueueResult(
            outcome="created",
            outbox_id=outbox.id,
            status="pending",
        )

    def _validate_connector_message_type(
        self,
        connector_id: UUID,
        message_type: str,
    ) -> str:
        message_type = _validate_message_type(message_type)
        connector = self.db.get(ChannelConnector, connector_id)
        if connector is None or connector.channel_type not in {
            "wecom",
            "wecom_app",
        }:
            raise DomainError(409, "Outbox connector is unavailable")
        if connector.channel_type == "wecom" and message_type != "markdown":
            raise DomainError(
                422,
                "This connector only supports markdown outbox messages",
            )
        return message_type

    def enqueue_inbound_response(
        self,
        inbound_id: UUID,
        *,
        task_id: UUID | None = None,
        message_type: str = "markdown",
    ) -> OutboxEnqueueResult:
        self._require_caller_transaction()
        inbound = self.db.scalar(
            select(ChannelInboundMessage)
            .where(ChannelInboundMessage.id == inbound_id)
            .execution_options(populate_existing=True)
        )
        if inbound is None:
            raise DomainError(404, "Channel inbound message not found")
        message_type = self._validate_connector_message_type(
            inbound.connector_id,
            message_type,
        )
        if inbound.command_status not in {"completed", "failed", "rejected"}:
            raise DomainError(409, "Inbound message is not in a terminal state")

        if inbound.command_status == "completed":
            if task_id is None:
                raise DomainError(409, "Completed inbound response requires a task")
            task = self.db.get(Task, task_id)
            identity = self.db.get(ChannelIdentity, inbound.identity_id)
            link = self.db.scalar(
                select(ChannelTaskLink).where(
                    ChannelTaskLink.origin_inbound_message_id == inbound.id
                )
            )
            if (
                task is None
                or identity is None
                or link is None
                or link.task_id != task.id
                or link.connector_id != inbound.connector_id
                or link.identity_id != inbound.identity_id
                or task.user_id != identity.user_id
            ):
                raise DomainError(409, "Inbound task response relationship is inconsistent")
            normalized_command = inbound.normalized_command
            is_natural_language = (
                isinstance(normalized_command, Mapping)
                and normalized_command.get("name")
                == NATURAL_LANGUAGE_TASK_COMMAND
            )
            if is_natural_language:
                if task.status not in {"pending_approval", "queued"}:
                    raise DomainError(
                        409,
                        "Task status is not valid for a creation response",
                    )
                message_kind = "inbound_natural_language_task_created"
                payload = None
            elif task.status == "pending_approval":
                message_kind = "inbound_task_created"
                payload = (
                    f"任务已创建（Task ID: {task.id}），"
                    "正在等待 Owner Approval。"
                )
            elif task.status == "queued":
                message_kind = "inbound_task_created"
                payload = f"任务已创建（Task ID: {task.id}），已进入执行队列。"
            else:
                raise DomainError(409, "Task status is not valid for a creation response")
        else:
            if task_id is not None:
                raise DomainError(409, "Rejected inbound response cannot reference a task")
            message_kind = (
                "inbound_command_rejected"
                if inbound.command_status == "rejected"
                else "inbound_command_failed"
            )
            payload = INBOUND_FAILURE_MESSAGES.get(
                inbound.result_code,
                "无法处理该命令。",
            )

        outbox = ChannelOutboxMessage(
            connector_id=inbound.connector_id,
            identity_id=inbound.identity_id,
            message_kind=message_kind,
            message_type=message_type,
            dedupe_key=f"inbound-response:{inbound.id}",
            source_inbound_message_id=inbound.id,
            source_task_event_id=None,
            task_id=task_id,
            payload_summary=payload,
        )
        return self._insert_or_duplicate(outbox)

    def enqueue_conversation_management_response(
        self,
        inbound_id: UUID,
        text: str,
        *,
        message_type: str = "markdown",
    ) -> OutboxEnqueueResult:
        """Queue a bounded, redacted response to a chat-management request."""
        return self._enqueue_text_response(
            inbound_id,
            text,
            message_kind="inbound_conversation_management",
            message_type=message_type,
            allowed_statuses=frozenset({"completed"}),
        )

    def enqueue_project_management_response(
        self,
        inbound_id: UUID,
        text: str,
        *,
        message_type: str = "markdown",
    ) -> OutboxEnqueueResult:
        """Queue a bounded, redacted response to Project management."""
        return self._enqueue_text_response(
            inbound_id,
            text,
            message_kind="inbound_project_management",
            message_type=message_type,
            allowed_statuses=frozenset({"completed"}),
        )

    def enqueue_task_command_response(
        self,
        inbound_id: UUID,
        text: str,
        *,
        message_type: str = "markdown",
    ) -> OutboxEnqueueResult:
        """Queue a bounded, redacted task or approval command response."""
        return self._enqueue_text_response(
            inbound_id,
            text,
            message_kind="inbound_task_command_response",
            message_type=message_type,
            allowed_statuses=frozenset({"completed"}),
        )

    def enqueue_chat_response(
        self,
        inbound_id: UUID,
        text: str,
        *,
        message_type: str = "markdown",
    ) -> OutboxEnqueueResult:
        """Queue one bounded, redacted response to ordinary chat."""
        return self._enqueue_text_response(
            inbound_id,
            text,
            message_kind="inbound_chat_response",
            message_type=message_type,
            allowed_statuses=frozenset(
                {"completed", "failed", "rejected"}
            ),
        )

    def _enqueue_text_response(
        self,
        inbound_id: UUID,
        text: str,
        *,
        message_kind: str,
        message_type: str,
        allowed_statuses: frozenset[str],
    ) -> OutboxEnqueueResult:
        self._require_caller_transaction()
        inbound = self.db.scalar(
            select(ChannelInboundMessage)
            .where(ChannelInboundMessage.id == inbound_id)
            .execution_options(populate_existing=True)
        )
        if inbound is None:
            raise DomainError(404, "Channel inbound message not found")
        message_type = self._validate_connector_message_type(
            inbound.connector_id,
            message_type,
        )
        if inbound.command_status not in allowed_statuses:
            raise DomainError(
                409,
                "Inbound status does not permit this response",
            )
        identity = self.db.get(ChannelIdentity, inbound.identity_id)
        if identity is None or identity.connector_id != inbound.connector_id:
            raise DomainError(409, "Inbound identity relationship is inconsistent")
        payload = redact_text(text).strip()
        if not payload:
            raise DomainError(422, "Command response is empty")
        payload = payload[:4000]
        outbox = ChannelOutboxMessage(
            connector_id=inbound.connector_id,
            identity_id=inbound.identity_id,
            message_kind=message_kind,
            message_type=message_type,
            dedupe_key=f"inbound-response:{inbound.id}",
            source_inbound_message_id=inbound.id,
            source_task_event_id=None,
            task_id=None,
            payload_summary=payload,
        )
        return self._insert_or_duplicate(outbox)

    def enqueue_status_response(
        self,
        inbound_id: UUID,
        *,
        task_id: UUID | None,
        message_type: str = "markdown",
    ) -> OutboxEnqueueResult:
        """Queue a task-status response without copying task content to Outbox."""
        self._require_caller_transaction()
        inbound = self.db.scalar(
            select(ChannelInboundMessage)
            .where(ChannelInboundMessage.id == inbound_id)
            .execution_options(populate_existing=True)
        )
        if inbound is None:
            raise DomainError(404, "Channel inbound message not found")
        message_type = self._validate_connector_message_type(
            inbound.connector_id,
            message_type,
        )
        if inbound.command_status != "completed":
            raise DomainError(409, "Inbound status query is not complete")
        identity = self.db.get(ChannelIdentity, inbound.identity_id)
        if identity is None or identity.connector_id != inbound.connector_id:
            raise DomainError(409, "Inbound identity relationship is inconsistent")

        if task_id is None:
            message_kind = "inbound_task_unavailable"
        else:
            task = self.db.get(Task, task_id)
            if task is None or task.user_id != identity.user_id:
                raise DomainError(409, "Inbound status task relationship is inconsistent")
            message_kind = "inbound_status_response"

        outbox = ChannelOutboxMessage(
            connector_id=inbound.connector_id,
            identity_id=inbound.identity_id,
            message_kind=message_kind,
            message_type=message_type,
            dedupe_key=f"inbound-response:{inbound.id}",
            source_inbound_message_id=inbound.id,
            source_task_event_id=None,
            task_id=task_id,
            payload_summary=None,
        )
        return self._insert_or_duplicate(outbox)

    def enqueue_task_event_notification(
        self,
        task_event_id: UUID,
        *,
        message_type: str = "markdown",
    ) -> OutboxEnqueueResult:
        self._require_caller_transaction()
        task_event = self.db.get(TaskEvent, task_event_id)
        if task_event is None:
            return OutboxEnqueueResult(
                outcome="not_applicable",
                outbox_id=None,
            )
        if task_event.event_type not in TASK_EVENT_NOTIFICATION_TYPES:
            return OutboxEnqueueResult(
                outcome="not_applicable",
                outbox_id=None,
            )
        link = self.db.scalar(
            select(ChannelTaskLink).where(ChannelTaskLink.task_id == task_event.task_id)
        )
        if link is None:
            return OutboxEnqueueResult(
                outcome="not_applicable",
                outbox_id=None,
            )
        message_type = self._validate_connector_message_type(
            link.connector_id,
            message_type,
        )
        outbox = ChannelOutboxMessage(
            connector_id=link.connector_id,
            identity_id=link.identity_id,
            message_kind=_TASK_EVENT_KINDS[task_event.event_type],
            message_type=message_type,
            dedupe_key=f"task-event:{task_event.id}",
            source_inbound_message_id=None,
            source_task_event_id=task_event.id,
            task_id=task_event.task_id,
            payload_summary=_TASK_EVENT_MESSAGES[task_event.event_type].format(
                task_id=task_event.task_id
            ),
        )
        return self._insert_or_duplicate(outbox)

    def claim_next(
        self,
        connector_id: UUID,
        *,
        owner: str,
    ) -> OutboxClaim | None:
        owner = _validate_owner(owner)
        if self.db.in_transaction():
            raise RuntimeError("claim_next requires a Session without an active transaction")
        with transaction(self.db):
            now = self._now()
            # Acquire SQLite's single-writer reservation before selecting a row.
            self.db.execute(
                update(ChannelOutboxMessage)
                .where(ChannelOutboxMessage.connector_id == connector_id)
                .values(updated_at=ChannelOutboxMessage.updated_at)
                .execution_options(synchronize_session=False)
            )

            self.db.execute(
                update(ChannelOutboxMessage)
                .where(
                    ChannelOutboxMessage.connector_id == connector_id,
                    ChannelOutboxMessage.status == "sending",
                    ChannelOutboxMessage.lease_expires_at.is_not(None),
                    ChannelOutboxMessage.lease_expires_at <= now,
                )
                .values(
                    status="failed",
                    claim_owner=None,
                    claim_token=None,
                    lease_expires_at=None,
                    next_attempt_at=None,
                    last_error_code="delivery_unknown",
                    updated_at=now,
                )
            )
            self.db.execute(
                update(ChannelOutboxMessage)
                .where(
                    ChannelOutboxMessage.connector_id == connector_id,
                    ChannelOutboxMessage.status == "pending",
                    ChannelOutboxMessage.attempt_count >= self.max_attempts,
                )
                .values(
                    status="failed",
                    claim_owner=None,
                    claim_token=None,
                    lease_expires_at=None,
                    next_attempt_at=None,
                    last_error_code="retry_attempts_exhausted",
                    updated_at=now,
                )
            )

            due = and_(
                ChannelOutboxMessage.status == "pending",
                or_(
                    ChannelOutboxMessage.next_attempt_at.is_(None),
                    ChannelOutboxMessage.next_attempt_at <= now,
                ),
            )
            candidates = list(
                self.db.scalars(
                    select(ChannelOutboxMessage.id)
                    .where(
                        ChannelOutboxMessage.connector_id == connector_id,
                        ChannelOutboxMessage.attempt_count < self.max_attempts,
                        due,
                    )
                    .order_by(
                        ChannelOutboxMessage.next_attempt_at.is_not(None),
                        ChannelOutboxMessage.next_attempt_at,
                        ChannelOutboxMessage.created_at,
                        ChannelOutboxMessage.id,
                    )
                    .limit(20)
                )
            )
            for candidate_id in candidates:
                token = uuid4()
                lease = now + timedelta(seconds=self.lease_seconds)
                changed = self.db.execute(
                    update(ChannelOutboxMessage)
                    .where(ChannelOutboxMessage.id == candidate_id, due)
                    .values(
                        status="sending",
                        claim_owner=owner,
                        claim_token=token,
                        lease_expires_at=lease,
                        next_attempt_at=None,
                        attempt_count=ChannelOutboxMessage.attempt_count + 1,
                        updated_at=now,
                    )
                )
                if changed.rowcount != 1:
                    continue
                stored = self.db.scalar(
                    select(ChannelOutboxMessage)
                    .where(ChannelOutboxMessage.id == candidate_id)
                    .execution_options(populate_existing=True)
                )
                if stored is None:
                    raise RuntimeError("Claimed outbox message disappeared")
                return OutboxClaim(
                    outbox_id=stored.id,
                    connector_id=stored.connector_id,
                    identity_id=stored.identity_id,
                    message_kind=stored.message_kind,
                    message_type=stored.message_type,
                    dedupe_key=stored.dedupe_key,
                    payload_summary=stored.payload_summary,
                    task_id=stored.task_id,
                    claim_owner=owner,
                    claim_token=token,
                    attempt_count=stored.attempt_count,
                    lease_expires_at=lease,
                )
            return None

    def _lock_claim(
        self,
        outbox_id: UUID,
        *,
        owner: str,
        claim_token: UUID,
    ) -> ChannelOutboxMessage | None:
        owner = _validate_owner(owner)
        changed = self.db.execute(
            update(ChannelOutboxMessage)
            .where(
                ChannelOutboxMessage.id == outbox_id,
                ChannelOutboxMessage.status == "sending",
                ChannelOutboxMessage.claim_owner == owner,
                ChannelOutboxMessage.claim_token == claim_token,
            )
            .values(updated_at=ChannelOutboxMessage.updated_at)
            .execution_options(synchronize_session=False)
        )
        if changed.rowcount != 1:
            return None
        record = self.db.scalar(
            select(ChannelOutboxMessage)
            .where(ChannelOutboxMessage.id == outbox_id)
            .execution_options(populate_existing=True)
        )
        if (
            record is None
            or record.status != "sending"
            or record.claim_owner != owner
            or record.claim_token != claim_token
        ):
            return None
        return record

    def mark_sent(
        self,
        outbox_id: UUID,
        *,
        owner: str,
        claim_token: UUID,
        platform_request_id: str | None = None,
    ) -> bool:
        if platform_request_id is not None and (
            not isinstance(platform_request_id, str)
            or len(platform_request_id) > 255
            or any(ord(character) < 32 for character in platform_request_id)
        ):
            raise ValueError("Invalid platform request ID")
        with transaction(self.db):
            record = self._lock_claim(
                outbox_id,
                owner=owner,
                claim_token=claim_token,
            )
            if record is None:
                return False
            now = self._now()
            changed = self.db.execute(
                update(ChannelOutboxMessage)
                .where(
                    ChannelOutboxMessage.id == outbox_id,
                    ChannelOutboxMessage.status == "sending",
                    ChannelOutboxMessage.claim_owner == owner,
                    ChannelOutboxMessage.claim_token == claim_token,
                )
                .values(
                    status="sent",
                    claim_owner=None,
                    claim_token=None,
                    lease_expires_at=None,
                    next_attempt_at=None,
                    last_error_code=None,
                    platform_request_id=platform_request_id,
                    sent_at=now,
                    updated_at=now,
                )
            )
            if changed.rowcount != 1:
                raise RuntimeError("Locked outbox claim changed unexpectedly")
            return True

    def schedule_retry(
        self,
        outbox_id: UUID,
        *,
        owner: str,
        claim_token: UUID,
        error_code: str,
    ) -> bool:
        error_code = _validate_error_code(error_code, RETRYABLE_OUTBOX_ERROR_CODES)
        with transaction(self.db):
            record = self._lock_claim(
                outbox_id,
                owner=owner,
                claim_token=claim_token,
            )
            if record is None:
                return False
            now = self._now()
            exhausted = record.attempt_count >= self.max_attempts
            if exhausted:
                values = {
                    "status": "failed",
                    "claim_owner": None,
                    "claim_token": None,
                    "lease_expires_at": None,
                    "next_attempt_at": None,
                    "last_error_code": "retry_attempts_exhausted",
                    "updated_at": now,
                }
            else:
                delay = min(
                    self.retry_max_seconds,
                    self.retry_base_seconds * (2 ** max(0, record.attempt_count - 1)),
                )
                values = {
                    "status": "pending",
                    "claim_owner": None,
                    "claim_token": None,
                    "lease_expires_at": None,
                    "next_attempt_at": now + timedelta(seconds=delay),
                    "last_error_code": error_code,
                    "updated_at": now,
                }
            changed = self.db.execute(
                update(ChannelOutboxMessage)
                .where(
                    ChannelOutboxMessage.id == outbox_id,
                    ChannelOutboxMessage.status == "sending",
                    ChannelOutboxMessage.claim_owner == owner,
                    ChannelOutboxMessage.claim_token == claim_token,
                )
                .values(**values)
            )
            if changed.rowcount != 1:
                raise RuntimeError("Locked outbox claim changed unexpectedly")
            return True

    def mark_failed(
        self,
        outbox_id: UUID,
        *,
        owner: str,
        claim_token: UUID,
        error_code: str,
    ) -> bool:
        error_code = _validate_error_code(error_code, PERMANENT_OUTBOX_ERROR_CODES)
        with transaction(self.db):
            record = self._lock_claim(
                outbox_id,
                owner=owner,
                claim_token=claim_token,
            )
            if record is None:
                return False
            now = self._now()
            changed = self.db.execute(
                update(ChannelOutboxMessage)
                .where(
                    ChannelOutboxMessage.id == outbox_id,
                    ChannelOutboxMessage.status == "sending",
                    ChannelOutboxMessage.claim_owner == owner,
                    ChannelOutboxMessage.claim_token == claim_token,
                )
                .values(
                    status="failed",
                    claim_owner=None,
                    claim_token=None,
                    lease_expires_at=None,
                    next_attempt_at=None,
                    last_error_code=error_code,
                    updated_at=now,
                )
            )
            if changed.rowcount != 1:
                raise RuntimeError("Locked outbox claim changed unexpectedly")
            return True

    def retry_delivery_unknown(self, outbox_id: UUID) -> bool:
        """Manually requeue one message whose external delivery is ambiguous."""
        with transaction(self.db):
            now = self._now()
            changed = self.db.execute(
                update(ChannelOutboxMessage)
                .where(
                    ChannelOutboxMessage.id == outbox_id,
                    ChannelOutboxMessage.status == "failed",
                    ChannelOutboxMessage.last_error_code == "delivery_unknown",
                )
                .values(
                    status="pending",
                    claim_owner=None,
                    claim_token=None,
                    lease_expires_at=None,
                    next_attempt_at=None,
                    attempt_count=0,
                    platform_request_id=None,
                    last_error_code=None,
                    sent_at=None,
                    updated_at=now,
                )
            )
            return changed.rowcount == 1
