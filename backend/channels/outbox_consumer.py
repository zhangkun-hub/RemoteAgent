"""Single-pass outbox consumer with explicit Session and network boundaries."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Literal
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.orm import Session

from backend.channels.transport import MessageTransport, SenderError
from backend.channels.wecom_sender import WECOM_SAFE_MARKDOWN_BYTES
from backend.services.channel_outbox_service import (
    INBOUND_FAILURE_MESSAGES,
    ChannelOutboxService,
    OutboxClaim,
)
from backend.services.project_write_authorization import (
    is_controlled_project_file_create_task,
    is_project_write_task,
)
from backend.storage.models import (
    ChannelConnector,
    ChannelIdentity,
    ChannelOutboxMessage,
    ChannelTaskLink,
    Conversation,
    Project,
    SessionRecord,
    Task,
    TaskEvent,
    User,
)
from backend.storage.models.base import utc_now


@dataclass(frozen=True)
class ConsumerResult:
    outcome: Literal[
        "idle",
        "sent",
        "retry_scheduled",
        "delivery_unknown",
        "failed",
        "stale_claim",
        "transport_unavailable",
    ]
    outbox_id: UUID | None = None
    error_code: str | None = None
    platform_request_id: str | None = None


@dataclass(frozen=True)
class _ValidatedDelivery:
    userid: str
    safe_text: str


_INBOUND_TASK_PENDING = "任务已创建（Task ID: {task_id}），正在等待 Owner Approval。"
_INBOUND_TASK_QUEUED = "任务已创建（Task ID: {task_id}），已进入执行队列。"
_COMMAND_RESPONSE_TEXTS = frozenset(INBOUND_FAILURE_MESSAGES.values())
_TASK_EVENT_BY_KIND = {
    "task_started": "任务已开始运行。Task ID: {task_id}",
    "task_succeeded": "任务已成功完成。Task ID: {task_id}",
    "task_failed": "任务执行失败。Task ID: {task_id}",
    "task_cancelled": "任务已取消。Task ID: {task_id}",
    "task_timed_out": "任务已超时。Task ID: {task_id}",
    "task_interrupted": "任务已中断。Task ID: {task_id}",
}
_TASK_STATUS_DESCRIPTIONS = {
    "pending_approval": "等待 Owner 在现有 Mobile Web/API 审批。",
    "pending": "任务等待执行。",
    "queued": "任务已进入执行队列，等待 Worker。",
    "running": "任务正在执行。",
    "succeeded": "任务执行成功。",
    "failed": "任务执行失败。",
    "cancelled": "任务已取消。",
    "timed_out": "任务执行超时。",
    "interrupted": "任务执行中断。",
}
_TASK_UNAVAILABLE_MESSAGE = "任务不存在或不可用。"
_EMPTY_FINAL_ANSWER_MESSAGE = "最终答案为空。"
_SUCCESS_FALLBACK_MESSAGE = "任务已成功完成。"
_STORED_TRUNCATION_NOTICE = (
    "\n\n注意：最终答案在保存时已被截断，当前内容不完整。"
)
_CHANNEL_TRUNCATION_NOTICE = (
    "\n\n企业微信消息因长度限制已截断；"
    "完整内容请在 Mobile Web 查看任务详情。"
)


class _InvalidMessage(Exception):
    def __init__(self, error_code: str) -> None:
        self.error_code = error_code
        super().__init__(error_code)


def _format_task_timestamp(value: datetime | None) -> str:
    if value is None:
        return "未记录"
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return value.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S UTC")


def _truncate_utf8(value: str, limit: int) -> str:
    if limit <= 0:
        return ""
    pieces: list[str] = []
    total = 0
    for character in value:
        size = len(character.encode("utf-8"))
        if total + size > limit:
            break
        pieces.append(character)
        total += size
    return "".join(pieces)


def _bounded_markdown(
    header: str,
    body: str,
    *,
    stored_truncated: bool = False,
) -> str:
    if not isinstance(header, str) or not isinstance(body, str):
        raise _InvalidMessage("unsupported_message_format")
    stored_notice = _STORED_TRUNCATION_NOTICE if stored_truncated else ""
    complete = f"{header}{body}{stored_notice}"
    if len(complete.encode("utf-8")) <= WECOM_SAFE_MARKDOWN_BYTES:
        return complete

    suffix = f"{stored_notice}{_CHANNEL_TRUNCATION_NOTICE}"
    available = (
        WECOM_SAFE_MARKDOWN_BYTES
        - len(header.encode("utf-8"))
        - len(suffix.encode("utf-8"))
    )
    if available < 0:
        raise _InvalidMessage("unsupported_message_format")
    return f"{header}{_truncate_utf8(body, available)}{suffix}"


def _task_result_text(task: Task) -> tuple[str, bool]:
    if task.final_answer is not None:
        body = (
            task.final_answer
            if task.final_answer != ""
            else _EMPTY_FINAL_ANSWER_MESSAGE
        )
        return body, bool(task.final_answer_truncated)
    if isinstance(task.result_summary, str) and task.result_summary:
        return task.result_summary, False
    return _SUCCESS_FALLBACK_MESSAGE, False


def _conversation_display_title(value: str | None) -> str:
    if not isinstance(value, str):
        return "未命名对话"
    normalized = " ".join(
        "".join(
            character if ord(character) >= 32 else " "
            for character in value
        ).split()
    )
    if not normalized:
        return "未命名对话"
    if len(normalized) > 80:
        return normalized[:79] + "…"
    return normalized


def _task_scope_line(
    task: Task,
    conversation_title: str | None = None,
) -> str:
    if task.project_id is not None:
        return f"Project ID: {task.project_id}"
    return f"对话：{_conversation_display_title(conversation_title)}"


def _task_status_message(
    task: Task,
    *,
    conversation_title: str | None = None,
) -> str:
    description = _TASK_STATUS_DESCRIPTIONS.get(
        task.status,
        "未知任务状态。",
    )
    header = "\n".join(
        [
            "**任务状态**",
            f"Task ID: {task.id}",
            f"Task Status: {task.status}",
            _task_scope_line(task, conversation_title),
            f"Session ID: {task.session_id}",
            f"Created At: {_format_task_timestamp(task.created_at)}",
            f"Started At: {_format_task_timestamp(task.started_at)}",
            f"Finished At: {_format_task_timestamp(task.finished_at)}",
            f"说明：{description}",
        ]
    )
    if task.status == "succeeded":
        body, stored_truncated = _task_result_text(task)
        return _bounded_markdown(
            f"{header}\n\n结果：\n",
            body,
            stored_truncated=stored_truncated,
        )
    if task.status == "failed":
        body = (
            task.error_message
            or task.result_summary
            or "任务执行失败。"
        )
        return _bounded_markdown(f"{header}\n\n错误摘要：\n", body)
    return _bounded_markdown(f"{header}\n", "")


def _render_task_success(
    task: Task,
    *,
    conversation_title: str | None = None,
    change_summary: str | None = None,
) -> str:
    body, stored_truncated = _task_result_text(task)
    header_lines = ["任务已成功完成。"]
    if task.project_id is None:
        header_lines.append(
            _task_scope_line(task, conversation_title)
        )
    header_lines.append(f"Task ID: {task.id}")
    suffix = (
        f"\n\n文件状态变化：\n{change_summary}"
        if change_summary
        else ""
    )
    return _bounded_markdown(
        "\n".join(header_lines) + "\n\n结果：\n",
        f"{body}{suffix}",
        stored_truncated=stored_truncated,
    )


def _render_natural_language_task_created(
    task: Task,
    *,
    conversation_title: str | None = None,
    write_target: str | None = None,
) -> str:
    description = _TASK_STATUS_DESCRIPTIONS.get(task.status)
    if description is None:
        raise _InvalidMessage("unsupported_message_format")
    lines = [
        "**任务已创建**\n"
        f"Task ID: {task.id}\n"
        f"{_task_scope_line(task, conversation_title)}\n"
        f"Session ID: {task.session_id}\n"
        f"Task Status: {task.status}\n"
        f"说明：{description}\n"
    ]
    if write_target:
        write_capability = (
            "project.file_create（受控）"
            if is_controlled_project_file_create_task(task)
            else "workspace-write"
        )
        lines.append(
            f"写入能力：{write_capability}\n目标：{write_target}\n"
        )
    return _bounded_markdown(
        "".join(lines),
        "",
    )


def _change_summary(event: TaskEvent | None) -> str | None:
    if event is None or not isinstance(event.metadata_json, dict):
        return None
    metadata = event.metadata_json
    status = metadata.get("status")
    added = metadata.get("added")
    modified = metadata.get("modified")
    deleted = metadata.get("deleted")
    if (
        status not in {"complete", "incomplete"}
        or not isinstance(added, list)
        or not isinstance(modified, list)
        or not isinstance(deleted, list)
    ):
        return None
    if status != "complete":
        reason = metadata.get("reason_code")
        return (
            "核验不完整"
            + (f"（{reason}）" if isinstance(reason, str) else "")
            + "；可能仍发生部分文件变化。"
        )
    if not added and not modified and not deleted:
        return "核验完整：未检测到文件变化。"
    lines = [
        "核验完整：",
        f"新增 {len(added)}，修改 {len(modified)}，删除 {len(deleted)}",
    ]
    for label, values in (
        ("新增", added),
        ("修改", modified),
        ("删除", deleted),
    ):
        safe_paths = [
            item for item in values if isinstance(item, str)
        ][:5]
        if safe_paths:
            lines.append(f"{label}：{', '.join(safe_paths)}")
    return "\n".join(lines)


def _render_safe_message(
    claim: OutboxClaim,
    *,
    task: Task | None = None,
    conversation_title: str | None = None,
    project_name: str | None = None,
    project_root: str | None = None,
    change_summary: str | None = None,
    status_note: str | None = None,
) -> str:
    """Regenerate text from fixed templates; never transmit payload directly."""
    kind = claim.message_kind
    payload = claim.payload_summary
    if kind == "inbound_task_created":
        if claim.task_id is None:
            raise _InvalidMessage("unsupported_message_format")
        pending = _INBOUND_TASK_PENDING.format(task_id=claim.task_id)
        queued = _INBOUND_TASK_QUEUED.format(task_id=claim.task_id)
        if payload == pending:
            return pending
        if payload == queued:
            return queued
        raise _InvalidMessage("unsupported_message_format")
    if kind == "inbound_natural_language_task_created":
        if claim.task_id is None or payload is not None:
            raise _InvalidMessage("unsupported_message_format")
        if task is None or task.id != claim.task_id:
            raise _InvalidMessage("unsupported_message_format")
        return _render_natural_language_task_created(
            task,
            conversation_title=conversation_title,
            write_target=(
                f"{project_name} ({project_root})"
                if project_name and project_root
                else None
            ),
        )
    if kind in {"inbound_command_rejected", "inbound_command_failed"}:
        if claim.task_id is not None or payload not in _COMMAND_RESPONSE_TEXTS:
            raise _InvalidMessage("unsupported_message_format")
        for canonical in _COMMAND_RESPONSE_TEXTS:
            if payload == canonical:
                return canonical
        raise _InvalidMessage("unsupported_message_format")
    if kind in _TASK_EVENT_BY_KIND:
        if claim.task_id is None:
            raise _InvalidMessage("unsupported_message_format")
        expected = _TASK_EVENT_BY_KIND[kind].format(task_id=claim.task_id)
        if payload != expected:
            raise _InvalidMessage("unsupported_message_format")
        if kind == "task_succeeded":
            if task is None or task.id != claim.task_id:
                raise _InvalidMessage("unsupported_message_format")
            return _render_task_success(
                task,
                conversation_title=conversation_title,
                change_summary=change_summary,
            )
        if change_summary or status_note:
            detail_lines = []
            if status_note:
                detail_lines.append(f"\n\n说明：{status_note}")
            if change_summary:
                detail_lines.append(
                    f"\n\n文件状态变化：\n{change_summary}"
                )
            return _bounded_markdown(
                expected,
                "".join(detail_lines),
            )
        return expected
    if kind == "inbound_status_response":
        if claim.task_id is None or payload is not None:
            raise _InvalidMessage("unsupported_message_format")
        if task is None or task.id != claim.task_id:
            raise _InvalidMessage("unsupported_message_format")
        return _task_status_message(
            task,
            conversation_title=conversation_title,
        )
    if kind == "inbound_task_unavailable":
        if claim.task_id is not None or payload is not None:
            raise _InvalidMessage("unsupported_message_format")
        return _TASK_UNAVAILABLE_MESSAGE
    if kind in {
        "inbound_conversation_management",
        "inbound_project_management",
        "inbound_task_command_response",
        "inbound_chat_response",
    }:
        if (
            claim.task_id is not None
            or not isinstance(payload, str)
            or not payload.strip()
            or len(payload) > 4000
        ):
            raise _InvalidMessage("unsupported_message_format")
        return _bounded_markdown("", payload.strip())
    raise _InvalidMessage("unsupported_message_format")


class ChannelOutboxConsumer:
    def __init__(
        self,
        session_factory: Callable[[], Session],
        sender: MessageTransport,
        *,
        connector_id: UUID,
        claim_owner: str,
        lease_seconds: int = 30,
        max_attempts: int = 5,
        retry_base_seconds: int = 30,
        retry_max_seconds: int = 3600,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self.session_factory = session_factory
        self.sender = sender
        self.connector_id = connector_id
        self.claim_owner = claim_owner
        self.lease_seconds = lease_seconds
        self.max_attempts = max_attempts
        self.retry_base_seconds = retry_base_seconds
        self.retry_max_seconds = retry_max_seconds
        self.clock = clock
        self._database_task: asyncio.Task[Any] | None = None

    @staticmethod
    def _consume_task_exception(task: asyncio.Task[Any]) -> None:
        if not task.cancelled():
            task.exception()

    async def wait_for_database_idle(self) -> None:
        task = self._database_task
        if task is None:
            return
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            # Either this waiter or the task was cancelled. Retain the task
            # reference; a later operation checks done state before reuse.
            raise
        except BaseException:
            if self._database_task is task and task.done():
                self._database_task = None
            raise
        if self._database_task is task and task.done():
            self._database_task = None

    async def _database_operation(
        self,
        operation: Callable[..., Any],
        *args: Any,
    ) -> Any:
        previous = self._database_task
        if previous is not None:
            if not previous.done():
                raise RuntimeError(
                    "Previous outbox database operation is still in progress"
                )
            self._database_task = None
        task = asyncio.create_task(asyncio.to_thread(operation, *args))
        self._database_task = task
        task.add_done_callback(self._consume_task_exception)
        try:
            result = await asyncio.shield(task)
        except asyncio.CancelledError:
            # The worker thread may still commit. Retain the task until a later
            # run_once observes completion; never start a duplicate operation.
            raise
        except Exception:
            if self._database_task is task and task.done():
                self._database_task = None
            raise
        if self._database_task is task:
            self._database_task = None
        return result

    def _service(self, db: Session) -> ChannelOutboxService:
        return ChannelOutboxService(
            db,
            clock=self.clock,
            lease_seconds=self.lease_seconds,
            max_attempts=self.max_attempts,
            retry_base_seconds=self.retry_base_seconds,
            retry_max_seconds=self.retry_max_seconds,
        )

    def _claim(self) -> OutboxClaim | None:
        with self.session_factory() as db:
            return self._service(db).claim_next(
                self.connector_id,
                owner=self.claim_owner,
            )

    def _validate(
        self,
        claim: OutboxClaim,
    ) -> tuple[_ValidatedDelivery | None, str | None, bool]:
        """Return delivery, permanent failure code, or stale flag."""
        with self.session_factory() as db:
            outbox = db.get(ChannelOutboxMessage, claim.outbox_id)
            now = self.clock()
            if (
                outbox is None
                or outbox.status != "sending"
                or outbox.claim_owner != claim.claim_owner
                or outbox.claim_token != claim.claim_token
                or outbox.lease_expires_at is None
                or outbox.lease_expires_at <= now
                or outbox.connector_id != claim.connector_id
                or outbox.identity_id != claim.identity_id
            ):
                return None, None, True
            if outbox.message_type != "markdown":
                return None, "unsupported_message_format", False

            connector = db.get(ChannelConnector, claim.connector_id)
            if (
                connector is None
                or connector.channel_type != "wecom"
                or not connector.enabled
            ):
                return None, "connector_disabled", False

            identity = db.get(ChannelIdentity, claim.identity_id)
            if identity is None or identity.connector_id != connector.id:
                return None, "recipient_revoked", False
            if identity.revoked_at is not None:
                return None, "recipient_revoked", False
            if not identity.enabled:
                return None, "identity_disabled", False

            user = db.get(User, identity.user_id)
            if user is None or user.status != "active":
                return None, "recipient_inactive", False

            task: Task | None = None
            conversation_title = None
            project_name = None
            project_root = None
            change_summary = None
            status_note = None
            if claim.message_kind in {
                "task_succeeded",
                "task_failed",
                "task_cancelled",
                "task_timed_out",
                "task_interrupted",
                "inbound_status_response",
                "inbound_natural_language_task_created",
            }:
                if claim.task_id is None:
                    return None, "unsupported_message_format", False
                task = db.get(Task, claim.task_id)
                if task is None or task.user_id != identity.user_id:
                    return None, "unsupported_message_format", False
                if task.project_id is None:
                    remote_session = db.get(
                        SessionRecord,
                        task.session_id,
                    )
                    if (
                        remote_session is not None
                        and remote_session.user_id == task.user_id
                        and remote_session.conversation_id is not None
                    ):
                        conversation = db.get(
                            Conversation,
                            remote_session.conversation_id,
                        )
                        if (
                            conversation is not None
                            and conversation.user_id == task.user_id
                        ):
                            conversation_title = conversation.title
                elif is_project_write_task(task):
                    project = db.get(Project, task.project_id)
                    if project is not None and project.owner_id == task.user_id:
                        project_name = project.name
                        project_root = project.root_path
                change_event = db.scalar(
                    select(TaskEvent)
                    .where(
                        TaskEvent.task_id == task.id,
                        TaskEvent.event_type
                        == "task.filesystem_changes",
                    )
                    .order_by(TaskEvent.sequence.desc())
                    .limit(1)
                )
                change_summary = _change_summary(change_event)
                if claim.message_kind == "task_cancelled":
                    cancel_event = db.scalar(
                        select(TaskEvent)
                        .where(
                            TaskEvent.task_id == task.id,
                            TaskEvent.event_type.in_(
                                {
                                    "task.cancel_requested",
                                    "task.write_gate_closed",
                                }
                            ),
                        )
                        .order_by(TaskEvent.sequence.desc())
                        .limit(1)
                    )
                    cancel_metadata = (
                        cancel_event.metadata_json
                        if cancel_event is not None
                        else None
                    )
                    if (
                        isinstance(cancel_metadata, dict)
                        and (
                            cancel_metadata.get("reason_code")
                            == "project_write_gate_closed"
                            or cancel_event.event_type
                            == "task.write_gate_closed"
                        )
                    ):
                        status_note = (
                            "Runtime Write Gate 已关闭，"
                            "Project 写入任务已取消。"
                        )
                if claim.message_kind in {
                    "task_succeeded",
                    "inbound_natural_language_task_created",
                }:
                    link_id = db.scalar(
                        select(ChannelTaskLink.id).where(
                            ChannelTaskLink.task_id == task.id,
                            ChannelTaskLink.connector_id == connector.id,
                            ChannelTaskLink.identity_id == identity.id,
                        )
                    )
                    if link_id is None:
                        return None, "unsupported_message_format", False
            elif claim.message_kind == "inbound_task_unavailable":
                if claim.task_id is not None:
                    return None, "unsupported_message_format", False
            try:
                safe_text = _render_safe_message(
                    claim,
                    task=task,
                    conversation_title=conversation_title,
                    project_name=project_name,
                    project_root=project_root,
                    change_summary=change_summary,
                    status_note=status_note,
                )
            except _InvalidMessage as error:
                return None, error.error_code, False
            return _ValidatedDelivery(
                userid=identity.platform_user_id,
                safe_text=safe_text,
            ), None, False

    def _mark_failed(self, claim: OutboxClaim, error_code: str) -> bool:
        with self.session_factory() as db:
            return self._service(db).mark_failed(
                claim.outbox_id,
                owner=claim.claim_owner,
                claim_token=claim.claim_token,
                error_code=error_code,
            )

    def _mark_delivery_unknown(self, claim: OutboxClaim) -> bool:
        return self._mark_failed(claim, "delivery_unknown")

    def _mark_sent(self, claim: OutboxClaim, platform_request_id: str | None) -> bool:
        with self.session_factory() as db:
            return self._service(db).mark_sent(
                claim.outbox_id,
                owner=claim.claim_owner,
                claim_token=claim.claim_token,
                platform_request_id=platform_request_id,
            )

    def _schedule_retry(self, claim: OutboxClaim, error_code: str) -> bool:
        with self.session_factory() as db:
            return self._service(db).schedule_retry(
                claim.outbox_id,
                owner=claim.claim_owner,
                claim_token=claim.claim_token,
                error_code=error_code,
            )

    async def run_once(self) -> ConsumerResult:
        if self.sender.requires_reset or not self.sender.is_connected:
            return ConsumerResult(outcome="transport_unavailable")
        claim = await self._database_operation(self._claim)
        if claim is None:
            return ConsumerResult(outcome="idle")

        delivery, failure_code, stale = await self._database_operation(
            self._validate,
            claim,
        )
        if stale:
            return ConsumerResult(
                outcome="stale_claim",
                outbox_id=claim.outbox_id,
            )
        if failure_code is not None:
            updated = await self._database_operation(
                self._mark_failed,
                claim,
                failure_code,
            )
            return ConsumerResult(
                outcome="failed" if updated else "stale_claim",
                outbox_id=claim.outbox_id,
                error_code=failure_code,
            )
        if delivery is None:
            raise RuntimeError("Outbox validation returned no delivery")

        try:
            receipt = await self.sender.send_markdown(
                delivery.userid,
                delivery.safe_text,
            )
        except SenderError as error:
            if error.delivery_unknown:
                updated = await self._database_operation(
                    self._mark_delivery_unknown,
                    claim,
                )
                return ConsumerResult(
                    outcome=(
                        "delivery_unknown" if updated else "stale_claim"
                    ),
                    outbox_id=claim.outbox_id,
                    error_code="delivery_unknown",
                )
            if error.retryable:
                updated = await self._database_operation(
                    self._schedule_retry,
                    claim,
                    error.error_code,
                )
                return ConsumerResult(
                    outcome="retry_scheduled" if updated else "stale_claim",
                    outbox_id=claim.outbox_id,
                    error_code=error.error_code,
                )
            updated = await self._database_operation(
                self._mark_failed,
                claim,
                error.error_code,
            )
            return ConsumerResult(
                outcome="failed" if updated else "stale_claim",
                outbox_id=claim.outbox_id,
                error_code=error.error_code,
            )
        except Exception:
            # Unknown sender/programming failures are terminal and never retried.
            updated = await self._database_operation(
                self._mark_failed,
                claim,
                "unknown_platform_error",
            )
            return ConsumerResult(
                outcome="failed" if updated else "stale_claim",
                outbox_id=claim.outbox_id,
                error_code="unknown_platform_error",
            )

        if not receipt.success:
            updated = await self._database_operation(
                self._mark_failed,
                claim,
                "unknown_platform_error",
            )
            return ConsumerResult(
                outcome="failed" if updated else "stale_claim",
                outbox_id=claim.outbox_id,
                error_code="unknown_platform_error",
            )
        updated = await self._database_operation(
            self._mark_sent,
            claim,
            receipt.platform_request_id,
        )
        return ConsumerResult(
            outcome="sent" if updated else "stale_claim",
            outbox_id=claim.outbox_id,
            platform_request_id=receipt.platform_request_id,
        )
