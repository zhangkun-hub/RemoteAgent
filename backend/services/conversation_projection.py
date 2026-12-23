"""Deterministic Task-to-assistant-message terminal projection."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from sqlalchemy import select, update
from sqlalchemy.orm import Session

from backend.storage.models import Conversation, ConversationMessage, Task
from backend.storage.models.base import utc_now

ASSISTANT_CONTENT_LIMIT = 100_000

_TERMINAL_MAPPING = {
    "succeeded": ("completed", "任务已成功完成。", None),
    "failed": ("failed", "任务执行失败。", "task_failed"),
    "timed_out": ("failed", "任务执行超时。", "task_timed_out"),
    "interrupted": ("failed", "任务执行中断。", "task_interrupted"),
    "cancelled": ("cancelled", "任务已取消。", "task_cancelled"),
}


@dataclass(frozen=True)
class AssistantProjection:
    status: str
    content: str
    metadata: dict[str, Any]


def _bounded_content(value: str, fallback: str) -> str:
    normalized = value.strip()
    if not normalized:
        normalized = fallback
    return normalized[:ASSISTANT_CONTENT_LIMIT]


def projection_for_terminal_task(task: Task) -> AssistantProjection | None:
    """Map a terminal Task to a safe, deterministic assistant message."""
    mapped = _TERMINAL_MAPPING.get(task.status)
    if mapped is None:
        return None
    status, fallback, error_code = mapped

    if task.status == "succeeded":
        if isinstance(task.final_answer, str):
            content = _bounded_content(task.final_answer, "最终答案为空。")
        elif isinstance(task.result_summary, str) and task.result_summary.strip():
            content = _bounded_content(
                task.result_summary,
                "任务已成功完成。",
            )
        else:
            content = fallback
    else:
        content = fallback

    metadata: dict[str, Any] = {"task_status": task.status}
    if error_code is not None:
        metadata["error_code"] = error_code
    return AssistantProjection(status=status, content=content, metadata=metadata)


def project_task_assistant_message(db: Session, task: Task) -> bool:
    """CAS-update the task's pending assistant message when one exists."""
    projection = projection_for_terminal_task(task)
    if projection is None:
        return False
    conversation_id = db.scalar(
        select(ConversationMessage.conversation_id).where(
            ConversationMessage.task_id == task.id,
            ConversationMessage.role == "assistant",
        )
    )
    now = utc_now()
    result = db.execute(
        update(ConversationMessage)
        .where(
            ConversationMessage.task_id == task.id,
            ConversationMessage.role == "assistant",
            ConversationMessage.status == "pending",
        )
        .values(
            status=projection.status,
            content=projection.content,
            metadata_json=projection.metadata,
            updated_at=now,
        )
    )
    if result.rowcount == 1 and conversation_id is not None:
        db.execute(
            update(Conversation)
            .where(Conversation.id == conversation_id)
            .values(last_message_at=now, updated_at=now)
        )
    return result.rowcount == 1
