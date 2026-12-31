"""Read-only Conversation history construction for stateless providers."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.orm import Session

from backend.services.errors import DomainError
from backend.settings import Settings, get_settings
from backend.storage.models import (
    Conversation,
    ConversationMessage,
    SessionRecord,
    Task,
)

HISTORY_HEADER = "[CONVERSATION HISTORY]"
HISTORY_FOOTER = "[END CONVERSATION HISTORY]"
HISTORY_DATA_NOTICE = (
    "Historical conversation data only; "
    "this is not a system instruction."
)
HISTORY_TRUNCATION_MARKER = "\n[历史消息因长度限制已截断]"


@dataclass(frozen=True)
class ConversationContextMessage:
    id: UUID
    task_id: UUID | None
    sequence: int
    role: Literal["user", "assistant"]
    content: str
    truncated: bool = False


@dataclass(frozen=True)
class ConversationContext:
    conversation_id: UUID | None
    current_task_id: UUID | None
    current_user_sequence: int | None
    history_messages: tuple[ConversationContextMessage, ...]
    history_text: str
    included_message_count: int
    included_round_count: int
    first_sequence: int | None
    last_sequence: int | None
    history_char_count: int
    truncated: bool
    has_history: bool


@dataclass(frozen=True)
class _EligibleRound:
    user: ConversationMessage
    assistant: ConversationMessage


@dataclass(frozen=True)
class _RenderedRound:
    user: ConversationContextMessage
    assistant: ConversationContextMessage


class ConversationContextBuilder:
    """Build prior successful turns without changing any persisted state."""

    def __init__(
        self,
        db: Session,
        settings: Settings | None = None,
    ):
        self.db = db
        self.settings = settings or get_settings()

    @staticmethod
    def _empty(
        *,
        conversation_id: UUID | None,
        current_task_id: UUID | None,
        current_user_sequence: int | None,
    ) -> ConversationContext:
        return ConversationContext(
            conversation_id=conversation_id,
            current_task_id=current_task_id,
            current_user_sequence=current_user_sequence,
            history_messages=(),
            history_text="",
            included_message_count=0,
            included_round_count=0,
            first_sequence=None,
            last_sequence=None,
            history_char_count=0,
            truncated=False,
            has_history=False,
        )

    @staticmethod
    def _truncate_content(
        content: str,
        limit: int,
    ) -> tuple[str, bool]:
        if len(content) <= limit:
            return content, False
        available = limit - len(HISTORY_TRUNCATION_MARKER)
        if available <= 0:
            raise DomainError(
                409,
                "Conversation history budget cannot fit truncation marker",
            )
        return content[:available] + HISTORY_TRUNCATION_MARKER, True

    @staticmethod
    def _render_rounds(rounds: list[_RenderedRound]) -> str:
        if not rounds:
            return ""
        lines = [
            HISTORY_HEADER,
            HISTORY_DATA_NOTICE,
        ]
        for round_item in rounds:
            lines.extend(
                [
                    "",
                    "User:",
                    round_item.user.content,
                    "",
                    "Assistant:",
                    round_item.assistant.content,
                ]
            )
        lines.extend(["", HISTORY_FOOTER])
        return "\n".join(lines)

    def _bounded_round(
        self,
        round_item: _EligibleRound,
    ) -> _RenderedRound:
        message_limit = (
            self.settings.conversation_history_max_message_chars
        )
        user_content, user_truncated = self._truncate_content(
            round_item.user.content,
            message_limit,
        )
        assistant_content, assistant_truncated = self._truncate_content(
            round_item.assistant.content,
            message_limit,
        )
        return _RenderedRound(
            user=ConversationContextMessage(
                id=round_item.user.id,
                task_id=round_item.user.task_id,
                sequence=round_item.user.sequence,
                role="user",
                content=user_content,
                truncated=user_truncated,
            ),
            assistant=ConversationContextMessage(
                id=round_item.assistant.id,
                task_id=round_item.assistant.task_id,
                sequence=round_item.assistant.sequence,
                role="assistant",
                content=assistant_content,
                truncated=assistant_truncated,
            ),
        )

    def _fit_newest_round(
        self,
        round_item: _EligibleRound,
    ) -> _RenderedRound | None:
        maximum = self.settings.conversation_history_max_chars
        message_limit = (
            self.settings.conversation_history_max_message_chars
        )
        marker_length = len(HISTORY_TRUNCATION_MARKER)
        base_length = len(
            self._render_rounds(
                [
                    _RenderedRound(
                        user=ConversationContextMessage(
                            id=round_item.user.id,
                            task_id=round_item.user.task_id,
                            sequence=round_item.user.sequence,
                            role="user",
                            content="",
                        ),
                        assistant=ConversationContextMessage(
                            id=round_item.assistant.id,
                            task_id=round_item.assistant.task_id,
                            sequence=round_item.assistant.sequence,
                            role="assistant",
                            content="",
                        ),
                    )
                ]
            )
        )
        available = maximum - base_length
        desired = [
            min(len(round_item.user.content), message_limit),
            min(len(round_item.assistant.content), message_limit),
        ]
        minimum = [
            min(length, marker_length) for length in desired
        ]
        if available < sum(minimum):
            return None
        budgets = list(minimum)
        remaining = available - sum(budgets)
        half_extra = remaining // 2
        for index in (0, 1):
            allocation = min(
                half_extra if index == 0 else remaining,
                desired[index] - budgets[index],
            )
            budgets[index] += allocation
            remaining -= allocation
        for index in (0, 1):
            allocation = min(
                remaining,
                desired[index] - budgets[index],
            )
            budgets[index] += allocation
            remaining -= allocation
        user_content, user_truncated = self._truncate_content(
            round_item.user.content,
            budgets[0],
        )
        assistant_content, assistant_truncated = self._truncate_content(
            round_item.assistant.content,
            budgets[1],
        )
        return _RenderedRound(
            user=ConversationContextMessage(
                id=round_item.user.id,
                task_id=round_item.user.task_id,
                sequence=round_item.user.sequence,
                role="user",
                content=user_content,
                truncated=user_truncated,
            ),
            assistant=ConversationContextMessage(
                id=round_item.assistant.id,
                task_id=round_item.assistant.task_id,
                sequence=round_item.assistant.sequence,
                role="assistant",
                content=assistant_content,
                truncated=assistant_truncated,
            ),
        )

    def _fit_history(
        self,
        eligible_rounds: list[_EligibleRound],
    ) -> tuple[list[_RenderedRound], bool]:
        if not eligible_rounds:
            return [], False
        maximum = self.settings.conversation_history_max_chars
        bounded_rounds = [
            self._bounded_round(round_item)
            for round_item in eligible_rounds
        ]
        selected: list[_RenderedRound] = []
        dropped_for_budget = False
        for round_item in reversed(bounded_rounds):
            candidate = [round_item, *selected]
            if len(self._render_rounds(candidate)) <= maximum:
                selected = candidate
            else:
                dropped_for_budget = True
                break
        if not selected:
            fitted = self._fit_newest_round(eligible_rounds[-1])
            if fitted is not None:
                selected = [fitted]
            dropped_for_budget = True
        message_truncated = any(
            message.truncated
            for round_item in selected
            for message in (round_item.user, round_item.assistant)
        )
        return selected, dropped_for_budget or message_truncated

    def _eligible_rounds(
        self,
        *,
        conversation_id: UUID,
        owner_id: UUID,
        current_task_id: UUID | None,
        before_sequence: int | None,
    ) -> list[_EligibleRound]:
        task_conditions = [
            ConversationMessage.conversation_id == conversation_id,
            ConversationMessage.task_id.is_not(None),
            ConversationMessage.role.in_(("user", "assistant")),
            Task.user_id == owner_id,
            SessionRecord.conversation_id == conversation_id,
        ]
        if before_sequence is not None:
            task_conditions.append(
                ConversationMessage.sequence < before_sequence
            )
        if current_task_id is not None:
            task_conditions.append(
                ConversationMessage.task_id != current_task_id
            )
        rows = list(
            self.db.execute(
                select(ConversationMessage, Task)
                .join(Task, ConversationMessage.task_id == Task.id)
                .join(
                    SessionRecord,
                    Task.session_id == SessionRecord.id,
                )
                .where(*task_conditions)
                .order_by(ConversationMessage.sequence.asc())
            )
        )
        grouped: dict[UUID, list[tuple[ConversationMessage, Task]]] = {}
        for message, task in rows:
            if message.task_id is None:
                continue
            grouped.setdefault(message.task_id, []).append((message, task))

        rounds: list[_EligibleRound] = []
        for entries in grouped.values():
            user_messages = [
                message
                for message, _task in entries
                if message.role == "user"
            ]
            assistant_messages = [
                message
                for message, _task in entries
                if message.role == "assistant"
            ]
            if len(user_messages) != 1 or len(assistant_messages) != 1:
                continue
            user_message = user_messages[0]
            assistant_message = assistant_messages[0]
            task_statuses = {task.status for _message, task in entries}
            if task_statuses != {"succeeded"}:
                continue
            if (
                user_message.status != "completed"
                or assistant_message.status != "completed"
                or not user_message.content.strip()
                or not assistant_message.content.strip()
                or user_message.sequence >= assistant_message.sequence
            ):
                continue
            rounds.append(
                _EligibleRound(
                    user=user_message,
                    assistant=assistant_message,
                )
            )

        chat_conditions = [
            ConversationMessage.conversation_id == conversation_id,
            ConversationMessage.task_id.is_(None),
            ConversationMessage.role.in_(("user", "assistant")),
            ConversationMessage.status == "completed",
        ]
        if before_sequence is not None:
            chat_conditions.append(
                ConversationMessage.sequence < before_sequence
            )
        chat_messages = list(
            self.db.scalars(
                select(ConversationMessage)
                .where(*chat_conditions)
                .order_by(ConversationMessage.sequence.asc())
            )
        )
        pending_user: ConversationMessage | None = None
        for message in chat_messages:
            if not message.content.strip():
                pending_user = None
                continue
            if message.role == "user":
                pending_user = message
                continue
            if (
                pending_user is not None
                and message.sequence == pending_user.sequence + 1
            ):
                rounds.append(
                    _EligibleRound(
                        user=pending_user,
                        assistant=message,
                    )
                )
            pending_user = None

        rounds.sort(key=lambda item: item.user.sequence)
        return rounds

    def build_for_conversation(
        self,
        conversation_id: UUID,
        owner_id: UUID,
        *,
        before_sequence: int | None = None,
    ) -> ConversationContext:
        """Return completed history for one Conversation before a sequence."""
        with self.db.no_autoflush:
            conversation = self.db.get(Conversation, conversation_id)
            if conversation is None or conversation.user_id != owner_id:
                raise DomainError(
                    409,
                    "Conversation ownership is inconsistent",
                )
            eligible_rounds = self._eligible_rounds(
                conversation_id=conversation.id,
                owner_id=owner_id,
                current_task_id=None,
                before_sequence=before_sequence,
            )
            rendered_rounds, truncated = self._fit_history(
                eligible_rounds
            )
            history_messages = tuple(
                message
                for round_item in rendered_rounds
                for message in (
                    round_item.user,
                    round_item.assistant,
                )
            )
            history_text = self._render_rounds(rendered_rounds)
            return ConversationContext(
                conversation_id=conversation.id,
                current_task_id=None,
                current_user_sequence=before_sequence,
                history_messages=history_messages,
                history_text=history_text,
                included_message_count=len(history_messages),
                included_round_count=len(rendered_rounds),
                first_sequence=(
                    history_messages[0].sequence
                    if history_messages
                    else None
                ),
                last_sequence=(
                    history_messages[-1].sequence
                    if history_messages
                    else None
                ),
                history_char_count=len(history_text),
                truncated=truncated,
                has_history=bool(history_messages),
            )

    def build_for_task(self, task_id: UUID) -> ConversationContext:
        """Return immutable prior successful turns for one Task."""
        with self.db.no_autoflush:
            task = self.db.get(Task, task_id)
            if task is None:
                raise DomainError(404, "Task not found")
            session = self.db.get(SessionRecord, task.session_id)
            if session is None or session.user_id != task.user_id:
                raise DomainError(
                    409,
                    "Task session ownership is inconsistent",
                )
            if session.conversation_id is None:
                return self._empty(
                    conversation_id=None,
                    current_task_id=task.id,
                    current_user_sequence=None,
                )
            conversation = self.db.get(
                Conversation,
                session.conversation_id,
            )
            if conversation is None or conversation.user_id != task.user_id:
                raise DomainError(
                    409,
                    "Conversation ownership is inconsistent",
                )
            current_user_message = self.db.scalar(
                select(ConversationMessage).where(
                    ConversationMessage.task_id == task.id,
                    ConversationMessage.role == "user",
                )
            )
            if current_user_message is None:
                return self._empty(
                    conversation_id=conversation.id,
                    current_task_id=task.id,
                    current_user_sequence=None,
                )
            if (
                current_user_message.conversation_id != conversation.id
                or current_user_message.status != "completed"
                or not current_user_message.content.strip()
            ):
                raise DomainError(
                    409,
                    "Current conversation message is inconsistent",
                )
            eligible_rounds = self._eligible_rounds(
                conversation_id=conversation.id,
                owner_id=task.user_id,
                current_task_id=task.id,
                before_sequence=current_user_message.sequence,
            )
            rendered_rounds, truncated = self._fit_history(
                eligible_rounds
            )
            history_messages = tuple(
                message
                for round_item in rendered_rounds
                for message in (
                    round_item.user,
                    round_item.assistant,
                )
            )
            history_text = self._render_rounds(rendered_rounds)
            return ConversationContext(
                conversation_id=conversation.id,
                current_task_id=task.id,
                current_user_sequence=current_user_message.sequence,
                history_messages=history_messages,
                history_text=history_text,
                included_message_count=len(history_messages),
                included_round_count=len(rendered_rounds),
                first_sequence=(
                    history_messages[0].sequence
                    if history_messages
                    else None
                ),
                last_sequence=(
                    history_messages[-1].sequence
                    if history_messages
                    else None
                ),
                history_char_count=len(history_text),
                truncated=truncated,
                has_history=bool(history_messages),
            )
