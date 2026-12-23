"""User-owned Conversation management."""

from __future__ import annotations

from uuid import UUID

from sqlalchemy import func, select, update
from sqlalchemy.orm import Session

from backend.services.db import transaction
from backend.services.errors import DomainError
from backend.storage.models import Conversation, ConversationMessage, Task, User
from backend.storage.models.base import utc_now

ACTIVE_TASK_STATUSES = ("pending_approval", "queued", "running")


class ConversationService:
    def __init__(self, db: Session):
        self.db = db

    def create(self, user: User, *, title: str | None = None) -> Conversation:
        if user.status != "active":
            raise DomainError(403, "User is inactive")
        if title is not None:
            if not isinstance(title, str):
                raise DomainError(422, "Conversation title must be a string or null")
            if len(title) > 200:
                raise DomainError(422, "Conversation title is too long")
            title = title.strip() or None
        with transaction(self.db):
            conversation = Conversation(
                user_id=user.id,
                title=title,
                status="active",
            )
            self.db.add(conversation)
            self.db.flush()
        return conversation

    def list(
        self,
        user: User,
        *,
        offset: int,
        limit: int,
        status: str | None = None,
    ) -> list[Conversation]:
        if offset < 0 or limit < 1 or limit > 100:
            raise DomainError(422, "Invalid conversation pagination")
        if status is not None and status not in {"active", "archived"}:
            raise DomainError(422, "Unsupported conversation status")
        query = select(Conversation).where(Conversation.user_id == user.id)
        if status is not None:
            query = query.where(Conversation.status == status)
        query = query.order_by(
            func.coalesce(
                Conversation.last_message_at,
                Conversation.created_at,
            ).desc(),
            Conversation.id.asc(),
        )
        return list(self.db.scalars(query.offset(offset).limit(limit)))

    def get(self, user: User, conversation_id: UUID) -> Conversation:
        item = self.db.scalar(
            select(Conversation).where(
                Conversation.id == conversation_id,
                Conversation.user_id == user.id,
            )
        )
        if item is None:
            raise DomainError(404, "Conversation not found")
        return item

    def archive(self, user: User, conversation_id: UUID) -> Conversation:
        with transaction(self.db):
            self.db.execute(
                update(Conversation)
                .where(
                    Conversation.id == conversation_id,
                    Conversation.user_id == user.id,
                    Conversation.status == "active",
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
            if conversation.status == "archived":
                return conversation

            pending_assistant = self.db.scalar(
                select(ConversationMessage.id)
                .where(
                    ConversationMessage.conversation_id == conversation.id,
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
                    ConversationMessage.conversation_id == conversation.id,
                    Task.status.in_(ACTIVE_TASK_STATUSES),
                )
                .limit(1)
            )
            if pending_assistant is not None or active_task is not None:
                raise DomainError(409, "conversation_busy")

            conversation.status = "archived"
            conversation.updated_at = utc_now()
            self.db.flush()
        return conversation
