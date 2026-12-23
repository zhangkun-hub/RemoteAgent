"""Owner-scoped direct bindings between WeCom identities and conversations."""

from __future__ import annotations

from uuid import UUID

from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from backend.services.db import transaction
from backend.services.errors import DomainError
from backend.storage.models import (
    ChannelConnector,
    ChannelIdentity,
    Conversation,
    ConversationChannelBinding,
    User,
)
from backend.storage.models.base import utc_now


class ConversationChannelBindingService:
    def __init__(self, db: Session):
        self.db = db

    def _get_owned_conversation(
        self,
        user: User,
        conversation_id: UUID,
        *,
        lock: bool = False,
        require_active: bool = False,
    ) -> Conversation:
        query = select(Conversation).where(
            Conversation.id == conversation_id,
            Conversation.user_id == user.id,
        )
        if lock:
            self.db.execute(
                update(Conversation)
                .where(
                    Conversation.id == conversation_id,
                    Conversation.user_id == user.id,
                )
                .values(updated_at=Conversation.updated_at)
            )
            query = query.execution_options(populate_existing=True)
        conversation = self.db.scalar(query)
        if conversation is None:
            raise DomainError(404, "Conversation not found")
        if require_active and conversation.status != "active":
            raise DomainError(409, "Conversation is not active")
        return conversation

    def create(
        self,
        user: User,
        conversation_id: UUID,
        *,
        connector_id: UUID,
        identity_id: UUID,
    ) -> ConversationChannelBinding:
        try:
            with transaction(self.db):
                conversation = self._get_owned_conversation(
                    user,
                    conversation_id,
                    lock=True,
                    require_active=True,
                )
                connector = self.db.scalar(
                    select(ChannelConnector).where(
                        ChannelConnector.id == connector_id
                    )
                )
                if connector is None:
                    raise DomainError(404, "Channel connector not found")
                if not connector.enabled:
                    raise DomainError(409, "Channel connector is disabled")
                if connector.channel_type != "wecom":
                    raise DomainError(
                        409,
                        "Unsupported channel connector type",
                    )
                identity = self.db.scalar(
                    select(ChannelIdentity)
                    .where(ChannelIdentity.id == identity_id)
                    .execution_options(populate_existing=True)
                )
                if (
                    identity is None
                    or identity.connector_id != connector.id
                    or identity.user_id != user.id
                    or identity.user_id != conversation.user_id
                    or not identity.enabled
                    or identity.revoked_at is not None
                ):
                    raise DomainError(
                        409,
                        "Channel identity is unavailable for this conversation",
                    )
                active = self.db.scalar(
                    select(ConversationChannelBinding.id).where(
                        ConversationChannelBinding.connector_id
                        == connector.id,
                        ConversationChannelBinding.identity_id
                        == identity.id,
                        ConversationChannelBinding.status == "active",
                        ConversationChannelBinding.conversation_type
                        == "direct",
                    )
                )
                if active is not None:
                    raise DomainError(
                        409,
                        "Channel identity already has an active binding",
                    )
                binding = ConversationChannelBinding(
                    conversation_id=conversation.id,
                    connector_id=connector.id,
                    identity_id=identity.id,
                    external_conversation_id=None,
                    conversation_type="direct",
                    status="active",
                )
                self.db.add(binding)
                self.db.flush()
        except IntegrityError as exc:
            raise DomainError(
                409,
                "Channel identity already has an active binding",
            ) from exc
        return binding

    def list(
        self,
        user: User,
        conversation_id: UUID,
    ) -> list[ConversationChannelBinding]:
        conversation = self._get_owned_conversation(
            user,
            conversation_id,
        )
        return list(
            self.db.scalars(
                select(ConversationChannelBinding)
                .where(
                    ConversationChannelBinding.conversation_id
                    == conversation.id
                )
                .order_by(
                    ConversationChannelBinding.created_at.asc(),
                    ConversationChannelBinding.id.asc(),
                )
            )
        )

    def revoke(
        self,
        user: User,
        conversation_id: UUID,
        binding_id: UUID,
    ) -> ConversationChannelBinding:
        with transaction(self.db):
            conversation = self._get_owned_conversation(
                user,
                conversation_id,
                lock=True,
            )
            binding = self.db.scalar(
                select(ConversationChannelBinding)
                .where(
                    ConversationChannelBinding.id == binding_id,
                    ConversationChannelBinding.conversation_id
                    == conversation.id,
                )
                .execution_options(populate_existing=True)
            )
            if binding is None:
                raise DomainError(404, "Conversation channel binding not found")
            if binding.status != "archived":
                binding.status = "archived"
                binding.updated_at = utc_now()
                self.db.flush()
        return binding
