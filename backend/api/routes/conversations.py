"""Conversation and message endpoints."""

from typing import Literal
from uuid import UUID

from fastapi import APIRouter, Depends, Query, Response, status
from sqlalchemy.orm import Session

from backend.api.csrf import require_csrf
from backend.api.dependencies import get_current_user
from backend.schemas.conversation import (
    ConversationChannelBindingCreate,
    ConversationChannelBindingRead,
    ConversationCreate,
    ConversationMessageCreate,
    ConversationMessageRead,
    ConversationRead,
    ConversationTurnRead,
)
from backend.services.conversation_message_service import (
    ConversationMessageService,
)
from backend.services.conversation_channel_binding_service import (
    ConversationChannelBindingService,
)
from backend.services.conversation_service import ConversationService
from backend.storage.database import get_db
from backend.storage.models import User

router = APIRouter(
    prefix="/api/conversations",
    tags=["conversations"],
    dependencies=[Depends(require_csrf)],
)


@router.post(
    "",
    response_model=ConversationRead,
    status_code=status.HTTP_201_CREATED,
)
def create_conversation(
    payload: ConversationCreate,
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user),
):
    return ConversationService(db).create(user, title=payload.title)


@router.get("", response_model=list[ConversationRead])
def list_conversations(
    offset: int = Query(0, ge=0),
    limit: int = Query(50, ge=1, le=100),
    conversation_status: Literal["active", "archived"] | None = Query(
        None,
        alias="status",
    ),
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user),
):
    return ConversationService(db).list(
        user,
        offset=offset,
        limit=limit,
        status=conversation_status,
    )


@router.get("/{conversation_id}", response_model=ConversationRead)
def get_conversation(
    conversation_id: UUID,
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user),
):
    return ConversationService(db).get(user, conversation_id)


@router.post("/{conversation_id}/archive", response_model=ConversationRead)
def archive_conversation(
    conversation_id: UUID,
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user),
):
    return ConversationService(db).archive(user, conversation_id)


@router.post(
    "/{conversation_id}/channel-bindings",
    response_model=ConversationChannelBindingRead,
    status_code=status.HTTP_201_CREATED,
)
def create_conversation_channel_binding(
    conversation_id: UUID,
    payload: ConversationChannelBindingCreate,
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user),
):
    return ConversationChannelBindingService(db).create(
        user,
        conversation_id,
        connector_id=payload.connector_id,
        identity_id=payload.identity_id,
    )


@router.get(
    "/{conversation_id}/channel-bindings",
    response_model=list[ConversationChannelBindingRead],
)
def list_conversation_channel_bindings(
    conversation_id: UUID,
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user),
):
    return ConversationChannelBindingService(db).list(
        user,
        conversation_id,
    )


@router.post(
    "/{conversation_id}/channel-bindings/{binding_id}/revoke",
    response_model=ConversationChannelBindingRead,
)
def revoke_conversation_channel_binding(
    conversation_id: UUID,
    binding_id: UUID,
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user),
):
    return ConversationChannelBindingService(db).revoke(
        user,
        conversation_id,
        binding_id,
    )


@router.get(
    "/{conversation_id}/messages",
    response_model=list[ConversationMessageRead],
)
def list_conversation_messages(
    conversation_id: UUID,
    after_sequence: int = Query(0, ge=0),
    limit: int = Query(200, ge=1, le=200),
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user),
):
    return ConversationMessageService(db).list_messages(
        user,
        conversation_id,
        after_sequence=after_sequence,
        limit=limit,
    )


@router.post(
    "/{conversation_id}/messages",
    response_model=ConversationTurnRead,
    status_code=status.HTTP_201_CREATED,
)
def append_conversation_message(
    conversation_id: UUID,
    payload: ConversationMessageCreate,
    response: Response,
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user),
):
    result = ConversationMessageService(db).append_user_message(
        user,
        conversation_id,
        project_id=payload.project_id,
        session_id=payload.session_id,
        content=payload.content,
        client_message_id=payload.client_message_id,
    )
    response.status_code = (
        status.HTTP_201_CREATED
        if result.created
        else status.HTTP_200_OK
    )
    return result
