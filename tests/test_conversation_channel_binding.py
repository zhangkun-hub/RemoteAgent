from uuid import uuid4

import pytest

from backend.services.conversation_channel_binding_service import (
    ConversationChannelBindingService,
)
from backend.services.conversation_service import ConversationService
from backend.services.errors import DomainError
from backend.storage.models import (
    ChannelConnector,
    ChannelIdentity,
    ConversationChannelBinding,
)


def _records(db, user, other_user):
    connector = ChannelConnector(
        channel_type="wecom",
        enabled=True,
        bot_id=f"bot-{uuid4().hex}",
        secret_target=f"RemoteAgent/Channels/WeCom/{uuid4()}",
    )
    db.add(connector)
    db.flush()
    identity = ChannelIdentity(
        connector_id=connector.id,
        platform_user_id=f"platform-user-{uuid4().hex}",
        user_id=user.id,
    )
    foreign_identity = ChannelIdentity(
        connector_id=connector.id,
        platform_user_id=f"foreign-user-{uuid4().hex}",
        user_id=other_user.id,
    )
    db.add_all([identity, foreign_identity])
    db.commit()
    conversation = ConversationService(db).create(
        user,
        title="Bound conversation",
    )
    return (
        connector,
        identity,
        foreign_identity,
        conversation,
    )


def test_binding_create_list_revoke_and_rebind(db, user, other_user):
    connector, identity, foreign_identity, conversation = _records(
        db,
        user,
        other_user,
    )
    service = ConversationChannelBindingService(db)

    binding = service.create(
        user,
        conversation.id,
        connector_id=connector.id,
        identity_id=identity.id,
    )

    assert binding.status == "active"
    assert binding.conversation_type == "direct"
    assert binding.external_conversation_id is None
    listed = service.list(user, conversation.id)
    assert [item.id for item in listed] == [binding.id]

    with pytest.raises(DomainError) as duplicate:
        service.create(
            user,
            conversation.id,
            connector_id=connector.id,
            identity_id=identity.id,
        )
    assert duplicate.value.status_code == 409

    with pytest.raises(DomainError) as foreign:
        service.create(
            user,
            conversation.id,
            connector_id=connector.id,
            identity_id=foreign_identity.id,
        )
    assert foreign.value.status_code == 409

    revoked = service.revoke(user, conversation.id, binding.id)
    assert revoked.status == "archived"
    assert service.revoke(user, conversation.id, binding.id).status == "archived"

    second_conversation = ConversationService(db).create(
        user,
        title="Rebound conversation",
    )
    rebound = service.create(
        user,
        second_conversation.id,
        connector_id=connector.id,
        identity_id=identity.id,
    )
    assert rebound.id != binding.id
    assert rebound.status == "active"
    assert db.scalar(
        ConversationChannelBinding.__table__.select()
        .with_only_columns(ConversationChannelBinding.id)
        .where(ConversationChannelBinding.id == binding.id)
    ) == binding.id


def test_binding_rejects_other_owner_and_unavailable_identity(
    db,
    user,
    other_user,
):
    connector, identity, _foreign, conversation = _records(
        db,
        user,
        other_user,
    )
    service = ConversationChannelBindingService(db)

    with pytest.raises(DomainError) as other_owner:
        service.create(
            other_user,
            conversation.id,
            connector_id=connector.id,
            identity_id=identity.id,
        )
    assert other_owner.value.status_code == 404

    identity.enabled = False
    db.commit()
    with pytest.raises(DomainError) as disabled:
        service.create(
            user,
            conversation.id,
            connector_id=connector.id,
            identity_id=identity.id,
        )
    assert disabled.value.status_code == 409

    identity.enabled = True
    connector.enabled = False
    db.commit()
    with pytest.raises(DomainError) as connector_disabled:
        service.create(
            user,
            conversation.id,
            connector_id=connector.id,
            identity_id=identity.id,
        )
    assert connector_disabled.value.status_code == 409


def test_binding_rejects_unsupported_connector_type(db, user, other_user):
    connector = ChannelConnector(
        channel_type="wecom_app",
        enabled=True,
        corp_id="corp-id",
        agent_id=100,
        callback_key=f"callback-{uuid4().hex}",
        credential_provisioning_status="not_configured",
    )
    db.add(connector)
    db.flush()
    identity = ChannelIdentity(
        connector_id=connector.id,
        platform_user_id=f"app-user-{uuid4().hex}",
        user_id=user.id,
    )
    db.add(identity)
    db.commit()
    conversation = ConversationService(db).create(user)

    with pytest.raises(DomainError) as error:
        ConversationChannelBindingService(db).create(
            user,
            conversation.id,
            connector_id=connector.id,
            identity_id=identity.id,
        )
    assert error.value.status_code == 409
