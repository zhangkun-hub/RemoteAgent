from uuid import uuid4

import pytest

from backend.security.channel_credentials import (
    get_channel_secret_target,
    set_channel_secret,
)
from backend.security.credential_store import InMemoryCredentialStore
from backend.services.channel_admin_service import ChannelAdminService
from backend.services.errors import DomainError
from backend.storage.models import ChannelConnector, ChannelIdentity, User


def _admin(db, username="channel-admin"):
    item = User(
        username=username,
        display_name="Channel Admin",
        status="active",
        role="admin",
    )
    db.add(item)
    db.commit()
    return item


def _configured_connector(
    db,
    service,
    admin,
    *,
    bot_id="service-bot",
    secret="service-secret",
):
    connector = service.create_connector(
        admin,
        channel_type="wecom",
        bot_id=bot_id,
    )
    service.set_connector_secret(admin, connector.id, secret)
    return service.enable_connector(admin, connector.id)


def test_connector_lifecycle_uses_database_constraint_and_checks_secret(db, user):
    admin = _admin(db)
    store = InMemoryCredentialStore()
    service = ChannelAdminService(db, store)

    connector = service.create_connector(
        admin,
        channel_type="wecom",
        bot_id="service-bot",
    )
    assert connector.enabled is False
    assert connector.secret_target == get_channel_secret_target(connector.id)

    with pytest.raises(DomainError) as duplicate:
        service.create_connector(
            admin,
            channel_type="wecom",
            bot_id="service-bot",
        )
    assert duplicate.value.status_code == 409

    with pytest.raises(DomainError) as unsupported:
        service.create_connector(
            admin,
            channel_type="feishu",
            bot_id="unsupported",
        )
    assert unsupported.value.status_code == 422

    with pytest.raises(DomainError) as missing:
        service.enable_connector(admin, connector.id)
    assert missing.value.status_code == 409

    service.set_connector_secret(admin, connector.id, "test-secret-value")
    enabled = service.enable_connector(admin, connector.id)
    assert enabled.enabled is True
    assert "test-secret-value" not in connector.secret_target

    with pytest.raises(DomainError) as enabled_secret:
        service.set_connector_secret(admin, connector.id, "new-secret")
    assert enabled_secret.value.status_code == 409
    assert store.get(connector.secret_target) == "test-secret-value"

    status = service.connector_status(admin)
    assert len(status) == 1
    assert status[0].secret_configured is True
    assert status[0].binding_count == 0
    assert "test-secret-value" not in repr(status)

    disabled = service.disable_connector(admin, connector.id)
    assert disabled.enabled is False
    service.set_connector_secret(admin, connector.id, "rotated-secret")
    assert store.get(connector.secret_target) == "rotated-secret"
    assert service.connector_status(admin)[0].secret_configured is True


def test_connector_target_mismatch_fails_closed(db):
    admin = _admin(db)
    store = InMemoryCredentialStore()
    service = ChannelAdminService(db, store)
    connector = service.create_connector(
        admin,
        channel_type="wecom",
        bot_id="mismatch-bot",
    )
    set_channel_secret(connector.id, "secret", store=store)
    connector.secret_target = "RemoteAgent/Channels/WeCom/wrong"
    db.commit()
    with pytest.raises(DomainError) as error:
        service.enable_connector(admin, connector.id)
    assert error.value.status_code == 409
    assert db.get(ChannelConnector, connector.id).enabled is False
    assert service.connector_status(admin)[0].secret_configured is False


def test_admin_authorization_is_rechecked_from_database(db, user):
    store = InMemoryCredentialStore()
    service = ChannelAdminService(db, store)
    with pytest.raises(DomainError) as non_admin:
        service.list_connectors(user)
    assert non_admin.value.status_code == 403

    admin = _admin(db)
    admin.status = "disabled"
    db.commit()
    with pytest.raises(DomainError) as inactive:
        service.list_connectors(admin)
    assert inactive.value.status_code == 401


def test_identity_bind_disable_enable_revoke_and_rebind(db, user, other_user):
    admin = _admin(db)
    store = InMemoryCredentialStore()
    service = ChannelAdminService(db, store)
    connector = _configured_connector(db, service, admin)

    identity = service.bind_identity(
        admin,
        connector_id=connector.id,
        platform_user_id="wecom-user-1",
        username=user.username,
    )
    assert identity.enabled is True and identity.revoked_at is None

    with pytest.raises(DomainError) as duplicate:
        service.bind_identity(
            admin,
            connector_id=connector.id,
            platform_user_id="wecom-user-1",
            username=other_user.username,
        )
    assert duplicate.value.status_code == 409

    second_connector = _configured_connector(
        db,
        service,
        admin,
        bot_id="second-service-bot",
        secret="second-secret",
    )
    second_binding = service.bind_identity(
        admin,
        connector_id=second_connector.id,
        platform_user_id="wecom-user-1",
        username=other_user.username,
    )
    assert second_binding.id != identity.id

    with pytest.raises(DomainError) as non_admin:
        service.bind_identity(
            user,
            connector_id=connector.id,
            platform_user_id="forbidden",
            username=other_user.username,
        )
    assert non_admin.value.status_code == 403

    other_user.status = "disabled"
    db.commit()
    with pytest.raises(DomainError) as inactive_user:
        service.bind_identity(
            admin,
            connector_id=connector.id,
            platform_user_id="inactive-user",
            username=other_user.username,
        )
    assert inactive_user.value.status_code == 409

    disabled = service.disable_identity(admin, identity.id)
    assert disabled.enabled is False and disabled.revoked_at is None
    enabled = service.enable_identity(admin, identity.id)
    assert enabled.enabled is True

    revoked = service.revoke_identity(admin, identity.id)
    revoked_at = revoked.revoked_at
    assert revoked.enabled is False and revoked_at is not None
    with pytest.raises(DomainError) as no_reenable:
        service.enable_identity(admin, identity.id)
    assert no_reenable.value.status_code == 409
    with pytest.raises(DomainError) as no_disable:
        service.disable_identity(admin, identity.id)
    assert no_disable.value.status_code == 409

    replacement = service.bind_identity(
        admin,
        connector_id=connector.id,
        platform_user_id="wecom-user-1",
        username=user.username,
    )
    assert replacement.id != identity.id
    old = db.get(ChannelIdentity, identity.id)
    assert old is not None and old.enabled is False and old.revoked_at == revoked_at
    assert service.revoke_identity(admin, identity.id).revoked_at == revoked_at

    listed = service.list_identities(admin, connector_id=connector.id)
    assert {item.platform_user_id for item in listed} == {"wecom-user-1"}
    assert {item.username for item in listed} == {user.username}
    assert len(listed) == 2


def test_bind_requires_enabled_connector_and_valid_platform_id(db, user):
    admin = _admin(db)
    service = ChannelAdminService(db, InMemoryCredentialStore())
    connector = service.create_connector(
        admin,
        channel_type="wecom",
        bot_id="disabled-bot",
    )
    with pytest.raises(DomainError) as disabled:
        service.bind_identity(
            admin,
            connector_id=connector.id,
            platform_user_id="valid-user",
            username=user.username,
        )
    assert disabled.value.status_code == 409

    connector = _configured_connector(
        db,
        service,
        admin,
        bot_id="enabled-bot",
        secret="enabled-secret",
    )
    for invalid in ("", "has space", "slash/user", "x" * 256):
        with pytest.raises(DomainError) as error:
            service.bind_identity(
                admin,
                connector_id=connector.id,
                platform_user_id=invalid,
                username=user.username,
            )
        assert error.value.status_code == 422
