from uuid import uuid4

import pytest

from backend.security.channel_credentials import (
    WeComAppCredentialKind,
    channel_secret_exists,
    delete_channel_secret,
    delete_wecom_app_credential,
    get_channel_secret,
    get_channel_secret_target,
    get_wecom_app_credential,
    get_wecom_app_credential_target,
    set_channel_secret,
    set_wecom_app_credential,
    wecom_app_credential_exists,
)
from backend.security.credential_store import (
    CredentialNotFoundError,
    InMemoryCredentialStore,
    credential_target,
)


def test_channel_secret_target_is_connector_scoped_and_stable():
    first = uuid4()
    second = uuid4()
    assert get_channel_secret_target(first) == f"RemoteAgent/Channels/WeCom/{first}"
    assert get_channel_secret_target(first) != get_channel_secret_target(second)
    assert credential_target("deepseek") == "RemoteAgent/Codex/deepseek"


def test_channel_secret_roundtrip_uses_injected_store_only():
    store = InMemoryCredentialStore()
    connector_id = uuid4()

    assert channel_secret_exists(connector_id, store=store) is False
    set_channel_secret(connector_id, "test-channel-secret", store=store)
    assert channel_secret_exists(connector_id, store=store) is True
    assert get_channel_secret(connector_id, store=store) == "test-channel-secret"
    assert store.get(get_channel_secret_target(connector_id)) == "test-channel-secret"

    assert delete_channel_secret(connector_id, store=store) is True
    assert channel_secret_exists(connector_id, store=store) is False
    assert delete_channel_secret(connector_id, store=store) is False


@pytest.mark.parametrize("secret", ["", "   ", "\t\n"])
def test_empty_channel_secret_is_rejected_without_echoing_input(secret):
    store = InMemoryCredentialStore()
    with pytest.raises(ValueError) as error:
        set_channel_secret(uuid4(), secret, store=store)
    assert str(error.value) == "Channel secret must not be empty"
    if secret:
        assert secret not in str(error.value)


def test_missing_channel_secret_uses_existing_not_found_error():
    store = InMemoryCredentialStore()
    with pytest.raises(CredentialNotFoundError) as error:
        get_channel_secret(uuid4(), store=store)
    assert "RemoteAgent/Channels/WeCom/" in str(error.value)


def test_wecom_app_credential_targets_are_independent_and_fixed():
    first = uuid4()
    second = uuid4()
    kinds = tuple(WeComAppCredentialKind)
    targets = {
        get_wecom_app_credential_target(first, kind)
        for kind in kinds
    }
    assert targets == {
        f"RemoteAgent/Channels/WeComApp/{first}/corp_secret",
        f"RemoteAgent/Channels/WeComApp/{first}/callback_token",
        f"RemoteAgent/Channels/WeComApp/{first}/encoding_aes_key",
    }
    assert targets.isdisjoint(
        get_wecom_app_credential_target(second, kind)
        for kind in kinds
    )
    assert get_channel_secret_target(first) not in targets


def test_wecom_app_credentials_roundtrip_and_aes_key_validation():
    store = InMemoryCredentialStore()
    connector_id = uuid4()
    values = {
        WeComAppCredentialKind.CORP_SECRET: "corp-secret-value",
        WeComAppCredentialKind.CALLBACK_TOKEN: "callback-token-value",
        WeComAppCredentialKind.ENCODING_AES_KEY: "A" * 43,
    }
    for kind, secret in values.items():
        assert not wecom_app_credential_exists(
            connector_id,
            kind,
            store=store,
        )
        set_wecom_app_credential(
            connector_id,
            kind,
            secret,
            store=store,
        )
        assert wecom_app_credential_exists(
            connector_id,
            kind,
            store=store,
        )
        assert get_wecom_app_credential(
            connector_id,
            kind,
            store=store,
        ) == secret

    with pytest.raises(ValueError, match="encoding AES key"):
        set_wecom_app_credential(
            connector_id,
            WeComAppCredentialKind.ENCODING_AES_KEY,
            "short",
            store=store,
        )
    with pytest.raises(ValueError, match="must not be empty"):
        set_wecom_app_credential(
            connector_id,
            WeComAppCredentialKind.CORP_SECRET,
            " ",
            store=store,
        )
    for kind in values:
        assert delete_wecom_app_credential(
            connector_id,
            kind,
            store=store,
        ) is True
        assert not wecom_app_credential_exists(
            connector_id,
            kind,
            store=store,
        )
