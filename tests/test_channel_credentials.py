from uuid import uuid4

import pytest

from backend.security.channel_credentials import (
    channel_secret_exists,
    delete_channel_secret,
    get_channel_secret,
    get_channel_secret_target,
    set_channel_secret,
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
