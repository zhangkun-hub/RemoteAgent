"""Channel credential target helpers backed by the existing credential store."""

from __future__ import annotations

from uuid import UUID

from backend.security.credential_store import (
    CredentialStore,
    get_credential_store,
)


def get_channel_secret_target(connector_id: UUID) -> str:
    return f"RemoteAgent/Channels/WeCom/{connector_id}"


def _store_or_default(store: CredentialStore | None) -> CredentialStore:
    return store if store is not None else get_credential_store()


def set_channel_secret(
    connector_id: UUID,
    secret: str,
    *,
    store: CredentialStore | None = None,
) -> None:
    if not isinstance(secret, str) or not secret.strip():
        raise ValueError("Channel secret must not be empty")
    _store_or_default(store).set(get_channel_secret_target(connector_id), secret)


def get_channel_secret(
    connector_id: UUID,
    *,
    store: CredentialStore | None = None,
) -> str:
    return _store_or_default(store).get(get_channel_secret_target(connector_id))


def channel_secret_exists(
    connector_id: UUID,
    *,
    store: CredentialStore | None = None,
) -> bool:
    return _store_or_default(store).exists(get_channel_secret_target(connector_id))


def delete_channel_secret(
    connector_id: UUID,
    *,
    store: CredentialStore | None = None,
) -> bool:
    return _store_or_default(store).delete(get_channel_secret_target(connector_id))
