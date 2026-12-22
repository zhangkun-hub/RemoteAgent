"""Channel credential target helpers backed by the existing credential store."""

from __future__ import annotations

from enum import StrEnum
import re
from uuid import UUID

from backend.security.credential_store import (
    CredentialStore,
    get_credential_store,
)

_ENCODING_AES_KEY = re.compile(r"[A-Za-z0-9]{43}\Z")


class WeComAppCredentialKind(StrEnum):
    CORP_SECRET = "corp_secret"
    CALLBACK_TOKEN = "callback_token"
    ENCODING_AES_KEY = "encoding_aes_key"


def get_channel_secret_target(connector_id: UUID) -> str:
    return f"RemoteAgent/Channels/WeCom/{connector_id}"


def get_wecom_app_credential_target(
    connector_id: UUID,
    kind: WeComAppCredentialKind,
) -> str:
    if not isinstance(connector_id, UUID):
        raise ValueError("connector_id must be a UUID")
    if not isinstance(kind, WeComAppCredentialKind):
        raise ValueError("Invalid WeCom app credential kind")
    return f"RemoteAgent/Channels/WeComApp/{connector_id}/{kind.value}"


def validate_wecom_app_credential(
    kind: WeComAppCredentialKind,
    secret: str,
) -> str:
    if not isinstance(kind, WeComAppCredentialKind):
        raise ValueError("Invalid WeCom app credential kind")
    if not isinstance(secret, str) or not secret.strip():
        raise ValueError("WeCom app credential must not be empty")
    if kind is WeComAppCredentialKind.ENCODING_AES_KEY:
        if _ENCODING_AES_KEY.fullmatch(secret) is None:
            raise ValueError("Invalid WeCom app encoding AES key")
    return secret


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


def set_wecom_app_credential(
    connector_id: UUID,
    kind: WeComAppCredentialKind,
    secret: str,
    *,
    store: CredentialStore | None = None,
) -> None:
    validated = validate_wecom_app_credential(kind, secret)
    _store_or_default(store).set(
        get_wecom_app_credential_target(connector_id, kind),
        validated,
    )


def get_wecom_app_credential(
    connector_id: UUID,
    kind: WeComAppCredentialKind,
    *,
    store: CredentialStore | None = None,
) -> str:
    return _store_or_default(store).get(
        get_wecom_app_credential_target(connector_id, kind)
    )


def wecom_app_credential_exists(
    connector_id: UUID,
    kind: WeComAppCredentialKind,
    *,
    store: CredentialStore | None = None,
) -> bool:
    return _store_or_default(store).exists(
        get_wecom_app_credential_target(connector_id, kind)
    )


def delete_wecom_app_credential(
    connector_id: UUID,
    kind: WeComAppCredentialKind,
    *,
    store: CredentialStore | None = None,
) -> bool:
    return _store_or_default(store).delete(
        get_wecom_app_credential_target(connector_id, kind)
    )
