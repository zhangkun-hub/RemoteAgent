"""Administrative operations for channel connectors and user bindings."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID, uuid4

from sqlalchemy import func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from backend.security.channel_credentials import (
    channel_secret_exists,
    get_channel_secret_target,
    set_channel_secret,
)
from backend.security.credential_store import CredentialStore
from backend.services.db import transaction
from backend.services.errors import DomainError
from backend.storage.models import ChannelConnector, ChannelIdentity, User
from backend.storage.models.base import utc_now


_PLATFORM_USER_ID = re.compile(r"[A-Za-z0-9_.@-]{1,255}")


@dataclass(frozen=True)
class ChannelConnectorStatus:
    connector_id: UUID
    channel_type: str
    bot_id: str
    enabled: bool
    secret_configured: bool
    binding_count: int


@dataclass(frozen=True)
class ChannelIdentityView:
    identity_id: UUID
    connector_id: UUID
    platform_user_id: str
    username: str
    enabled: bool
    revoked_at: datetime | None


class ChannelAdminService:
    def __init__(
        self,
        db: Session,
        credential_store: CredentialStore | None = None,
    ) -> None:
        self.db = db
        self.credential_store = credential_store

    def _require_admin(self, operator: User) -> User:
        if operator is None or getattr(operator, "id", None) is None:
            raise DomainError(403, "Administrator privileges required")
        stored = self.db.get(User, operator.id)
        if stored is None or stored.status != "active":
            raise DomainError(401, "Authentication required")
        if stored.role != "admin":
            raise DomainError(403, "Administrator privileges required")
        return stored

    @staticmethod
    def _validate_bot_id(bot_id: str) -> str:
        if (
            not isinstance(bot_id, str)
            or not bot_id
            or len(bot_id) > 255
            or any(character.isspace() or ord(character) < 32 for character in bot_id)
        ):
            raise DomainError(422, "Invalid WeCom bot ID")
        return bot_id

    @staticmethod
    def _validate_platform_user_id(platform_user_id: str) -> str:
        if (
            not isinstance(platform_user_id, str)
            or not _PLATFORM_USER_ID.fullmatch(platform_user_id)
        ):
            raise DomainError(422, "Invalid WeCom platform user ID")
        return platform_user_id

    def _get_connector(self, connector_id: UUID) -> ChannelConnector:
        connector = self.db.get(ChannelConnector, connector_id)
        if connector is None:
            raise DomainError(404, "Channel connector not found")
        return connector

    def _lock_connector(self, connector_id: UUID) -> ChannelConnector:
        changed = self.db.execute(
            update(ChannelConnector)
            .where(ChannelConnector.id == connector_id)
            .values(updated_at=ChannelConnector.updated_at)
        )
        if changed.rowcount != 1:
            raise DomainError(404, "Channel connector not found")
        connector = self.db.scalar(
            select(ChannelConnector)
            .where(ChannelConnector.id == connector_id)
            .execution_options(populate_existing=True)
        )
        if connector is None:
            raise DomainError(404, "Channel connector not found")
        return connector

    def _lock_identity(self, identity_id: UUID) -> ChannelIdentity:
        changed = self.db.execute(
            update(ChannelIdentity)
            .where(ChannelIdentity.id == identity_id)
            .values(updated_at=ChannelIdentity.updated_at)
        )
        if changed.rowcount != 1:
            raise DomainError(404, "Channel identity not found")
        identity = self.db.scalar(
            select(ChannelIdentity)
            .where(ChannelIdentity.id == identity_id)
            .execution_options(populate_existing=True)
        )
        if identity is None:
            raise DomainError(404, "Channel identity not found")
        return identity

    def create_connector(
        self,
        operator: User,
        *,
        channel_type: str,
        bot_id: str,
    ) -> ChannelConnector:
        self._require_admin(operator)
        if channel_type != "wecom":
            raise DomainError(422, "Only the wecom channel type is supported")
        bot_id = self._validate_bot_id(bot_id)
        connector_id = uuid4()
        connector = ChannelConnector(
            id=connector_id,
            channel_type="wecom",
            enabled=False,
            bot_id=bot_id,
            secret_target=get_channel_secret_target(connector_id),
        )
        try:
            with transaction(self.db):
                self.db.add(connector)
                self.db.flush()
        except IntegrityError as exc:
            raise DomainError(409, "This WeCom bot is already configured") from exc
        return connector

    def get_connector(
        self,
        operator: User,
        connector_id: UUID,
    ) -> ChannelConnector:
        self._require_admin(operator)
        return self._get_connector(connector_id)

    def list_connectors(self, operator: User) -> list[ChannelConnector]:
        self._require_admin(operator)
        return list(
            self.db.scalars(
                select(ChannelConnector).order_by(
                    ChannelConnector.created_at.asc(),
                    ChannelConnector.id.asc(),
                )
            )
        )

    def set_connector_secret(
        self,
        operator: User,
        connector_id: UUID,
        secret: str,
    ) -> None:
        self._require_admin(operator)
        if not isinstance(secret, str) or not secret.strip():
            raise DomainError(422, "Channel secret must not be empty")
        with transaction(self.db):
            connector = self._lock_connector(connector_id)
            if connector.enabled:
                raise DomainError(
                    409,
                    "Disable the connector before changing its secret",
                )
            expected_target = get_channel_secret_target(connector.id)
            if connector.secret_target != expected_target:
                raise DomainError(409, "Connector credential target is invalid")
            set_channel_secret(
                connector.id,
                secret,
                store=self.credential_store,
            )

    def enable_connector(
        self,
        operator: User,
        connector_id: UUID,
    ) -> ChannelConnector:
        self._require_admin(operator)
        with transaction(self.db):
            connector = self._lock_connector(connector_id)
            expected_target = get_channel_secret_target(connector.id)
            if connector.secret_target != expected_target:
                raise DomainError(409, "Connector credential target is invalid")
            if not channel_secret_exists(
                connector.id,
                store=self.credential_store,
            ):
                raise DomainError(409, "Channel secret is not configured")
            connector.enabled = True
            self.db.flush()
        return connector

    def disable_connector(
        self,
        operator: User,
        connector_id: UUID,
    ) -> ChannelConnector:
        self._require_admin(operator)
        with transaction(self.db):
            connector = self._lock_connector(connector_id)
            connector.enabled = False
            self.db.flush()
        return connector

    def connector_status(self, operator: User) -> list[ChannelConnectorStatus]:
        self._require_admin(operator)
        result: list[ChannelConnectorStatus] = []
        for connector in self.list_connectors(operator):
            expected_target = get_channel_secret_target(connector.id)
            target_matches = connector.secret_target == expected_target
            configured = target_matches and channel_secret_exists(
                connector.id,
                store=self.credential_store,
            )
            binding_count = self.db.scalar(
                select(func.count(ChannelIdentity.id)).where(
                    ChannelIdentity.connector_id == connector.id
                )
            )
            result.append(
                ChannelConnectorStatus(
                    connector_id=connector.id,
                    channel_type=connector.channel_type,
                    bot_id=connector.bot_id,
                    enabled=connector.enabled,
                    secret_configured=configured,
                    binding_count=int(binding_count or 0),
                )
            )
        return result

    def bind_identity(
        self,
        operator: User,
        *,
        connector_id: UUID,
        platform_user_id: str,
        username: str,
    ) -> ChannelIdentity:
        self._require_admin(operator)
        platform_user_id = self._validate_platform_user_id(platform_user_id)
        if not isinstance(username, str) or not username.strip():
            raise DomainError(422, "RemoteAgent username must not be empty")
        identity = None
        try:
            with transaction(self.db):
                connector = self._lock_connector(connector_id)
                if not connector.enabled:
                    raise DomainError(409, "Channel connector is disabled")
                target_user = self.db.scalar(
                    select(User).where(User.username == username)
                )
                if target_user is None:
                    raise DomainError(404, "RemoteAgent user not found")
                if target_user.status != "active":
                    raise DomainError(409, "RemoteAgent user is not active")
                identity = ChannelIdentity(
                    connector_id=connector.id,
                    platform_user_id=platform_user_id,
                    user_id=target_user.id,
                    enabled=True,
                    revoked_at=None,
                )
                self.db.add(identity)
                self.db.flush()
        except IntegrityError as exc:
            raise DomainError(
                409,
                "This platform user already has a non-revoked binding for the connector",
            ) from exc
        return identity

    def list_identities(
        self,
        operator: User,
        *,
        connector_id: UUID | None = None,
    ) -> list[ChannelIdentityView]:
        self._require_admin(operator)
        query = (
            select(ChannelIdentity, User.username)
            .join(User, User.id == ChannelIdentity.user_id)
            .order_by(
                ChannelIdentity.created_at.asc(),
                ChannelIdentity.id.asc(),
            )
        )
        if connector_id is not None:
            query = query.where(ChannelIdentity.connector_id == connector_id)
        return [
            ChannelIdentityView(
                identity_id=identity.id,
                connector_id=identity.connector_id,
                platform_user_id=identity.platform_user_id,
                username=username,
                enabled=identity.enabled,
                revoked_at=identity.revoked_at,
            )
            for identity, username in self.db.execute(query)
        ]

    def disable_identity(
        self,
        operator: User,
        identity_id: UUID,
    ) -> ChannelIdentity:
        self._require_admin(operator)
        with transaction(self.db):
            identity = self._lock_identity(identity_id)
            if identity.revoked_at is not None:
                raise DomainError(409, "Revoked channel identity cannot be changed")
            identity.enabled = False
            self.db.flush()
        return identity

    def enable_identity(
        self,
        operator: User,
        identity_id: UUID,
    ) -> ChannelIdentity:
        self._require_admin(operator)
        with transaction(self.db):
            identity = self._lock_identity(identity_id)
            if identity.revoked_at is not None:
                raise DomainError(409, "Revoked channel identity cannot be enabled")
            connector = self._get_connector(identity.connector_id)
            if not connector.enabled:
                raise DomainError(409, "Channel connector is disabled")
            target_user = self.db.get(User, identity.user_id)
            if target_user is None or target_user.status != "active":
                raise DomainError(409, "RemoteAgent user is not active")
            identity.enabled = True
            self.db.flush()
        return identity

    def revoke_identity(
        self,
        operator: User,
        identity_id: UUID,
    ) -> ChannelIdentity:
        self._require_admin(operator)
        with transaction(self.db):
            identity = self._lock_identity(identity_id)
            if identity.revoked_at is None:
                identity.enabled = False
                identity.revoked_at = utc_now()
                self.db.flush()
        return identity
