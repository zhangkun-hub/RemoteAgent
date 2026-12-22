"""Administrative operations for channel connectors and user bindings."""

from __future__ import annotations

import re
import secrets
from dataclasses import dataclass
from datetime import datetime
import time
from uuid import UUID, uuid4

from sqlalchemy import func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from backend.security.channel_credentials import (
    WeComAppCredentialKind,
    channel_secret_exists,
    delete_wecom_app_credential,
    get_channel_secret_target,
    get_wecom_app_credential,
    set_channel_secret,
    set_wecom_app_credential,
    validate_wecom_app_credential,
    wecom_app_credential_exists,
)
from backend.security.credential_store import (
    CredentialNotFoundError,
    CredentialStore,
)
from backend.services.db import transaction
from backend.services.errors import DomainError
from backend.storage.models import ChannelConnector, ChannelIdentity, User
from backend.storage.models.base import utc_now


_PLATFORM_USER_ID = re.compile(r"[A-Za-z0-9_.@-]{1,255}")
_CORP_ID = re.compile(r"[A-Za-z0-9_.@-]{1,128}\Z")
_CALLBACK_KEY = re.compile(r"[A-Za-z0-9_-]{32,64}\Z")
_APP_CREDENTIAL_KINDS = (
    WeComAppCredentialKind.CORP_SECRET,
    WeComAppCredentialKind.CALLBACK_TOKEN,
    WeComAppCredentialKind.ENCODING_AES_KEY,
)


class WeComAppCredentialProvisioningError(RuntimeError):
    def __init__(
        self,
        error_code: str,
        *,
        connector_id: UUID,
        failed_kinds: tuple[str, ...] = (),
        compensation_failed_kinds: tuple[str, ...] = (),
    ) -> None:
        self.error_code = error_code
        self.connector_id = connector_id
        self.failed_kinds = failed_kinds
        self.compensation_failed_kinds = compensation_failed_kinds
        super().__init__(error_code)


@dataclass(frozen=True)
class ChannelConnectorStatus:
    connector_id: UUID
    channel_type: str
    bot_id: str | None
    enabled: bool
    secret_configured: bool
    binding_count: int
    corp_id: str | None = None
    agent_id: int | None = None
    callback_key: str | None = None
    credential_provisioning_status: str | None = None
    credential_provisioning_operation_id: UUID | None = None
    credential_provisioning_error_code: str | None = None
    configured_credential_kinds: tuple[str, ...] = ()


@dataclass(frozen=True)
class WeComAppCredentialRecoveryInspection:
    connector_id: UUID
    provisioning_status: str
    operation_id: UUID | None
    enabled: bool
    credential_states: dict[str, str]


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
        *,
        callback_key_factory=None,
    ) -> None:
        self.db = db
        self.credential_store = credential_store
        self._callback_key_factory = (
            callback_key_factory
            if callback_key_factory is not None
            else lambda: secrets.token_urlsafe(32)
        )
        if not callable(self._callback_key_factory):
            raise ValueError("callback_key_factory must be callable")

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
    def _validate_corp_id(corp_id: str) -> str:
        if (
            not isinstance(corp_id, str)
            or _CORP_ID.fullmatch(corp_id) is None
        ):
            raise DomainError(422, "Invalid WeCom CorpID")
        return corp_id

    @staticmethod
    def _validate_agent_id(agent_id: int) -> int:
        if (
            isinstance(agent_id, bool)
            or not isinstance(agent_id, int)
            or agent_id <= 0
        ):
            raise DomainError(422, "Invalid WeCom AgentID")
        return agent_id

    def _new_callback_key(self) -> str:
        value = self._callback_key_factory()
        if (
            not isinstance(value, str)
            or _CALLBACK_KEY.fullmatch(value) is None
        ):
            raise RuntimeError("callback_key_factory returned an invalid key")
        return value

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

    def create_wecom_app_connector(
        self,
        operator: User,
        *,
        corp_id: str,
        agent_id: int,
    ) -> ChannelConnector:
        self._require_admin(operator)
        corp_id = self._validate_corp_id(corp_id)
        agent_id = self._validate_agent_id(agent_id)
        connector_id = uuid4()
        connector = ChannelConnector(
            id=connector_id,
            channel_type="wecom_app",
            enabled=False,
            bot_id=None,
            secret_target=None,
            corp_id=corp_id,
            agent_id=agent_id,
            callback_key=self._new_callback_key(),
            credential_provisioning_status="not_configured",
            credential_provisioning_operation_id=None,
            credential_provisioning_started_at=None,
            credential_provisioning_error_code=None,
        )
        try:
            with transaction(self.db):
                self.db.add(connector)
                self.db.flush()
        except IntegrityError as exc:
            raise DomainError(
                409,
                "This WeCom app is already configured",
            ) from exc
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
        connector = self._get_connector(connector_id)
        if connector.channel_type != "wecom":
            raise DomainError(
                409,
                "This connector does not use the WeCom bot secret",
            )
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

    def _credential_value(
        self,
        connector_id: UUID,
        kind: WeComAppCredentialKind,
    ) -> str | None:
        try:
            return get_wecom_app_credential(
                connector_id,
                kind,
                store=self.credential_store,
            )
        except CredentialNotFoundError:
            return None

    def _credential_snapshot(
        self,
        connector_id: UUID,
    ) -> dict[WeComAppCredentialKind, str | None]:
        return {
            kind: self._credential_value(connector_id, kind)
            for kind in _APP_CREDENTIAL_KINDS
        }

    @staticmethod
    def _snapshot_is_complete(
        snapshot: dict[WeComAppCredentialKind, str | None],
    ) -> bool:
        if any(snapshot[kind] is None for kind in _APP_CREDENTIAL_KINDS):
            return False
        try:
            for kind in _APP_CREDENTIAL_KINDS:
                validate_wecom_app_credential(
                    kind,
                    snapshot[kind] or "",
                )
        except ValueError:
            return False
        return True

    @staticmethod
    def _snapshot_is_empty(
        snapshot: dict[WeComAppCredentialKind, str | None],
    ) -> bool:
        return all(snapshot[kind] is None for kind in _APP_CREDENTIAL_KINDS)

    def _write_operation_state(
        self,
        connector_id: UUID,
        operation_id: UUID,
        *,
        status: str,
        error_code: str | None,
        started_at: datetime | None = None,
    ) -> bool:
        values = {
            "credential_provisioning_status": status,
            "credential_provisioning_error_code": error_code,
            "updated_at": utc_now(),
        }
        if started_at is not None:
            values["credential_provisioning_started_at"] = started_at
        for attempt in range(3):
            try:
                with transaction(self.db):
                    changed = self.db.execute(
                        update(ChannelConnector)
                        .where(
                            ChannelConnector.id == connector_id,
                            ChannelConnector.channel_type == "wecom_app",
                            ChannelConnector.credential_provisioning_status
                            == "configuring",
                            ChannelConnector.credential_provisioning_operation_id
                            == operation_id,
                        )
                        .values(**values)
                    )
                    return changed.rowcount == 1
            except DomainError as exc:
                if "Database is busy" not in exc.detail or attempt == 2:
                    return False
                time.sleep(0.02 * (attempt + 1))
        return False

    def _write_operation_state_best_effort(
        self,
        connector_id: UUID,
        operation_id: UUID,
        *,
        status: str,
        error_code: str | None,
    ) -> bool:
        try:
            return self._write_operation_state(
                connector_id,
                operation_id,
                status=status,
                error_code=error_code,
            )
        except BaseException:
            return False

    def _begin_configuration(
        self,
        connector_id: UUID,
        *,
        recover: bool = False,
        expected_operation_id: UUID | None = None,
    ) -> tuple[UUID, str, UUID | None, datetime, dict]:
        now = utc_now()
        operation_id = uuid4()
        if self.db.in_transaction():
            self.db.commit()
        with transaction(self.db):
            connector = self.db.scalar(
                select(ChannelConnector)
                .where(ChannelConnector.id == connector_id)
                .execution_options(populate_existing=True)
            )
            if connector is None or connector.channel_type != "wecom_app":
                raise DomainError(404, "wecom_app_connector_not_found")
            if connector.enabled:
                raise DomainError(
                    409,
                    "Disable the connector before configuring credentials",
                )
            old_status = connector.credential_provisioning_status
            old_operation_id = (
                connector.credential_provisioning_operation_id
            )
            if recover:
                if (
                    old_status not in {"configuring", "partial_failure"}
                    or expected_operation_id is None
                    or old_operation_id != expected_operation_id
                ):
                    raise DomainError(
                        409,
                        "WeCom app credential recovery state does not match",
                    )
            elif old_status not in {"not_configured", "configured"}:
                raise DomainError(
                    409,
                    "WeCom app credentials require explicit recovery",
                )
            changed = self.db.execute(
                update(ChannelConnector)
                .where(
                    ChannelConnector.id == connector_id,
                    ChannelConnector.channel_type == "wecom_app",
                    ChannelConnector.enabled.is_(False),
                    (
                        ChannelConnector.credential_provisioning_status.in_(
                            {"configuring", "partial_failure"}
                        )
                        if recover
                        else ChannelConnector.credential_provisioning_status.in_(
                            {"not_configured", "configured"}
                        )
                    ),
                    ChannelConnector.credential_provisioning_operation_id
                    == old_operation_id,
                )
                .values(
                    credential_provisioning_status="configuring",
                    credential_provisioning_operation_id=operation_id,
                    credential_provisioning_started_at=now,
                    credential_provisioning_error_code=None,
                    updated_at=now,
                )
            )
            if changed.rowcount != 1:
                raise DomainError(
                    409,
                    "WeCom app credential operation is already active",
                )
        return (
            operation_id,
            old_status or "not_configured",
            old_operation_id,
            now,
            {},
        )

    def _restore_credential(
        self,
        connector_id: UUID,
        kind: WeComAppCredentialKind,
        old_value: str | None,
        expected_new_value: str,
    ) -> bool:
        try:
            current = self._credential_value(connector_id, kind)
            if current != expected_new_value:
                return False
            if old_value is None:
                delete_wecom_app_credential(
                    connector_id,
                    kind,
                    store=self.credential_store,
                )
            elif current != old_value:
                set_wecom_app_credential(
                    connector_id,
                    kind,
                    old_value,
                    store=self.credential_store,
                )
            return self._credential_value(connector_id, kind) == old_value
        except BaseException:
            return False

    def _compensate_attempted(
        self,
        connector_id: UUID,
        snapshot: dict[WeComAppCredentialKind, str | None],
        new_values: dict[WeComAppCredentialKind, str],
        attempted: list[WeComAppCredentialKind],
    ) -> tuple[bool, list[str]]:
        failed: list[str] = []
        for kind in reversed(attempted):
            old_value = snapshot[kind]
            expected_new = new_values[kind]
            try:
                current = self._credential_value(connector_id, kind)
                if current == old_value:
                    continue
                if current != expected_new:
                    failed.append(kind.value)
                    continue
            except BaseException:
                failed.append(kind.value)
                continue
            if not self._restore_credential(
                connector_id,
                kind,
                old_value,
                expected_new,
            ):
                failed.append(kind.value)
        return not failed, list(reversed(failed))

    def _finish_successful_configuration(
        self,
        connector_id: UUID,
        operation_id: UUID,
    ) -> None:
        if not self._write_operation_state(
            connector_id,
            operation_id,
            status="configured",
            error_code=None,
        ):
            raise WeComAppCredentialProvisioningError(
                "credential_status_unconfirmed",
                connector_id=connector_id,
            )

    def _run_credential_write(
        self,
        connector_id: UUID,
        operation_id: UUID,
        *,
        values: dict[WeComAppCredentialKind, str],
        baseline_status: str,
    ) -> None:
        try:
            snapshot = self._credential_snapshot(connector_id)
        except BaseException as error:
            state_saved = self._write_operation_state_best_effort(
                connector_id,
                operation_id,
                status="partial_failure",
                error_code="credential_snapshot_unavailable",
            )
            if isinstance(error, Exception):
                raise WeComAppCredentialProvisioningError(
                    (
                        "credential_snapshot_unavailable"
                        if state_saved
                        else "credential_status_unconfirmed"
                    ),
                    connector_id=connector_id,
                    failed_kinds=tuple(
                        kind.value for kind in _APP_CREDENTIAL_KINDS
                    ),
                ) from None
            raise

        if baseline_status == "configured":
            consistent = self._snapshot_is_complete(snapshot)
        elif baseline_status == "not_configured":
            consistent = self._snapshot_is_empty(snapshot)
        else:
            consistent = True
        if not consistent:
            state_saved = self._write_operation_state(
                connector_id,
                operation_id,
                status="partial_failure",
                error_code="credential_state_inconsistent",
            )
            raise WeComAppCredentialProvisioningError(
                (
                    "credential_state_inconsistent"
                    if state_saved
                    else "credential_status_unconfirmed"
                ),
                connector_id=connector_id,
                failed_kinds=tuple(
                    kind.value for kind in _APP_CREDENTIAL_KINDS
                ),
            )

        attempted: list[WeComAppCredentialKind] = []
        try:
            for kind in _APP_CREDENTIAL_KINDS:
                attempted.append(kind)
                set_wecom_app_credential(
                    connector_id,
                    kind,
                    values[kind],
                    store=self.credential_store,
                )
                stored = get_wecom_app_credential(
                    connector_id,
                    kind,
                    store=self.credential_store,
                )
                validate_wecom_app_credential(kind, stored)
                if stored != values[kind]:
                    raise RuntimeError("credential verification mismatch")
        except BaseException as error:
            clean, failed_kinds = self._compensate_attempted(
                connector_id,
                snapshot,
                values,
                attempted,
            )
            if clean:
                if baseline_status == "configured":
                    restored_status = "configured"
                    restored_error = None
                elif baseline_status == "not_configured":
                    restored_status = "not_configured"
                    restored_error = None
                else:
                    restored_status = "partial_failure"
                    restored_error = (
                        "credential_recovery_restored_partial_state"
                    )
                state_saved = self._write_operation_state_best_effort(
                    connector_id,
                    operation_id,
                    status=restored_status,
                    error_code=restored_error,
                )
            else:
                state_saved = self._write_operation_state_best_effort(
                    connector_id,
                    operation_id,
                    status="partial_failure",
                    error_code="credential_compensation_partial_failure",
                )
            if not isinstance(error, Exception):
                raise
            raise WeComAppCredentialProvisioningError(
                (
                    (
                        "credential_provisioning_failed"
                        if clean
                        else "credential_provisioning_partial_failure"
                    )
                    if state_saved
                    else "credential_status_unconfirmed"
                ),
                connector_id=connector_id,
                failed_kinds=tuple(
                    kind.value for kind in attempted
                ),
                compensation_failed_kinds=tuple(failed_kinds),
            ) from None

        self._finish_successful_configuration(
            connector_id,
            operation_id,
        )

    def configure_wecom_app_credentials(
        self,
        operator: User,
        connector_id: UUID,
        *,
        corp_secret: str,
        callback_token: str,
        encoding_aes_key: str,
    ) -> None:
        self._require_admin(operator)
        try:
            values = {
                WeComAppCredentialKind.CORP_SECRET: validate_wecom_app_credential(
                    WeComAppCredentialKind.CORP_SECRET,
                    corp_secret,
                ),
                WeComAppCredentialKind.CALLBACK_TOKEN: validate_wecom_app_credential(
                    WeComAppCredentialKind.CALLBACK_TOKEN,
                    callback_token,
                ),
                WeComAppCredentialKind.ENCODING_AES_KEY: validate_wecom_app_credential(
                    WeComAppCredentialKind.ENCODING_AES_KEY,
                    encoding_aes_key,
                ),
            }
            (
                operation_id,
                old_status,
                _old_operation_id,
                _started_at,
                _unused,
            ) = self._begin_configuration(connector_id)
        except ValueError:
            raise DomainError(
                422,
                "Invalid WeCom app credential",
            ) from None
        self._run_credential_write(
            connector_id,
            operation_id,
            values=values,
            baseline_status=old_status,
        )

    def inspect_wecom_app_credential_recovery(
        self,
        operator: User,
        connector_id: UUID,
    ) -> WeComAppCredentialRecoveryInspection:
        self._require_admin(operator)
        connector = self._get_connector(connector_id)
        if (
            connector.channel_type != "wecom_app"
            or connector.credential_provisioning_status is None
        ):
            raise DomainError(404, "wecom_app_connector_not_found")
        states = {}
        for kind in _APP_CREDENTIAL_KINDS:
            try:
                value = self._credential_value(connector_id, kind)
                if value is None:
                    state = "missing"
                else:
                    validate_wecom_app_credential(kind, value)
                    state = "present_valid"
            except ValueError:
                state = "invalid"
            except OSError:
                state = "unavailable"
            states[kind.value] = state
        return WeComAppCredentialRecoveryInspection(
            connector_id=connector.id,
            provisioning_status=connector.credential_provisioning_status,
            operation_id=connector.credential_provisioning_operation_id,
            enabled=connector.enabled,
            credential_states=states,
        )

    def recover_wecom_app_credentials(
        self,
        operator: User,
        connector_id: UUID,
        *,
        expected_operation_id: UUID,
        confirm_original_operation_stopped: bool,
        clear: bool,
        corp_secret: str | None = None,
        callback_token: str | None = None,
        encoding_aes_key: str | None = None,
    ) -> None:
        self._require_admin(operator)
        if confirm_original_operation_stopped is not True:
            raise DomainError(
                409,
                "Confirm the original configuration process has stopped; "
                "operation ID does not prove process termination, and "
                "recovery can modify Credential Manager concurrently if "
                "the process is still running",
            )
        if clear:
            values = None
        else:
            values = {
                WeComAppCredentialKind.CORP_SECRET: validate_wecom_app_credential(
                    WeComAppCredentialKind.CORP_SECRET,
                    corp_secret or "",
                ),
                WeComAppCredentialKind.CALLBACK_TOKEN: validate_wecom_app_credential(
                    WeComAppCredentialKind.CALLBACK_TOKEN,
                    callback_token or "",
                ),
                WeComAppCredentialKind.ENCODING_AES_KEY: validate_wecom_app_credential(
                    WeComAppCredentialKind.ENCODING_AES_KEY,
                    encoding_aes_key or "",
                ),
            }
        try:
            operation_id, _old_status, _old_op, _started, _unused = (
                self._begin_configuration(
                    connector_id,
                    recover=True,
                    expected_operation_id=expected_operation_id,
                )
            )
        except ValueError:
            raise DomainError(422, "Invalid WeCom app credential") from None

        if values is not None:
            baseline = self._credential_snapshot(connector_id)
            baseline_status = (
                "configured"
                if self._snapshot_is_complete(baseline)
                else (
                    "not_configured"
                    if self._snapshot_is_empty(baseline)
                    else "partial_failure"
                )
            )
            self._run_credential_write(
                connector_id,
                operation_id,
                values=values,
                baseline_status=baseline_status,
            )
            return

        failed = []
        cleanup_error: BaseException | None = None
        try:
            for kind in _APP_CREDENTIAL_KINDS:
                if self._credential_value(connector_id, kind) is not None:
                    delete_wecom_app_credential(
                        connector_id,
                        kind,
                        store=self.credential_store,
                    )
                if self._credential_value(connector_id, kind) is not None:
                    failed.append(kind.value)
        except BaseException as error:
            cleanup_error = error
            failed = [kind.value for kind in _APP_CREDENTIAL_KINDS]
        if failed:
            if cleanup_error is not None:
                state_saved = self._write_operation_state_best_effort(
                    connector_id,
                    operation_id,
                    status="partial_failure",
                    error_code="credential_recovery_partial_failure",
                )
            else:
                state_saved = self._write_operation_state(
                    connector_id,
                    operation_id,
                    status="partial_failure",
                    error_code="credential_recovery_partial_failure",
                )
            if (
                cleanup_error is not None
                and not isinstance(cleanup_error, Exception)
            ):
                raise cleanup_error
            if not state_saved:
                raise WeComAppCredentialProvisioningError(
                    "credential_status_unconfirmed",
                    connector_id=connector_id,
                    compensation_failed_kinds=tuple(failed),
                )
            raise WeComAppCredentialProvisioningError(
                "credential_recovery_partial_failure",
                connector_id=connector_id,
                compensation_failed_kinds=tuple(failed),
            )
        if not self._write_operation_state(
            connector_id,
            operation_id,
            status="not_configured",
            error_code=None,
        ):
            raise DomainError(409, "credential_status_unconfirmed")

    def enable_connector(
        self,
        operator: User,
        connector_id: UUID,
    ) -> ChannelConnector:
        self._require_admin(operator)
        connector = self._get_connector(connector_id)
        if connector.channel_type == "wecom_app":
            return self._enable_wecom_app_connector(
                connector_id,
            )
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

    def _enable_wecom_app_connector(
        self,
        connector_id: UUID,
    ) -> ChannelConnector:
        connector = self.db.scalar(
            select(ChannelConnector)
            .where(ChannelConnector.id == connector_id)
            .execution_options(populate_existing=True)
        )
        if connector is None or connector.channel_type != "wecom_app":
            raise DomainError(404, "wecom_app_connector_not_found")
        if connector.enabled:
            return connector
        if connector.credential_provisioning_status != "configured":
            raise DomainError(
                409,
                "WeCom app credentials are not configured",
            )
        operation_id = connector.credential_provisioning_operation_id
        if operation_id is None:
            raise DomainError(409, "WeCom app credential state is invalid")
        if self.db.in_transaction():
            self.db.commit()
        try:
            for kind in _APP_CREDENTIAL_KINDS:
                secret = get_wecom_app_credential(
                    connector_id,
                    kind,
                    store=self.credential_store,
                )
                validate_wecom_app_credential(kind, secret)
        except (CredentialNotFoundError, ValueError, OSError):
            raise DomainError(
                409,
                "WeCom app credentials are unavailable or invalid",
            ) from None
        now = utc_now()
        with transaction(self.db):
            changed = self.db.execute(
                update(ChannelConnector)
                .where(
                    ChannelConnector.id == connector_id,
                    ChannelConnector.channel_type == "wecom_app",
                    ChannelConnector.enabled.is_(False),
                    ChannelConnector.credential_provisioning_status
                    == "configured",
                    ChannelConnector.credential_provisioning_operation_id
                    == operation_id,
                )
                .values(enabled=True, updated_at=now)
            )
            if changed.rowcount != 1:
                raise DomainError(
                    409,
                    "WeCom app configuration changed before enable",
                )
        self.db.expire_all()
        enabled = self.db.get(ChannelConnector, connector_id)
        if enabled is None:
            raise RuntimeError("Enabled WeCom app connector disappeared")
        return enabled

    def disable_connector(
        self,
        operator: User,
        connector_id: UUID,
    ) -> ChannelConnector:
        self._require_admin(operator)
        with transaction(self.db):
            connector = self._lock_connector(connector_id)
            if connector.channel_type not in {"wecom", "wecom_app"}:
                raise DomainError(409, "Unsupported channel connector")
            connector.enabled = False
            self.db.flush()
        return connector

    def connector_status(self, operator: User) -> list[ChannelConnectorStatus]:
        self._require_admin(operator)
        result: list[ChannelConnectorStatus] = []
        for connector in self.list_connectors(operator):
            configured_kinds: tuple[str, ...] = ()
            if connector.channel_type == "wecom":
                expected_target = get_channel_secret_target(connector.id)
                target_matches = connector.secret_target == expected_target
                configured = target_matches and channel_secret_exists(
                    connector.id,
                    store=self.credential_store,
                )
            else:
                configured = False
                configured_kinds = tuple(
                    kind.value
                    for kind in _APP_CREDENTIAL_KINDS
                    if wecom_app_credential_exists(
                        connector.id,
                        kind,
                        store=self.credential_store,
                    )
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
                    corp_id=connector.corp_id,
                    agent_id=connector.agent_id,
                    callback_key=connector.callback_key,
                    credential_provisioning_status=(
                        connector.credential_provisioning_status
                    ),
                    credential_provisioning_operation_id=(
                        connector.credential_provisioning_operation_id
                    ),
                    credential_provisioning_error_code=(
                        connector.credential_provisioning_error_code
                    ),
                    configured_credential_kinds=configured_kinds,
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
