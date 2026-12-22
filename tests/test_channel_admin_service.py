from uuid import uuid4
import threading

import pytest
from sqlalchemy import create_engine, event
from sqlalchemy.orm import sessionmaker

from backend.security.channel_credentials import (
    WeComAppCredentialKind,
    get_channel_secret_target,
    get_wecom_app_credential,
    get_wecom_app_credential_target,
    set_channel_secret,
    set_wecom_app_credential,
    wecom_app_credential_exists,
)
from backend.security.credential_store import InMemoryCredentialStore
from backend.services.channel_admin_service import ChannelAdminService
from backend.services.channel_admin_service import (
    WeComAppCredentialProvisioningError,
)
from backend.services.errors import DomainError
from backend.storage.models import Base, ChannelConnector, ChannelIdentity, User
from backend.storage.models.base import utc_now


APP_AES_KEY = "A" * 43


def _app_credentials():
    return {
        "corp_secret": "test-corp-secret",
        "callback_token": "test-callback-token",
        "encoding_aes_key": APP_AES_KEY,
    }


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


def test_wecom_app_connector_lifecycle_and_field_isolation(db):
    admin = _admin(db, username="app-admin")
    store = InMemoryCredentialStore()
    callback_key = "K" * 43
    service = ChannelAdminService(
        db,
        store,
        callback_key_factory=lambda: callback_key,
    )

    connector = service.create_wecom_app_connector(
        admin,
        corp_id="corp-test",
        agent_id=10001,
    )
    assert connector.channel_type == "wecom_app"
    assert connector.enabled is False
    assert connector.bot_id is None
    assert connector.secret_target is None
    assert connector.corp_id == "corp-test"
    assert connector.agent_id == 10001
    assert connector.callback_key == callback_key
    assert connector.credential_provisioning_status == "not_configured"

    with pytest.raises(DomainError) as missing:
        service.enable_connector(admin, connector.id)
    assert missing.value.status_code == 409

    values = _app_credentials()
    service.configure_wecom_app_credentials(
        admin,
        connector.id,
        **values,
    )
    refreshed = db.get(ChannelConnector, connector.id)
    db.refresh(refreshed)
    assert refreshed.credential_provisioning_status == "configured"
    assert refreshed.credential_provisioning_operation_id is not None
    assert refreshed.credential_provisioning_error_code is None
    for kind in WeComAppCredentialKind:
        assert get_wecom_app_credential(
            connector.id,
            kind,
            store=store,
        ) == values[kind.value]

    enabled = service.enable_connector(admin, connector.id)
    assert enabled.enabled is True
    status = service.connector_status(admin)[0]
    assert status.channel_type == "wecom_app"
    assert status.bot_id is None
    assert status.corp_id == "corp-test"
    assert status.agent_id == 10001
    assert status.callback_key == callback_key
    assert status.secret_configured is False
    assert status.configured_credential_kinds == tuple(
        kind.value for kind in WeComAppCredentialKind
    )
    assert "test-corp-secret" not in repr(status)

    with pytest.raises(DomainError) as duplicate:
        service.create_wecom_app_connector(
            admin,
            corp_id="corp-test",
            agent_id=10001,
        )
    assert duplicate.value.status_code == 409


@pytest.mark.parametrize("confirmation", [False, None, 1, 0])
def test_recovery_confirmation_requires_strict_true(
    db,
    confirmation,
):
    class NoAccessStore(InMemoryCredentialStore):
        def get(self, target: str) -> str:
            raise AssertionError("CredentialStore.get must not be called")

        def set(self, target: str, secret: str) -> None:
            raise AssertionError("CredentialStore.set must not be called")

        def delete(self, target: str) -> bool:
            raise AssertionError("CredentialStore.delete must not be called")

        def exists(self, target: str) -> bool:
            raise AssertionError("CredentialStore.exists must not be called")

    admin = _admin(db, username=f"strict-confirm-{confirmation}")
    service = ChannelAdminService(
        db,
        NoAccessStore(),
        callback_key_factory=lambda: "q" * 43,
    )
    connector = service.create_wecom_app_connector(
        admin,
        corp_id=f"corp-strict-{confirmation}",
        agent_id=15,
    )
    operation_id = uuid4()
    stored = db.get(ChannelConnector, connector.id)
    stored.credential_provisioning_status = "configuring"
    stored.credential_provisioning_operation_id = operation_id
    stored.credential_provisioning_started_at = utc_now()
    db.commit()

    with pytest.raises(DomainError) as rejected:
        service.recover_wecom_app_credentials(
            admin,
            connector.id,
            expected_operation_id=operation_id,
            confirm_original_operation_stopped=confirmation,
            clear=True,
        )

    assert rejected.value.status_code == 409
    db.expire_all()
    stored = db.get(ChannelConnector, connector.id)
    assert stored.credential_provisioning_status == "configuring"
    assert stored.credential_provisioning_operation_id == operation_id
    assert stored.enabled is False


class _FailingCredentialStore(InMemoryCredentialStore):
    def __init__(
        self,
        *,
        fail_set_suffix=None,
        fail_delete_suffix=None,
        fail_set_enabled=True,
    ):
        super().__init__()
        self.fail_set_suffix = fail_set_suffix
        self.fail_delete_suffix = fail_delete_suffix
        self.fail_set_once = fail_set_enabled

    def set(self, target: str, secret: str) -> None:
        super().set(target, secret)
        if (
            self.fail_set_once
            and self.fail_set_suffix is not None
            and target.endswith(self.fail_set_suffix)
        ):
            self.fail_set_once = False
            raise OSError("simulated credential write failure")

    def delete(self, target: str) -> bool:
        if (
            self.fail_delete_suffix is not None
            and target.endswith(self.fail_delete_suffix)
        ):
            raise OSError("simulated credential delete failure")
        return super().delete(target)


def test_wecom_app_credential_failure_compensates_or_reports_partial(db):
    admin = _admin(db, username="credential-admin")
    clean_store = _FailingCredentialStore(
        fail_set_suffix="/callback_token",
    )
    service = ChannelAdminService(
        db,
        clean_store,
        callback_key_factory=lambda: "C" * 43,
    )
    connector = service.create_wecom_app_connector(
        admin,
        corp_id="corp-clean",
        agent_id=1,
    )

    with pytest.raises(WeComAppCredentialProvisioningError) as clean:
        service.configure_wecom_app_credentials(
            admin,
            connector.id,
            **_app_credentials(),
        )
    assert clean.value.error_code == "credential_provisioning_failed"
    assert clean.value.compensation_failed_kinds == ()
    db.expire_all()
    stored = db.get(ChannelConnector, connector.id)
    assert stored.credential_provisioning_status == "not_configured"
    assert all(
        not wecom_app_credential_exists(
            connector.id,
            kind,
            store=clean_store,
        )
        for kind in WeComAppCredentialKind
    )

    partial_store = _FailingCredentialStore(
        fail_set_suffix="/callback_token",
        fail_delete_suffix="/corp_secret",
    )
    partial = ChannelAdminService(
        db,
        partial_store,
        callback_key_factory=lambda: "P" * 43,
    )
    partial_connector = partial.create_wecom_app_connector(
        admin,
        corp_id="corp-partial",
        agent_id=2,
    )
    with pytest.raises(
        WeComAppCredentialProvisioningError
    ) as failed:
        partial.configure_wecom_app_credentials(
            admin,
            partial_connector.id,
            **_app_credentials(),
        )
    assert (
        failed.value.error_code
        == "credential_provisioning_partial_failure"
    )
    assert failed.value.compensation_failed_kinds == ("corp_secret",)
    db.expire_all()
    stored = db.get(ChannelConnector, partial_connector.id)
    assert stored.credential_provisioning_status == "partial_failure"
    assert stored.credential_provisioning_error_code == (
        "credential_compensation_partial_failure"
    )


def test_failed_rotation_restores_previous_complete_configuration(db):
    admin = _admin(db, username="rotation-admin")
    store = _FailingCredentialStore(
        fail_set_suffix="/callback_token",
        fail_set_enabled=False,
    )
    service = ChannelAdminService(
        db,
        store,
        callback_key_factory=lambda: "O" * 43,
    )
    connector = service.create_wecom_app_connector(
        admin,
        corp_id="corp-rotation",
        agent_id=7,
    )
    old_values = _app_credentials()
    service.configure_wecom_app_credentials(
        admin,
        connector.id,
        **old_values,
    )
    db.expire_all()
    assert db.get(
        ChannelConnector,
        connector.id,
    ).credential_provisioning_status == "configured"

    store.fail_set_once = True
    with pytest.raises(
        WeComAppCredentialProvisioningError
    ) as failed:
        service.configure_wecom_app_credentials(
            admin,
            connector.id,
            corp_secret="new-corp-secret",
            callback_token="new-callback-token",
            encoding_aes_key="B" * 43,
        )
    assert failed.value.error_code == "credential_provisioning_failed"
    db.expire_all()
    stored = db.get(ChannelConnector, connector.id)
    assert stored.credential_provisioning_status == "configured"
    for kind in WeComAppCredentialKind:
        assert get_wecom_app_credential(
            connector.id,
            kind,
            store=store,
        ) == old_values[kind.value]


def test_wecom_app_configuring_and_partial_require_explicit_recovery(db):
    admin = _admin(db, username="recovery-admin")
    store = InMemoryCredentialStore()
    service = ChannelAdminService(
        db,
        store,
        callback_key_factory=lambda: "R" * 43,
    )
    connector = service.create_wecom_app_connector(
        admin,
        corp_id="corp-recovery",
        agent_id=3,
    )
    operation_id = uuid4()
    stored = db.get(ChannelConnector, connector.id)
    stored.credential_provisioning_status = "configuring"
    stored.credential_provisioning_operation_id = operation_id
    from backend.storage.models.base import utc_now

    stored.credential_provisioning_started_at = utc_now()
    db.commit()
    set_wecom_app_credential(
        connector.id,
        WeComAppCredentialKind.CORP_SECRET,
        "partial-corp-secret",
        store=store,
    )

    with pytest.raises(DomainError) as configure:
        service.configure_wecom_app_credentials(
            admin,
            connector.id,
            **_app_credentials(),
        )
    assert configure.value.status_code == 409
    with pytest.raises(DomainError) as enable:
        service.enable_connector(admin, connector.id)
    assert enable.value.status_code == 409

    inspection = service.inspect_wecom_app_credential_recovery(
        admin,
        connector.id,
    )
    assert inspection.provisioning_status == "configuring"
    assert inspection.credential_states["corp_secret"] == "present_valid"
    assert inspection.credential_states["callback_token"] == "missing"

    service.recover_wecom_app_credentials(
        admin,
        connector.id,
        expected_operation_id=operation_id,
        confirm_original_operation_stopped=True,
        clear=True,
    )
    db.expire_all()
    recovered = db.get(ChannelConnector, connector.id)
    assert recovered.credential_provisioning_status == "not_configured"
    assert recovered.enabled is False
    assert all(
        not wecom_app_credential_exists(
            connector.id,
            kind,
            store=store,
        )
        for kind in WeComAppCredentialKind
    )


class _BlockingCredentialStore(InMemoryCredentialStore):
    def __init__(self):
        super().__init__()
        self.entered = threading.Event()
        self.release = threading.Event()
        self.block_once = True

    def set(self, target: str, secret: str) -> None:
        super().set(target, secret)
        if self.block_once:
            self.block_once = False
            self.entered.set()
            self.release.wait(timeout=5)


def test_wecom_app_configuration_has_persistent_cross_session_ownership(
    db,
    engine,
):
    admin = _admin(db, username="concurrent-admin")
    store = _BlockingCredentialStore()
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    with factory() as seed_db:
        seed_service = ChannelAdminService(
            seed_db,
            store,
            callback_key_factory=lambda: "S" * 43,
        )
        connector = seed_service.create_wecom_app_connector(
            admin,
            corp_id="corp-concurrent",
            agent_id=4,
        )
        connector_id = connector.id

    result = {}

    def first():
        try:
            with factory() as thread_db:
                ChannelAdminService(thread_db, store).configure_wecom_app_credentials(
                    admin,
                    connector_id,
                    **_app_credentials(),
                )
            result["first"] = "ok"
        except BaseException as error:
            result["first"] = error

    worker = threading.Thread(target=first)
    worker.start()
    assert store.entered.wait(timeout=2)

    with factory() as second_db:
        second = ChannelAdminService(second_db, store)
        with pytest.raises(DomainError) as configure:
            second.configure_wecom_app_credentials(
                admin,
                connector_id,
                **_app_credentials(),
            )
        assert configure.value.status_code == 409
        with pytest.raises(DomainError) as enable:
            second.enable_connector(admin, connector_id)
        assert enable.value.status_code == 409
        disabled = second.disable_connector(admin, connector_id)
        assert disabled.enabled is False
        assert (
            disabled.credential_provisioning_status
            == "configuring"
        )
        operation_id = disabled.credential_provisioning_operation_id
        assert operation_id is not None
        with pytest.raises(DomainError) as recovery:
            second.recover_wecom_app_credentials(
                admin,
                connector_id,
                expected_operation_id=operation_id,
                confirm_original_operation_stopped=False,
                clear=True,
            )
        assert recovery.value.detail.startswith(
            "Confirm the original configuration process has stopped"
        )
        second_db.expire_all()
        still_configuring = second_db.get(
            ChannelConnector,
            connector_id,
        )
        assert (
            still_configuring.credential_provisioning_operation_id
            == operation_id
        )

    store.release.set()
    worker.join(timeout=5)
    assert not worker.is_alive()
    assert result == {"first": "ok"}


def test_recovery_can_reconfigure_partial_state(db):
    admin = _admin(db, username="reconfigure-admin")
    store = InMemoryCredentialStore()
    service = ChannelAdminService(
        db,
        store,
        callback_key_factory=lambda: "T" * 43,
    )
    connector = service.create_wecom_app_connector(
        admin,
        corp_id="corp-reconfigure",
        agent_id=5,
    )
    operation_id = uuid4()
    stored = db.get(ChannelConnector, connector.id)
    stored.credential_provisioning_status = "partial_failure"
    stored.credential_provisioning_operation_id = operation_id
    stored.credential_provisioning_started_at = utc_now()
    stored.credential_provisioning_error_code = (
        "credential_compensation_partial_failure"
    )
    db.commit()
    set_wecom_app_credential(
        connector.id,
        WeComAppCredentialKind.CORP_SECRET,
        "old-partial-secret",
        store=store,
    )

    service.recover_wecom_app_credentials(
        admin,
        connector.id,
        expected_operation_id=operation_id,
        confirm_original_operation_stopped=True,
        clear=False,
        **_app_credentials(),
    )

    db.expire_all()
    recovered = db.get(ChannelConnector, connector.id)
    assert recovered.credential_provisioning_status == "configured"
    assert recovered.enabled is False
    assert get_wecom_app_credential(
        connector.id,
        WeComAppCredentialKind.ENCODING_AES_KEY,
        store=store,
    ) == APP_AES_KEY


class _BaseExceptionDeleteStore(InMemoryCredentialStore):
    def delete(self, target: str) -> bool:
        raise KeyboardInterrupt("simulated delete interrupt")


def test_recovery_cleanup_base_exception_is_not_swallowed(db):
    admin = _admin(db, username="interrupt-admin")
    store = _BaseExceptionDeleteStore()
    service = ChannelAdminService(
        db,
        store,
        callback_key_factory=lambda: "U" * 43,
    )
    connector = service.create_wecom_app_connector(
        admin,
        corp_id="corp-interrupt",
        agent_id=6,
    )
    operation_id = uuid4()
    stored = db.get(ChannelConnector, connector.id)
    stored.credential_provisioning_status = "configuring"
    stored.credential_provisioning_operation_id = operation_id
    stored.credential_provisioning_started_at = utc_now()
    db.commit()
    set_wecom_app_credential(
        connector.id,
        WeComAppCredentialKind.CORP_SECRET,
        "interrupt-secret",
        store=store,
    )

    with pytest.raises(KeyboardInterrupt):
        service.recover_wecom_app_credentials(
            admin,
            connector.id,
            expected_operation_id=operation_id,
            confirm_original_operation_stopped=True,
            clear=True,
        )

    db.expire_all()
    stored = db.get(ChannelConnector, connector.id)
    assert stored.credential_provisioning_status == "partial_failure"
    assert stored.enabled is False


class _RaisingCredentialStore(InMemoryCredentialStore):
    def __init__(self, *, write_error=None, delete_error=None):
        super().__init__()
        self.write_error = write_error
        self.delete_error = delete_error

    def set(self, target: str, secret: str) -> None:
        super().set(target, secret)
        if (
            self.write_error is not None
            and target.endswith("/callback_token")
        ):
            raise self.write_error

    def delete(self, target: str) -> bool:
        if self.delete_error is not None:
            raise self.delete_error
        return super().delete(target)


class _StateRaisingAdminService(ChannelAdminService):
    def __init__(
        self,
        db,
        credential_store,
        *,
        state_error,
        failing_status,
        callback_key_factory,
    ):
        super().__init__(
            db,
            credential_store,
            callback_key_factory=callback_key_factory,
        )
        self.state_error = state_error
        self.failing_status = failing_status

    def _write_operation_state(self, *args, **kwargs):
        if kwargs.get("status") == self.failing_status:
            raise self.state_error
        return super()._write_operation_state(*args, **kwargs)


@pytest.mark.parametrize(
    ("original_error", "state_error"),
    [
        (
            KeyboardInterrupt("original keyboard interrupt"),
            SystemExit("state system exit"),
        ),
        (
            SystemExit("original system exit"),
            KeyboardInterrupt("state keyboard interrupt"),
        ),
    ],
)
def test_configuration_compensation_preserves_original_base_exception(
    db,
    original_error,
    state_error,
):
    admin = _admin(db, username="base-priority-admin")
    store = _RaisingCredentialStore(write_error=original_error)
    service = _StateRaisingAdminService(
        db,
        store,
        state_error=state_error,
        failing_status="not_configured",
        callback_key_factory=lambda: "Y" * 43,
    )
    connector = service.create_wecom_app_connector(
        admin,
        corp_id="corp-base-priority",
        agent_id=11,
    )

    with pytest.raises(type(original_error)) as caught:
        service.configure_wecom_app_credentials(
            admin,
            connector.id,
            **_app_credentials(),
        )

    assert caught.value is original_error
    db.expire_all()
    stored = db.get(ChannelConnector, connector.id)
    assert stored.credential_provisioning_status == "configuring"
    assert stored.enabled is False


@pytest.mark.parametrize(
    ("original_error", "state_error"),
    [
        (
            KeyboardInterrupt("cleanup keyboard interrupt"),
            SystemExit("cleanup state system exit"),
        ),
        (
            SystemExit("cleanup system exit"),
            KeyboardInterrupt("cleanup state keyboard interrupt"),
        ),
    ],
)
def test_recovery_cleanup_preserves_original_base_exception(
    db,
    original_error,
    state_error,
):
    admin = _admin(db, username="cleanup-base-priority-admin")
    store = _RaisingCredentialStore(delete_error=original_error)
    service = _StateRaisingAdminService(
        db,
        store,
        state_error=state_error,
        failing_status="partial_failure",
        callback_key_factory=lambda: "Z" * 43,
    )
    connector = service.create_wecom_app_connector(
        admin,
        corp_id="corp-cleanup-priority",
        agent_id=12,
    )
    operation_id = uuid4()
    stored = db.get(ChannelConnector, connector.id)
    stored.credential_provisioning_status = "configuring"
    stored.credential_provisioning_operation_id = operation_id
    stored.credential_provisioning_started_at = utc_now()
    db.commit()
    set_wecom_app_credential(
        connector.id,
        WeComAppCredentialKind.CORP_SECRET,
        "secret-before-cleanup-interrupt",
        store=store,
    )

    with pytest.raises(type(original_error)) as caught:
        service.recover_wecom_app_credentials(
            admin,
            connector.id,
            expected_operation_id=operation_id,
            confirm_original_operation_stopped=True,
            clear=True,
        )

    assert caught.value is original_error
    db.expire_all()
    stored = db.get(ChannelConnector, connector.id)
    assert stored.credential_provisioning_status == "configuring"
    assert stored.enabled is False


def test_normal_success_path_does_not_swallow_state_base_exception(db):
    admin = _admin(db, username="normal-state-base-admin")
    store = InMemoryCredentialStore()
    state_error = SystemExit("normal path state exit")
    service = _StateRaisingAdminService(
        db,
        store,
        state_error=state_error,
        failing_status="configured",
        callback_key_factory=lambda: "n" * 43,
    )
    connector = service.create_wecom_app_connector(
        admin,
        corp_id="corp-normal-state",
        agent_id=13,
    )

    with pytest.raises(SystemExit) as caught:
        service.configure_wecom_app_credentials(
            admin,
            connector.id,
            **_app_credentials(),
        )

    assert caught.value is state_error
    db.expire_all()
    stored = db.get(ChannelConnector, connector.id)
    assert stored.credential_provisioning_status == "configuring"
    assert stored.enabled is False


def test_ordinary_exception_with_state_write_failure_is_unconfirmed(db):
    admin = _admin(db, username="ordinary-state-failure-admin")
    original_error = OSError("original credential write failure")
    store = _RaisingCredentialStore(write_error=original_error)
    service = _StateRaisingAdminService(
        db,
        store,
        state_error=RuntimeError("state write failed"),
        failing_status="not_configured",
        callback_key_factory=lambda: "o" * 43,
    )
    connector = service.create_wecom_app_connector(
        admin,
        corp_id="corp-ordinary-state",
        agent_id=14,
    )

    with pytest.raises(
        WeComAppCredentialProvisioningError
    ) as caught:
        service.configure_wecom_app_credentials(
            admin,
            connector.id,
            **_app_credentials(),
        )

    assert caught.value.error_code == "credential_status_unconfirmed"
    db.expire_all()
    stored = db.get(ChannelConnector, connector.id)
    assert stored.credential_provisioning_status == "configuring"
    assert stored.enabled is False


class _CompensationRaceStore(InMemoryCredentialStore):
    def __init__(self):
        super().__init__()
        self.fail_callback_write = True
        self.compensation_started = False
        self.inject_conflict_next_read = False

    def get(self, target: str) -> str:
        value = super().get(target)
        if target.endswith("/corp_secret"):
            if self.inject_conflict_next_read:
                other_value = "other-operation-secret"
                self._values[target] = other_value
                self.inject_conflict_next_read = False
                return other_value
            if self.compensation_started:
                self.inject_conflict_next_read = True
        return value

    def set(self, target: str, secret: str) -> None:
        super().set(target, secret)
        if (
            self.fail_callback_write
            and target.endswith("/callback_token")
        ):
            self.fail_callback_write = False
            self.compensation_started = True
            raise OSError("simulated callback token failure")


def test_credential_compensation_does_not_overwrite_second_read_conflict(
    db,
):
    admin = _admin(db, username="compensation-race-admin")
    store = _CompensationRaceStore()
    service = ChannelAdminService(
        db,
        store,
        callback_key_factory=lambda: "V" * 43,
    )
    connector = service.create_wecom_app_connector(
        admin,
        corp_id="corp-compensation-race",
        agent_id=8,
    )

    with pytest.raises(
        WeComAppCredentialProvisioningError
    ) as failed:
        service.configure_wecom_app_credentials(
            admin,
            connector.id,
            **_app_credentials(),
        )

    assert failed.value.error_code == "credential_provisioning_partial_failure"
    assert failed.value.compensation_failed_kinds == ("corp_secret",)
    assert get_wecom_app_credential(
        connector.id,
        WeComAppCredentialKind.CORP_SECRET,
        store=store,
    ) == "other-operation-secret"
    db.expire_all()
    stored = db.get(ChannelConnector, connector.id)
    assert stored.credential_provisioning_status == "partial_failure"
    assert stored.enabled is False


def test_recovery_clear_reports_unconfirmed_state_without_overwrite(db):
    admin = _admin(db, username="unconfirmed-admin")
    store = InMemoryCredentialStore()
    service = ChannelAdminService(
        db,
        store,
        callback_key_factory=lambda: "W" * 43,
    )
    connector = service.create_wecom_app_connector(
        admin,
        corp_id="corp-unconfirmed",
        agent_id=9,
    )
    operation_id = uuid4()
    stored = db.get(ChannelConnector, connector.id)
    stored.credential_provisioning_status = "configuring"
    stored.credential_provisioning_operation_id = operation_id
    stored.credential_provisioning_started_at = utc_now()
    db.commit()
    set_wecom_app_credential(
        connector.id,
        WeComAppCredentialKind.CORP_SECRET,
        "secret-to-clear",
        store=store,
    )

    original = service._write_operation_state

    def reject_final_state(*args, **kwargs):
        if kwargs.get("status") == "not_configured":
            return False
        return original(*args, **kwargs)

    service._write_operation_state = reject_final_state
    with pytest.raises(DomainError) as unconfirmed:
        service.recover_wecom_app_credentials(
            admin,
            connector.id,
            expected_operation_id=operation_id,
            confirm_original_operation_stopped=True,
            clear=True,
        )

    assert unconfirmed.value.detail == "credential_status_unconfirmed"
    db.expire_all()
    stored = db.get(ChannelConnector, connector.id)
    assert stored.credential_provisioning_status == "configuring"
    assert stored.credential_provisioning_operation_id != operation_id
    assert stored.enabled is False
    assert not wecom_app_credential_exists(
        connector.id,
        WeComAppCredentialKind.CORP_SECRET,
        store=store,
    )


def test_recovery_clear_handles_sqlite_busy_retries_exhausted(tmp_path):
    database_path = tmp_path / "recovery-busy.db"
    engine = create_engine(f"sqlite:///{database_path.as_posix()}")

    @event.listens_for(engine, "connect")
    def configure(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("PRAGMA busy_timeout=1")

    try:
        Base.metadata.create_all(engine)
        factory = sessionmaker(bind=engine, expire_on_commit=False)
        store = InMemoryCredentialStore()
        with factory() as db:
            admin = _admin(db, username="busy-recovery-admin")
            service = ChannelAdminService(
                db,
                store,
                callback_key_factory=lambda: "X" * 43,
            )
            connector = service.create_wecom_app_connector(
                admin,
                corp_id="corp-busy-recovery",
                agent_id=10,
            )
            operation_id = uuid4()
            stored = db.get(ChannelConnector, connector.id)
            stored.credential_provisioning_status = "configuring"
            stored.credential_provisioning_operation_id = operation_id
            stored.credential_provisioning_started_at = utc_now()
            db.commit()
            connector_id = connector.id
        set_wecom_app_credential(
            connector_id,
            WeComAppCredentialKind.CORP_SECRET,
            "secret-before-busy-clear",
            store=store,
        )

        blocker = None
        with factory() as db:
            admin = db.get(User, admin.id)
            service = ChannelAdminService(db, store)
            original = service._write_operation_state

            def lock_during_final_state(*args, **kwargs):
                nonlocal blocker
                if kwargs.get("status") == "not_configured":
                    blocker = engine.connect()
                    blocker.exec_driver_sql("BEGIN IMMEDIATE")
                return original(*args, **kwargs)

            service._write_operation_state = lock_during_final_state
            with pytest.raises(DomainError) as unconfirmed:
                service.recover_wecom_app_credentials(
                    admin,
                    connector_id,
                    expected_operation_id=operation_id,
                    confirm_original_operation_stopped=True,
                    clear=True,
                )
            assert unconfirmed.value.detail == "credential_status_unconfirmed"

        assert blocker is not None
        blocker.rollback()
        blocker.close()
        with factory() as verify:
            stored = verify.get(ChannelConnector, connector_id)
            assert stored.credential_provisioning_status == "configuring"
            assert stored.credential_provisioning_operation_id != operation_id
            assert stored.enabled is False
    finally:
        engine.dispose()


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
