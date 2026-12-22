from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import select
from sqlalchemy.orm import sessionmaker

from backend import channel_cli
from backend import cli
from backend.security.channel_credentials import (
    WeComAppCredentialKind,
    get_channel_secret_target,
    get_wecom_app_credential,
)
from backend.security.credential_store import InMemoryCredentialStore
from backend.security.password import hash_password
from backend.services.channel_admin_service import ChannelAdminService
from backend.storage.models import (
    ChannelConnector,
    ChannelIdentity,
    ChannelInboundMessage,
    ChannelOutboxMessage,
    User,
)
from backend.storage.models.base import utc_now


ADMIN_PASSWORD = "channel-admin-password-123"
USER_PASSWORD = "channel-user-password-123"
BOT_SECRET = "bot-secret-must-not-appear"
APP_AES_KEY = "A" * 43


@pytest.fixture
def channel_env(engine, monkeypatch):
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    with factory() as db:
        admin = User(
            username="channel-admin",
            display_name="Channel Admin",
            password_hash=hash_password(ADMIN_PASSWORD),
            status="active",
            role="admin",
        )
        target = User(
            username="channel-target",
            display_name="Display Name Must Not Be Identity",
            password_hash=hash_password(USER_PASSWORD),
            status="active",
            role="user",
        )
        db.add_all([admin, target])
        db.commit()
        admin_id = admin.id
        target_id = target.id

    store = InMemoryCredentialStore()
    monkeypatch.setattr(cli, "SessionLocal", factory)
    monkeypatch.setattr(channel_cli, "get_credential_store", lambda: store)
    return SimpleNamespace(
        factory=factory,
        store=store,
        admin_id=admin_id,
        target_id=target_id,
    )


def _invoke(monkeypatch, admin_username, hidden_values, argv):
    monkeypatch.setattr("builtins.input", lambda _prompt: admin_username)
    values = iter(hidden_values)
    prompts: list[str] = []

    def hidden(prompt: str) -> str:
        prompts.append(prompt)
        return next(values)

    monkeypatch.setattr(cli.getpass, "getpass", hidden)
    cli.main(argv)
    return prompts


def test_channel_cli_lifecycle_never_outputs_secret(
    channel_env,
    monkeypatch,
    capsys,
):
    _invoke(
        monkeypatch,
        "channel-admin",
        [ADMIN_PASSWORD],
        ["channel", "create-wecom", "--bot-id", "cli-bot"],
    )
    capsys.readouterr()
    with channel_env.factory() as db:
        connector = db.scalar(
            select(ChannelConnector).where(ChannelConnector.bot_id == "cli-bot")
        )
        assert connector is not None
        connector_id = connector.id
        assert connector.enabled is False

    with pytest.raises(SystemExit, match="secret is not configured"):
        _invoke(
            monkeypatch,
            "channel-admin",
            [ADMIN_PASSWORD],
            ["channel", "enable", str(connector_id)],
        )
    capsys.readouterr()

    prompts = _invoke(
        monkeypatch,
        "channel-admin",
        [ADMIN_PASSWORD, BOT_SECRET],
        ["channel", "set-secret", str(connector_id)],
    )
    output = capsys.readouterr()
    assert prompts == ["RemoteAgent admin password: ", "Bot Secret: "]
    assert BOT_SECRET not in output.out
    assert BOT_SECRET not in output.err
    assert channel_env.store.get(get_channel_secret_target(connector_id)) == BOT_SECRET

    _invoke(
        monkeypatch,
        "channel-admin",
        [ADMIN_PASSWORD],
        ["channel", "enable", str(connector_id)],
    )
    capsys.readouterr()
    with channel_env.factory() as db:
        assert db.get(ChannelConnector, connector_id).enabled is True

    with pytest.raises(SystemExit, match="Disable the connector"):
        _invoke(
            monkeypatch,
            "channel-admin",
            [ADMIN_PASSWORD],
            ["channel", "set-secret", str(connector_id)],
        )
    capsys.readouterr()
    assert channel_env.store.get(get_channel_secret_target(connector_id)) == BOT_SECRET

    _invoke(
        monkeypatch,
        "channel-admin",
        [ADMIN_PASSWORD],
        [
            "channel",
            "bind",
            "--connector-id",
            str(connector_id),
            "--platform-user-id",
            "wecom-cli-user",
            "--username",
            "channel-target",
        ],
    )
    capsys.readouterr()
    with channel_env.factory() as db:
        identity = db.scalar(
            select(ChannelIdentity).where(
                ChannelIdentity.connector_id == connector_id
            )
        )
        assert identity is not None
        identity_id = identity.id
        assert identity.user_id == channel_env.target_id
        assert identity.enabled is True

    _invoke(
        monkeypatch,
        "channel-admin",
        [ADMIN_PASSWORD],
        ["channel", "list-bindings"],
    )
    listing = capsys.readouterr().out
    assert str(identity_id) in listing
    assert "Platform userid: wecom-cli-user" in listing
    assert "RemoteAgent username: channel-target" in listing
    assert "Display Name Must Not Be Identity" not in listing
    assert BOT_SECRET not in listing

    _invoke(
        monkeypatch,
        "channel-admin",
        [ADMIN_PASSWORD],
        ["channel", "disable-binding", str(identity_id)],
    )
    capsys.readouterr()
    with channel_env.factory() as db:
        identity = db.get(ChannelIdentity, identity_id)
        assert identity.enabled is False and identity.revoked_at is None
    _invoke(
        monkeypatch,
        "channel-admin",
        [ADMIN_PASSWORD],
        ["channel", "enable-binding", str(identity_id)],
    )
    capsys.readouterr()
    with channel_env.factory() as db:
        assert db.get(ChannelIdentity, identity_id).enabled is True

    _invoke(
        monkeypatch,
        "channel-admin",
        [ADMIN_PASSWORD],
        ["channel", "revoke-binding", str(identity_id)],
    )
    capsys.readouterr()
    with channel_env.factory() as db:
        identity = db.get(ChannelIdentity, identity_id)
        assert identity.enabled is False and identity.revoked_at is not None
    with pytest.raises(SystemExit, match="cannot be enabled"):
        _invoke(
            monkeypatch,
            "channel-admin",
            [ADMIN_PASSWORD],
            ["channel", "enable-binding", str(identity_id)],
        )
    capsys.readouterr()

    _invoke(
        monkeypatch,
        "channel-admin",
        [ADMIN_PASSWORD],
        ["channel", "disable", str(connector_id)],
    )
    capsys.readouterr()
    _invoke(
        monkeypatch,
        "channel-admin",
        [ADMIN_PASSWORD],
        ["channel", "status"],
    )
    status = capsys.readouterr().out
    assert str(connector_id) in status
    assert "Channel: wecom" in status
    assert "Bot ID: cli-bot" in status
    assert "Enabled: False" in status
    assert "Secret configured: True" in status
    assert "Bindings: 1" in status
    assert BOT_SECRET not in status
    assert str(get_channel_secret_target(connector_id)) not in status


def test_channel_cli_manually_requeues_only_delivery_unknown(
    channel_env,
    monkeypatch,
    capsys,
):
    with channel_env.factory() as db:
        connector = ChannelConnector(
            channel_type="wecom",
            enabled=True,
            bot_id="retry-cli-bot",
            secret_target=f"RemoteAgent/Channels/WeCom/{uuid4()}",
        )
        db.add(connector)
        db.flush()
        identity = ChannelIdentity(
            connector_id=connector.id,
            platform_user_id="retry-cli-user",
            user_id=channel_env.target_id,
        )
        db.add(identity)
        db.flush()
        inbound = ChannelInboundMessage(
            connector_id=connector.id,
            identity_id=identity.id,
            platform_message_id="retry-cli-message",
            command_status="completed",
            result_code="task_created",
        )
        db.add(inbound)
        db.flush()
        outbox = ChannelOutboxMessage(
            connector_id=connector.id,
            identity_id=identity.id,
            message_kind="task_succeeded",
            message_type="markdown",
            dedupe_key="manual-retry-cli",
            source_inbound_message_id=inbound.id,
            source_task_event_id=None,
            task_id=None,
            payload_summary="synthetic-safe-message",
            status="failed",
            attempt_count=3,
            last_error_code="delivery_unknown",
        )
        db.add(outbox)
        db.commit()
        outbox_id = outbox.id

    _invoke(
        monkeypatch,
        "channel-admin",
        [ADMIN_PASSWORD],
        ["channel", "retry-delivery-unknown", str(outbox_id)],
    )
    output = capsys.readouterr()
    assert f"Outbox id={outbox_id} requeued" in output.out
    assert ADMIN_PASSWORD not in output.out + output.err
    with channel_env.factory() as db:
        stored = db.get(ChannelOutboxMessage, outbox_id)
        assert stored.status == "pending"
        assert stored.attempt_count == 0
        assert stored.last_error_code is None
        assert stored.next_attempt_at is None
    with pytest.raises(SystemExit, match="not awaiting delivery_unknown retry"):
        _invoke(
            monkeypatch,
            "channel-admin",
            [ADMIN_PASSWORD],
            ["channel", "retry-delivery-unknown", str(outbox_id)],
        )
    capsys.readouterr()


def test_channel_cli_rejects_non_admin_bad_password_and_forged_actor(
    channel_env,
    monkeypatch,
    capsys,
):
    with pytest.raises(SystemExit, match="Administrator privileges required"):
        _invoke(
            monkeypatch,
            "channel-target",
            [USER_PASSWORD],
            ["channel", "create-wecom", "--bot-id", "forbidden-user"],
        )
    capsys.readouterr()

    with pytest.raises(SystemExit, match="authentication failed"):
        _invoke(
            monkeypatch,
            "channel-admin",
            ["wrong-admin-password"],
            ["channel", "create-wecom", "--bot-id", "forbidden-password"],
        )
    capsys.readouterr()

    with pytest.raises(SystemExit) as forged_actor:
        cli.main(
            [
                "channel",
                "create-wecom",
                "--bot-id",
                "forbidden-actor",
                "--actor-user-id",
                str(channel_env.admin_id),
            ]
        )
    assert forged_actor.value.code == 2
    capsys.readouterr()

    with pytest.raises(SystemExit) as secret_argument:
        cli.main(
            [
                "channel",
                "set-secret",
                str(channel_env.admin_id),
                "--secret",
                "must-not-be-accepted",
            ]
        )
    assert secret_argument.value.code == 2
    capsys.readouterr()

    with channel_env.factory() as db:
        assert db.scalar(select(ChannelConnector)) is None


def test_channel_cli_wecom_app_configuration_never_outputs_secrets(
    channel_env,
    monkeypatch,
    capsys,
):
    _invoke(
        monkeypatch,
        "channel-admin",
        [ADMIN_PASSWORD],
        [
            "channel",
            "create-wecom-app",
            "--corp-id",
            "corp-cli",
            "--agent-id",
            "42",
        ],
    )
    created_output = capsys.readouterr()
    with channel_env.factory() as db:
        connector = db.scalar(
            select(ChannelConnector).where(
                ChannelConnector.channel_type == "wecom_app"
            )
        )
        assert connector is not None
        connector_id = connector.id
        callback_key = connector.callback_key
        assert callback_key is not None
        assert callback_key in created_output.out
        assert connector.credential_provisioning_status == "not_configured"

    prompts = _invoke(
        monkeypatch,
        "channel-admin",
        [
            ADMIN_PASSWORD,
            "corp-secret-secret",
            "callback-token-secret",
            APP_AES_KEY,
        ],
        ["channel", "configure-wecom-app", str(connector_id)],
    )
    configured_output = capsys.readouterr()
    assert prompts == [
        "RemoteAgent admin password: ",
        "Corp Secret: ",
        "Callback Token: ",
        "EncodingAESKey: ",
    ]
    for secret in (
        "corp-secret-secret",
        "callback-token-secret",
        APP_AES_KEY,
    ):
        assert secret not in configured_output.out
        assert secret not in configured_output.err
    assert get_wecom_app_credential(
        connector_id,
        WeComAppCredentialKind.CORP_SECRET,
        store=channel_env.store,
    ) == "corp-secret-secret"

    _invoke(
        monkeypatch,
        "channel-admin",
        [ADMIN_PASSWORD],
        ["channel", "enable", str(connector_id)],
    )
    capsys.readouterr()
    with channel_env.factory() as db:
        assert db.get(ChannelConnector, connector_id).enabled is True

    _invoke(
        monkeypatch,
        "channel-admin",
        [ADMIN_PASSWORD],
        ["channel", "status"],
    )
    status = capsys.readouterr().out
    assert "Channel: wecom_app" in status
    assert "Corp ID: corp-cli" in status
    assert "Agent ID: 42" in status
    assert "Provisioning status: configured" in status
    assert "corp-secret-secret" not in status
    assert "callback-token-secret" not in status
    assert APP_AES_KEY not in status


def test_channel_cli_recovery_requires_confirmation_before_authentication(
    channel_env,
    monkeypatch,
    capsys,
):
    with channel_env.factory() as db:
        connector = ChannelConnector(
            channel_type="wecom_app",
            enabled=False,
            bot_id=None,
            secret_target=None,
            corp_id="corp-cli-recovery",
            agent_id=43,
            callback_key="C" * 43,
            credential_provisioning_status="configuring",
            credential_provisioning_operation_id=uuid4(),
            credential_provisioning_started_at=utc_now(),
        )
        db.add(connector)
        db.commit()
        connector_id = connector.id
        operation_id = connector.credential_provisioning_operation_id
    target = (
        f"RemoteAgent/Channels/WeComApp/{connector_id}/corp_secret"
    )
    channel_env.store.set(target, "secret-must-remain")

    class NoCredentialAccessStore(InMemoryCredentialStore):
        def get(self, target: str) -> str:
            raise AssertionError("CredentialStore.get must not be called")

        def set(self, target: str, secret: str) -> None:
            raise AssertionError("CredentialStore.set must not be called")

        def delete(self, target: str) -> bool:
            raise AssertionError("CredentialStore.delete must not be called")

        def exists(self, target: str) -> bool:
            raise AssertionError("CredentialStore.exists must not be called")

    monkeypatch.setattr(
        channel_cli,
        "get_credential_store",
        lambda: NoCredentialAccessStore(),
    )
    prompts = []

    def unexpected_input(prompt: str) -> str:
        prompts.append(prompt)
        raise AssertionError("CLI must reject before prompting")

    def unexpected_password(prompt: str) -> str:
        prompts.append(prompt)
        raise AssertionError("CLI must reject before prompting")

    monkeypatch.setattr("builtins.input", unexpected_input)
    monkeypatch.setattr(
        cli.getpass,
        "getpass",
        unexpected_password,
    )
    with pytest.raises(SystemExit) as missing_confirmation:
        cli.main(
            [
                "channel",
                "recover-wecom-app-credentials",
                str(connector_id),
                "--operation-id",
                str(operation_id),
                "--clear",
            ]
        )
    assert missing_confirmation.value.code == 2
    assert prompts == []
    assert channel_env.store.get(target) == "secret-must-remain"
    with channel_env.factory() as db:
        stored = db.get(ChannelConnector, connector_id)
        assert stored.credential_provisioning_status == "configuring"
        assert stored.credential_provisioning_operation_id == operation_id

    with pytest.raises(SystemExit, match="authentication failed"):
        _invoke(
            monkeypatch,
            "channel-admin",
            ["wrong-admin-password"],
            [
                "channel",
                "recover-wecom-app-credentials",
                str(connector_id),
                "--operation-id",
                str(operation_id),
                "--confirm-original-operation-stopped",
                "--clear",
            ],
        )

    monkeypatch.setattr(
        channel_cli,
        "get_credential_store",
        lambda: channel_env.store,
    )
    _invoke(
        monkeypatch,
        "channel-admin",
        [ADMIN_PASSWORD],
        [
            "channel",
            "recover-wecom-app-credentials",
            str(connector_id),
            "--operation-id",
            str(operation_id),
            "--confirm-original-operation-stopped",
            "--clear",
        ],
    )
    output = capsys.readouterr()
    assert "WeCom app credentials cleared" in output.out
    with channel_env.factory() as db:
        stored = db.get(ChannelConnector, connector_id)
        assert stored.credential_provisioning_status == "not_configured"
        assert stored.enabled is False


def test_channel_cli_recovery_does_not_report_unconfirmed_clear(
    channel_env,
    monkeypatch,
    capsys,
):
    with channel_env.factory() as db:
        connector = ChannelConnector(
            channel_type="wecom_app",
            enabled=False,
            bot_id=None,
            secret_target=None,
            corp_id="corp-cli-unconfirmed",
            agent_id=44,
            callback_key="D" * 43,
            credential_provisioning_status="configuring",
            credential_provisioning_operation_id=uuid4(),
            credential_provisioning_started_at=utc_now(),
        )
        db.add(connector)
        db.commit()
        connector_id = connector.id
        operation_id = connector.credential_provisioning_operation_id
    channel_env.store.set(
        f"RemoteAgent/Channels/WeComApp/{connector_id}/corp_secret",
        "secret-before-unconfirmed-clear",
    )
    original = ChannelAdminService._write_operation_state

    def reject_final_state(
        self,
        connector_id,
        operation_id,
        *,
        status,
        error_code,
        started_at=None,
    ):
        if status == "not_configured":
            return False
        return original(
            self,
            connector_id,
            operation_id,
            status=status,
            error_code=error_code,
            started_at=started_at,
        )

    monkeypatch.setattr(
        ChannelAdminService,
        "_write_operation_state",
        reject_final_state,
    )
    with pytest.raises(SystemExit, match="credential_status_unconfirmed"):
        _invoke(
            monkeypatch,
            "channel-admin",
            [ADMIN_PASSWORD],
            [
                "channel",
                "recover-wecom-app-credentials",
                str(connector_id),
                "--operation-id",
                str(operation_id),
                "--confirm-original-operation-stopped",
                "--clear",
            ],
        )
    output = capsys.readouterr()
    assert "WeCom app credentials cleared" not in output.out
    with channel_env.factory() as db:
        stored = db.get(ChannelConnector, connector_id)
        assert stored.credential_provisioning_status == "configuring"
        assert stored.credential_provisioning_operation_id != operation_id
        assert stored.enabled is False
