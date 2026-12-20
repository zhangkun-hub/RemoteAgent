from types import SimpleNamespace

import pytest
from sqlalchemy import select
from sqlalchemy.orm import sessionmaker

from backend import channel_cli
from backend import cli
from backend.security.channel_credentials import get_channel_secret_target
from backend.security.credential_store import InMemoryCredentialStore
from backend.security.password import hash_password
from backend.storage.models import ChannelConnector, ChannelIdentity, User


ADMIN_PASSWORD = "channel-admin-password-123"
USER_PASSWORD = "channel-user-password-123"
BOT_SECRET = "bot-secret-must-not-appear"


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
