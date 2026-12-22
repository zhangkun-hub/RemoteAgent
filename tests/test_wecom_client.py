from __future__ import annotations

import asyncio
from collections import deque
import subprocess
import sys
import threading
import traceback
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest
from sqlalchemy import create_engine, event
from sqlalchemy.orm import sessionmaker

import backend.channels.wecom_client as wecom_client_module
from backend.channels.safe_logger import SafeSdkLogger
from backend.channels.wecom_client import (
    WeComClientFactory,
    WeComClientHandle,
    WeComClientSetupError,
)
from backend.security.channel_credentials import get_channel_secret_target
from backend.security.credential_store import (
    InMemoryCredentialStore,
)
from backend.storage.models import Base, ChannelConnector


SECRET_SENTINEL = "WECOM_SECRET_SENTINEL_7f4b0e9d"


def _sqlite_engine(path: Path):
    engine = create_engine(
        f"sqlite:///{path.as_posix()}",
        connect_args={"check_same_thread": False},
    )

    @event.listens_for(engine, "connect")
    def configure(connection, _record):
        cursor = connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.execute("PRAGMA busy_timeout=5000")
        cursor.close()

    return engine


def _add_connector(
    session_factory,
    store: InMemoryCredentialStore,
    *,
    enabled: bool = True,
    bot_id: str | None = None,
    secret_target: str | None = None,
) -> UUID:
    connector_id = uuid4()
    with session_factory() as db:
        db.add(
            ChannelConnector(
                id=connector_id,
                channel_type="wecom",
                enabled=enabled,
                bot_id=bot_id if bot_id is not None else f"bot-{connector_id}",
                secret_target=(
                    secret_target
                    if secret_target is not None
                    else get_channel_secret_target(connector_id)
                ),
            )
        )
        db.commit()
    store.set(get_channel_secret_target(connector_id), SECRET_SENTINEL)
    return connector_id


@pytest.fixture
def channel_env(tmp_path):
    engine = _sqlite_engine(tmp_path / "wecom-client.db")
    Base.metadata.create_all(engine)
    session_factory = sessionmaker(bind=engine, expire_on_commit=False)
    store = InMemoryCredentialStore()
    connector_id = _add_connector(session_factory, store)
    try:
        yield SimpleNamespace(
            engine=engine,
            session_factory=session_factory,
            store=store,
            connector_id=connector_id,
        )
    finally:
        engine.dispose()


class FakeOptions:
    def __init__(self, **kwargs):
        allowed = {
            "bot_id",
            "secret",
            "logger",
            "max_reconnect_attempts",
        }
        unexpected = set(kwargs) - allowed
        if unexpected:
            raise TypeError("unexpected WSClientOptions arguments")
        self.bot_id = kwargs["bot_id"]
        self.secret = kwargs["secret"]
        self.logger = kwargs["logger"]
        self.max_reconnect_attempts = kwargs["max_reconnect_attempts"]
        self.provided_keys = frozenset(kwargs)

    def __repr__(self) -> str:
        return "FakeOptions(bot_id=..., secret=<redacted>, logger=..., max_reconnect_attempts=...)"


class FakeClient:
    def __init__(self, sdk: "FakeSdk", options: FakeOptions) -> None:
        self._sdk = sdk
        self.options = options
        self._connected = sdk.initial_connected
        self.connect_calls = 0
        self.disconnect_calls = 0
        self.handlers: dict[str, list] = {}

    @property
    def is_connected(self) -> bool:
        return self._connected

    def on(self, event_name: str, callback) -> None:
        self._sdk.timeline.append(f"on:{event_name}")
        self.handlers.setdefault(event_name, []).append(callback)
        if self._sdk.on_behavior is not None:
            self._sdk.on_behavior(self, event_name)

    def emit(self, event_name: str, *args) -> None:
        for callback in self.handlers.get(event_name, []):
            callback(*args)

    async def connect(self):
        self._sdk.timeline.append("connect")
        self.connect_calls += 1
        await self._sdk.connect_behavior(self)
        return self

    def disconnect(self) -> None:
        self.disconnect_calls += 1
        self._sdk.disconnect_behavior(self)

    def __repr__(self) -> str:
        return "FakeClient(<safe>)"


class FakeSdk:
    def __init__(self) -> None:
        self.options: list[FakeOptions] = []
        self.clients: list[FakeClient] = []
        self.connect_behavior = self._connect_success
        self.disconnect_behavior = self._disconnect_now
        self.options_error: Exception | None = None
        self.initial_connected = False
        self.on_behavior = None
        self.timeline: list[str] = []

    @staticmethod
    async def _connect_success(client: FakeClient) -> None:
        client._connected = True
        client.emit("authenticated")

    @staticmethod
    def _disconnect_now(client: FakeClient) -> None:
        client._connected = False

    def make_options(self, **kwargs) -> FakeOptions:
        if self.options_error is not None:
            raise self.options_error
        options = FakeOptions(**kwargs)
        self.options.append(options)
        return options

    def make_client(self, options: FakeOptions) -> FakeClient:
        client = FakeClient(self, options)
        self.clients.append(client)
        self.timeline.append("client_created")
        return client

    def loader(self):
        return self.make_client, self.make_options


def _factory(
    session_factory,
    store,
    sdk: FakeSdk,
    *,
    logger_sink=None,
    client_configure=None,
    auth_timeout_seconds: float = 0.2,
    auth_settle_seconds: float = 0.01,
    cleanup_timeout_seconds: float = 0.08,
) -> WeComClientFactory:
    return WeComClientFactory(
        session_factory,
        credential_store=store,
        sdk_loader=sdk.loader,
        logger_sink=logger_sink,
        client_configure=client_configure,
        auth_timeout_seconds=auth_timeout_seconds,
        auth_settle_seconds=auth_settle_seconds,
        cleanup_timeout_seconds=cleanup_timeout_seconds,
        poll_interval_seconds=0.001,
    )


def _assert_setup_error(
    info: pytest.ExceptionInfo[WeComClientSetupError],
    code: str,
    *,
    retryable: bool,
) -> None:
    error = info.value
    assert error.error_code == code
    assert error.retryable is retryable
    assert str(error) == code
    assert error.args == (code,)
    assert error.__cause__ is None
    assert error.__context__ is None


def _assert_secret_not_in_traceback(
    error: WeComClientSetupError,
    marker: str,
    *,
    require_create_frame: bool = True,
) -> None:
    rendered = "".join(
        traceback.format_exception(
            type(error),
            error,
            error.__traceback__,
        )
    )
    assert marker not in rendered

    found_create_frame = False
    current = error.__traceback__
    while current is not None:
        frame = current.tb_frame
        frame_parts = Path(frame.f_code.co_filename).parts
        if frame_parts[-2:] == ("channels", "wecom_client.py"):
            assert frame.f_locals.get("client") is None
            assert frame.f_locals.get("handle") is None
            if frame.f_code.co_name == "create":
                found_create_frame = True
                assert frame.f_locals.get("secret") == ""
                assert frame.f_locals.get("secret_value") == ""
                assert frame.f_locals.get("options") is None
        current = current.tb_next
    if require_create_frame:
        assert found_create_frame is True


def test_successful_create_enforces_sdk_options_and_returns_safe_handle(
    channel_env,
    capfd,
):
    sdk = FakeSdk()
    events: list[str] = []
    factory = _factory(
        channel_env.session_factory,
        channel_env.store,
        sdk,
        logger_sink=events.append,
    )

    async def scenario():
        handle = await factory.create(channel_env.connector_id)
        assert isinstance(handle, WeComClientHandle)
        assert handle.connector_id == channel_env.connector_id
        assert handle.closed is False
        assert handle.client is sdk.clients[0]
        assert handle.client.is_connected is True
        assert SECRET_SENTINEL not in repr(handle)
        assert SECRET_SENTINEL not in repr(factory)
        assert "secret" not in vars(handle)
        await factory.close(handle)
        return handle

    handle = asyncio.run(scenario())
    captured = capfd.readouterr()
    assert len(sdk.options) == 1
    assert len(sdk.clients) == 1
    options = sdk.options[0]
    assert options.provided_keys == {
        "bot_id",
        "secret",
        "logger",
        "max_reconnect_attempts",
    }
    assert options.bot_id == f"bot-{channel_env.connector_id}"
    assert options.secret == SECRET_SENTINEL
    assert isinstance(options.logger, SafeSdkLogger)
    assert options.max_reconnect_attempts == 0
    assert set(sdk.clients[0].handlers) == {
        "authenticated",
        "error",
        "disconnected",
    }
    assert handle.closed is True
    assert sdk.clients[0].is_connected is False
    assert sdk.clients[0].disconnect_calls == 1
    assert SECRET_SENTINEL not in "".join(events)
    assert SECRET_SENTINEL not in captured.out
    assert SECRET_SENTINEL not in captured.err


def test_client_configure_runs_before_connect_and_captures_pre_return_message(
    channel_env,
):
    sdk = FakeSdk()
    staged_frames = deque(maxlen=4)
    observed_events = []
    hook_clients = []
    pre_return_frame = {
        "cmd": "aibot_msg_callback",
        "body": {"msgid": "pre-return-message"},
    }

    def configure_client(client):
        hook_clients.append(client)
        sdk.timeline.append("configure")
        client.on("message.text", staged_frames.append)
        client.on(
            "authenticated",
            lambda *_args: observed_events.append("authenticated"),
        )
        client.on(
            "disconnected",
            lambda *_args: observed_events.append("disconnected"),
        )
        client.on(
            "error",
            lambda *_args: observed_events.append("error"),
        )
        client.on(
            "reconnecting",
            lambda *_args: observed_events.append("reconnecting"),
        )

    async def emit_before_authentication(client):
        client._connected = True
        client.emit("reconnecting", 1)
        client.emit("message.text", pre_return_frame)
        client.emit("authenticated")

    sdk.connect_behavior = emit_before_authentication
    factory = _factory(
        channel_env.session_factory,
        channel_env.store,
        sdk,
        client_configure=configure_client,
    )

    async def scenario():
        handle = await factory.create(channel_env.connector_id)
        assert hook_clients == [handle.client]
        assert list(staged_frames) == [pre_return_frame]
        assert observed_events == ["reconnecting", "authenticated"]
        await factory.close(handle)

    asyncio.run(scenario())
    client = sdk.clients[0]
    assert set(client.handlers) >= {
        "message.text",
        "authenticated",
        "disconnected",
        "error",
        "reconnecting",
    }
    assert sdk.timeline.index("client_created") < sdk.timeline.index(
        "configure"
    )
    assert sdk.timeline.index("configure") < sdk.timeline.index(
        "on:message.text"
    )
    assert sdk.timeline.index("on:message.text") < sdk.timeline.index(
        "connect"
    )


def test_client_configure_failure_cleans_client_without_secret_leak(
    channel_env,
    capfd,
):
    sdk = FakeSdk()

    def failing_configure(client):
        client._connected = True
        raise RuntimeError(
            f"raw configure failure with {SECRET_SENTINEL}"
        )

    factory = _factory(
        channel_env.session_factory,
        channel_env.store,
        sdk,
        client_configure=failing_configure,
    )

    async def scenario():
        with pytest.raises(WeComClientSetupError) as info:
            await asyncio.wait_for(
                factory.create(channel_env.connector_id),
                timeout=0.5,
            )
        _assert_setup_error(info, "connection_failed", retryable=True)
        _assert_secret_not_in_traceback(info.value, SECRET_SENTINEL)

    asyncio.run(scenario())
    captured = capfd.readouterr()
    assert len(sdk.clients) == 1
    assert sdk.clients[0].connect_calls == 0
    assert sdk.clients[0].disconnect_calls == 1
    assert sdk.clients[0].is_connected is False
    assert SECRET_SENTINEL not in captured.out
    assert SECRET_SENTINEL not in captured.err


def test_client_configure_must_be_callable(channel_env):
    sdk = FakeSdk()
    with pytest.raises(ValueError, match="client_configure"):
        _factory(
            channel_env.session_factory,
            channel_env.store,
            sdk,
            client_configure=object(),
        )


def test_missing_credential_and_configuration_errors_do_not_create_client(
    channel_env,
):
    sdk = FakeSdk()
    empty_store = InMemoryCredentialStore()
    missing_factory = _factory(
        channel_env.session_factory,
        empty_store,
        sdk,
    )

    async def missing_scenario():
        with pytest.raises(WeComClientSetupError) as info:
            await missing_factory.create(channel_env.connector_id)
        _assert_setup_error(info, "credential_missing", retryable=False)

    asyncio.run(missing_scenario())
    assert sdk.options == []
    assert sdk.clients == []

    with channel_env.session_factory() as db:
        connector = db.get(ChannelConnector, channel_env.connector_id)
        connector.enabled = False
        db.commit()
    disabled_factory = _factory(
        channel_env.session_factory,
        channel_env.store,
        sdk,
    )

    async def disabled_scenario():
        with pytest.raises(WeComClientSetupError) as info:
            await disabled_factory.create(channel_env.connector_id)
        _assert_setup_error(info, "connector_disabled", retryable=False)

    asyncio.run(disabled_scenario())

    with channel_env.session_factory() as db:
        connector = db.get(ChannelConnector, channel_env.connector_id)
        connector.enabled = True
        connector.secret_target = "RemoteAgent/Channels/WeCom/wrong-target"
        db.commit()
    mismatch_factory = _factory(
        channel_env.session_factory,
        channel_env.store,
        sdk,
    )

    async def mismatch_scenario():
        with pytest.raises(WeComClientSetupError) as info:
            await mismatch_factory.create(channel_env.connector_id)
        _assert_setup_error(
            info,
            "credential_target_mismatch",
            retryable=False,
        )
        with pytest.raises(WeComClientSetupError) as missing_info:
            await mismatch_factory.create(uuid4())
        _assert_setup_error(
            missing_info,
            "connector_not_found",
            retryable=False,
        )

    asyncio.run(mismatch_scenario())
    assert sdk.options == []
    assert sdk.clients == []


def test_invalid_connector_and_credential_store_errors_are_fixed_codes(
    channel_env,
):
    sdk = FakeSdk()

    with channel_env.session_factory() as db:
        connector = db.get(ChannelConnector, channel_env.connector_id)
        connector.bot_id = " "
        db.commit()

    class RaisingStore(InMemoryCredentialStore):
        def __init__(self, error: Exception):
            super().__init__()
            self._error = error

        def get(self, target: str) -> str:
            raise self._error

    async def invalid_scenario():
        factory = _factory(
            channel_env.session_factory,
            channel_env.store,
            sdk,
        )
        # Whitespace-only bot IDs are invalid even though they are non-empty.
        with pytest.raises(WeComClientSetupError) as info:
            await factory.create(channel_env.connector_id)
        _assert_setup_error(info, "connector_invalid", retryable=False)

        with channel_env.session_factory() as db:
            connector = db.get(ChannelConnector, channel_env.connector_id)
            connector.bot_id = f"bot-{connector.id}"
            db.commit()

        cases = [
            ("   ", "credential_invalid", False),
            (
                UnicodeDecodeError("utf-8", b"\xff", 0, 1, "invalid"),
                "credential_invalid",
                False,
            ),
            (OSError("credential store unavailable"), "credential_store_unavailable", True),
            (
                RuntimeError(f"raw credential error {SECRET_SENTINEL}"),
                "credential_store_unavailable",
                True,
            ),
        ]
        for value, code, retryable in cases:
            if isinstance(value, Exception):
                case_store = RaisingStore(value)
            else:
                case_store = InMemoryCredentialStore(
                    {
                        get_channel_secret_target(channel_env.connector_id): value,
                    }
                )
            case_factory = _factory(
                channel_env.session_factory,
                case_store,
                sdk,
            )
            with pytest.raises(WeComClientSetupError) as error_info:
                await case_factory.create(channel_env.connector_id)
            _assert_setup_error(
                error_info,
                code,
                retryable=retryable,
            )
            assert SECRET_SENTINEL not in str(error_info.value)

    asyncio.run(invalid_scenario())
    assert sdk.options == []
    assert sdk.clients == []


def test_missing_sdk_is_fixed_error_and_module_imports_without_aibot(
    channel_env,
):
    def missing_loader():
        raise ModuleNotFoundError("No module named 'aibot'")

    factory = WeComClientFactory(
        channel_env.session_factory,
        credential_store=channel_env.store,
        sdk_loader=missing_loader,
        auth_timeout_seconds=0.05,
        cleanup_timeout_seconds=0.05,
    )

    async def scenario():
        with pytest.raises(WeComClientSetupError) as info:
            await factory.create(channel_env.connector_id)
        _assert_setup_error(info, "sdk_unavailable", retryable=False)

    asyncio.run(scenario())

    script = (
        "import builtins\n"
        "original_import = builtins.__import__\n"
        "def blocked(name, *args, **kwargs):\n"
        "    if name == 'aibot' or name.startswith('aibot.'):\n"
        "        raise ModuleNotFoundError(\"No module named 'aibot'\")\n"
        "    return original_import(name, *args, **kwargs)\n"
        "builtins.__import__ = blocked\n"
        "import backend.channels.wecom_client as module\n"
        "print(module.WeComClientFactory.__name__)\n"
    )
    result = subprocess.run(
        [sys.executable, "-c", script],
        cwd=Path(__file__).resolve().parents[1],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0
    assert result.stdout.strip() == "WeComClientFactory"


def test_official_sdk_1_0_2_public_interface_matches_factory():
    import importlib.metadata
    import inspect

    from aibot import WSClient, WSClientOptions

    assert importlib.metadata.version("wecom-aibot-python-sdk") == "1.0.2"
    option_parameters = inspect.signature(WSClientOptions).parameters
    assert {
        "bot_id",
        "secret",
        "logger",
        "max_reconnect_attempts",
    } <= set(option_parameters)
    assert {"self", "chatid", "body"} <= set(
        inspect.signature(WSClient.send_message).parameters
    )
    assert isinstance(
        inspect.getattr_static(WSClient, "is_connected"),
        property,
    )
    assert {"self", "event", "f"} <= set(
        inspect.signature(WSClient.on).parameters
    )
    assert wecom_client_module._default_sdk_loader() == (
        WSClient,
        WSClientOptions,
    )

    options = WSClientOptions(
        bot_id="synthetic-audit-bot",
        secret="synthetic-audit-secret",
        logger=SafeSdkLogger(),
        max_reconnect_attempts=0,
    )
    client = WSClient(options)
    for event_name in (
        "authenticated",
        "message.text",
        "error",
        "disconnected",
    ):
        client.on(event_name, lambda *_args: None)
    assert client.is_connected is False


def test_debug_factory_startup_suppresses_websocket_loggers_and_redacts_frames(
    channel_env,
    monkeypatch,
):
    import io
    import logging

    from backend.channels.safe_logger import SDK_DEPENDENCY_LOGGERS
    from backend.logging_config import SecretRedactionFilter

    async def fake_authenticate(_self, _client, _safe_logger):
        return None

    monkeypatch.setattr(
        WeComClientFactory,
        "_authenticate",
        fake_authenticate,
    )
    root = logging.getLogger()
    original_handlers = list(root.handlers)
    original_root_level = root.level
    original_dependency_levels = {
        name: logging.getLogger(name).level
        for name in SDK_DEPENDENCY_LOGGERS
    }
    output = io.StringIO()
    handler = logging.StreamHandler(output)
    handler.addFilter(SecretRedactionFilter())
    root.handlers = [handler]
    root.setLevel(logging.DEBUG)
    try:
        async def scenario():
            factory = WeComClientFactory(
                channel_env.session_factory,
                credential_store=channel_env.store,
                auth_timeout_seconds=0.05,
                cleanup_timeout_seconds=0.05,
            )
            handle = await factory.create(channel_env.connector_id)
            try:
                for name in SDK_DEPENDENCY_LOGGERS:
                    assert (
                        logging.getLogger(name).getEffectiveLevel()
                        > logging.DEBUG
                    )

                # Simulate an unprotected dependency debug frame after startup:
                # the application-level redaction filter must still protect it.
                protocol_logger = logging.getLogger("websockets.protocol")
                protocol_logger.setLevel(logging.DEBUG)
                protocol_logger.debug(
                    "> TEXT %s",
                    '{"bot_id": "synthetic-bot", '
                    '"secret": "synthetic-wecom-secret"}',
                )
                logging.getLogger("remoteagent.wecom.test").info(
                    "wecom service ready"
                )
            finally:
                await factory.close(handle)

        asyncio.run(scenario())
    finally:
        for name, level in original_dependency_levels.items():
            logging.getLogger(name).setLevel(level)
        root.handlers = original_handlers
        root.setLevel(original_root_level)

    rendered = output.getvalue()
    assert "synthetic-bot" not in rendered
    assert "synthetic-wecom-secret" not in rendered
    assert "wecom service ready" in rendered


@pytest.mark.parametrize(
    "behavior_name",
    [
        "connected_without_authenticated_event",
        "safe_logger_success_is_not_authentication",
        "authenticated_without_connected",
        "connect_never_returns",
    ],
)
def test_authentication_requires_event_and_live_connection(
    channel_env,
    behavior_name,
):
    sdk = FakeSdk()

    async def connected_without_authenticated_event(client):
        client._connected = True

    async def safe_logger_success_is_not_authentication(client):
        client._connected = True
        client.options.logger.info("Authentication successful")

    async def authenticated_without_connected(client):
        client.emit("authenticated")

    async def connect_never_returns(client):
        await asyncio.Event().wait()

    behaviors = {
        "connected_without_authenticated_event": (
            connected_without_authenticated_event
        ),
        "safe_logger_success_is_not_authentication": (
            safe_logger_success_is_not_authentication
        ),
        "authenticated_without_connected": authenticated_without_connected,
        "connect_never_returns": connect_never_returns,
    }
    sdk.connect_behavior = behaviors[behavior_name]
    factory = _factory(
        channel_env.session_factory,
        channel_env.store,
        sdk,
        auth_timeout_seconds=0.025,
        auth_settle_seconds=0.003,
        cleanup_timeout_seconds=0.04,
    )

    async def scenario():
        with pytest.raises(WeComClientSetupError) as info:
            await factory.create(channel_env.connector_id)
        _assert_setup_error(info, "authentication_timeout", retryable=True)

    asyncio.run(scenario())
    assert len(sdk.clients) == 1
    assert sdk.clients[0].disconnect_calls == 1
    assert sdk.clients[0].is_connected is False


def test_authentication_error_race_fails_closed_without_leaking_exception(
    channel_env,
    capfd,
):
    sdk = FakeSdk()
    events: list[str] = []

    async def racing_connect(client):
        client._connected = True
        client.emit("authenticated")
        asyncio.get_running_loop().call_soon(
            client.emit,
            "error",
            RuntimeError(f"raw SDK exception {SECRET_SENTINEL}"),
        )

    sdk.connect_behavior = racing_connect
    factory = _factory(
        channel_env.session_factory,
        channel_env.store,
        sdk,
        logger_sink=events.append,
    )

    async def scenario():
        with pytest.raises(WeComClientSetupError) as info:
            await factory.create(channel_env.connector_id)
        _assert_setup_error(
            info,
            "authentication_failed",
            retryable=False,
        )
        error = info.value
        assert SECRET_SENTINEL not in repr(error)
        assert SECRET_SENTINEL not in str(error)

    asyncio.run(scenario())
    captured = capfd.readouterr()
    assert sdk.clients[0].disconnect_calls == 1
    assert sdk.clients[0].is_connected is False
    assert SECRET_SENTINEL not in "".join(events)
    assert SECRET_SENTINEL not in captured.out
    assert SECRET_SENTINEL not in captured.err


def test_authenticated_then_immediate_disconnect_fails_closed(channel_env):
    sdk = FakeSdk()

    async def disconnect_after_authentication(client):
        client._connected = True
        client.emit("authenticated")
        asyncio.get_running_loop().call_soon(
            client.emit,
            "disconnected",
            "closed",
        )

    sdk.connect_behavior = disconnect_after_authentication
    factory = _factory(
        channel_env.session_factory,
        channel_env.store,
        sdk,
        auth_settle_seconds=0.005,
    )

    async def scenario():
        with pytest.raises(WeComClientSetupError) as info:
            await factory.create(channel_env.connector_id)
        _assert_setup_error(info, "connection_failed", retryable=True)

    asyncio.run(scenario())
    assert sdk.clients[0].disconnect_calls == 1


def test_sdk_authentication_failure_is_permanent_and_does_not_retry(
    channel_env,
):
    sdk = FakeSdk()
    events: list[str] = []

    async def authentication_failure(client):
        client._connected = True
        client.options.logger.error(
            f"Authentication failed: errcode=40001, secret={SECRET_SENTINEL}"
        )
        client.emit("error", RuntimeError(SECRET_SENTINEL))

    sdk.connect_behavior = authentication_failure
    factory = _factory(
        channel_env.session_factory,
        channel_env.store,
        sdk,
        logger_sink=events.append,
    )

    async def scenario():
        with pytest.raises(WeComClientSetupError) as info:
            await factory.create(channel_env.connector_id)
        _assert_setup_error(info, "authentication_failed", retryable=False)

    asyncio.run(scenario())
    assert sdk.clients[0].connect_calls == 1
    assert sdk.clients[0].disconnect_calls == 1
    assert events == ["authentication_failure"]


def test_connect_exception_cannot_be_overridden_by_prior_authenticated_event(
    channel_env,
):
    sdk = FakeSdk()
    events: list[str] = []

    async def failing_connect(client):
        client._connected = True
        client.options.logger.error(
            f"Failed to create WebSocket connection: {SECRET_SENTINEL}"
        )
        client.emit("authenticated")
        raise RuntimeError(f"raw connect failure {SECRET_SENTINEL}")

    sdk.connect_behavior = failing_connect
    factory = _factory(
        channel_env.session_factory,
        channel_env.store,
        sdk,
        logger_sink=events.append,
    )

    async def scenario():
        with pytest.raises(WeComClientSetupError) as info:
            await factory.create(channel_env.connector_id)
        _assert_setup_error(info, "connection_failed", retryable=True)

    asyncio.run(scenario())
    assert sdk.clients[0].disconnect_calls == 1
    assert sdk.clients[0].is_connected is False
    assert events == ["sdk_error"]
    assert SECRET_SENTINEL not in "".join(events)


def test_options_failure_discards_raw_secret_exception(channel_env):
    sdk = FakeSdk()
    sdk.options_error = RuntimeError(
        f"invalid secret value {SECRET_SENTINEL}"
    )
    factory = _factory(
        channel_env.session_factory,
        channel_env.store,
        sdk,
    )

    async def scenario():
        with pytest.raises(WeComClientSetupError) as info:
            await factory.create(channel_env.connector_id)
        _assert_setup_error(info, "sdk_unavailable", retryable=False)
        assert SECRET_SENTINEL not in repr(info.value)

    asyncio.run(scenario())
    assert sdk.clients == []


def test_cleanup_timeout_blocks_same_factory_and_never_creates_second_client(
    channel_env,
):
    sdk = FakeSdk()

    async def authentication_failure(client):
        client._connected = True
        client.options.logger.error("Authentication failed")
        client.emit("error", RuntimeError("authentication rejected"))

    sdk.connect_behavior = authentication_failure
    sdk.disconnect_behavior = lambda _client: None
    factory = _factory(
        channel_env.session_factory,
        channel_env.store,
        sdk,
        cleanup_timeout_seconds=0.02,
    )

    async def scenario():
        with pytest.raises(WeComClientSetupError) as first:
            await factory.create(channel_env.connector_id)
        _assert_setup_error(
            first,
            "client_cleanup_timeout",
            retryable=False,
        )
        with pytest.raises(WeComClientSetupError) as second:
            await factory.create(channel_env.connector_id)
        _assert_setup_error(
            second,
            "client_cleanup_timeout",
            retryable=False,
        )

    asyncio.run(scenario())
    assert len(sdk.options) == 1
    assert len(sdk.clients) == 1
    assert sdk.clients[0].disconnect_calls == 1
    assert sdk.clients[0].is_connected is True


def test_close_timeout_blocks_factory_and_preserves_handle_state(channel_env):
    sdk = FakeSdk()
    factory = _factory(
        channel_env.session_factory,
        channel_env.store,
        sdk,
        cleanup_timeout_seconds=0.02,
    )

    async def scenario():
        handle = await factory.create(channel_env.connector_id)
        sdk.disconnect_behavior = lambda _client: None
        with pytest.raises(WeComClientSetupError) as close_error:
            await factory.close(handle)
        _assert_setup_error(
            close_error,
            "client_cleanup_timeout",
            retryable=False,
        )
        _assert_secret_not_in_traceback(
            close_error.value,
            SECRET_SENTINEL,
            require_create_frame=False,
        )
        assert handle.closed is False
        with pytest.raises(WeComClientSetupError) as create_error:
            await factory.create(channel_env.connector_id)
        _assert_setup_error(
            create_error,
            "client_cleanup_timeout",
            retryable=False,
        )

    asyncio.run(scenario())
    assert len(sdk.clients) == 1
    assert sdk.clients[0].disconnect_calls == 1


def test_concurrent_close_is_idempotent_and_waits_for_disconnection(
    channel_env,
):
    sdk = FakeSdk()
    factory = _factory(
        channel_env.session_factory,
        channel_env.store,
        sdk,
        cleanup_timeout_seconds=0.1,
    )

    async def scenario():
        handle = await factory.create(channel_env.connector_id)
        client = sdk.clients[0]

        def delayed_disconnect(target):
            asyncio.get_running_loop().call_later(
                0.01,
                setattr,
                target,
                "_connected",
                False,
            )

        sdk.disconnect_behavior = delayed_disconnect
        await asyncio.gather(
            factory.close(handle),
            factory.close(handle),
        )
        await factory.close(handle)
        assert handle.closed is True
        assert client.is_connected is False
        assert client.disconnect_calls == 1

    asyncio.run(scenario())


class TrackingCredentialStore(InMemoryCredentialStore):
    def __init__(self):
        super().__init__()
        self.get_threads: list[int] = []

    def get(self, target: str) -> str:
        self.get_threads.append(threading.get_ident())
        return super().get(target)


class _TrackedSessionContext:
    def __init__(self, session, owner):
        self._session = session
        self._owner = owner

    def __enter__(self):
        self._owner.session_threads.append(threading.get_ident())
        return self._session.__enter__()

    def __exit__(self, exc_type, exc, traceback):
        self._owner.session_threads.append(threading.get_ident())
        return self._session.__exit__(exc_type, exc, traceback)


class TrackingSessionFactory:
    def __init__(self, factory):
        self._factory = factory
        self.session_threads: list[int] = []

    def __call__(self):
        return _TrackedSessionContext(self._factory(), self)


def test_client_state_isolation_and_database_work_runs_in_worker_threads(
    channel_env,
):
    second_connector_id = _add_connector(
        channel_env.session_factory,
        channel_env.store,
    )
    tracking_store = TrackingCredentialStore()
    tracking_store.set(
        get_channel_secret_target(channel_env.connector_id),
        SECRET_SENTINEL,
    )
    tracking_store.set(
        get_channel_secret_target(second_connector_id),
        SECRET_SENTINEL,
    )
    tracking_sessions = TrackingSessionFactory(channel_env.session_factory)
    sdk = FakeSdk()
    factory = _factory(
        tracking_sessions,
        tracking_store,
        sdk,
    )
    main_thread = threading.get_ident()

    async def scenario():
        first = await factory.create(channel_env.connector_id)
        second = await factory.create(second_connector_id)
        assert first.client is not second.client
        assert first.client.is_connected is True
        assert second.client.is_connected is True
        await factory.close(first)
        assert first.closed is True
        assert first.client.is_connected is False
        assert second.closed is False
        assert second.client.is_connected is True
        await factory.close(second)

    asyncio.run(scenario())
    assert len(sdk.options) == 2
    assert len(sdk.clients) == 2
    assert len(tracking_store.get_threads) == 2
    assert all(thread_id != main_thread for thread_id in tracking_store.get_threads)
    assert len(tracking_sessions.session_threads) == 4
    assert all(
        thread_id != main_thread
        for thread_id in tracking_sessions.session_threads
    )
    assert (
        tracking_sessions.session_threads[0]
        == tracking_sessions.session_threads[1]
    )
    assert (
        tracking_sessions.session_threads[2]
        == tracking_sessions.session_threads[3]
    )


def test_concurrent_create_is_rejected_without_creating_second_client(
    channel_env,
):
    sdk = FakeSdk()
    entered = asyncio.Event()
    release = asyncio.Event()

    async def blocking_connect(client):
        entered.set()
        await release.wait()
        client._connected = True
        client.emit("authenticated")

    sdk.connect_behavior = blocking_connect
    factory = _factory(
        channel_env.session_factory,
        channel_env.store,
        sdk,
        auth_timeout_seconds=0.5,
    )

    async def scenario():
        first = asyncio.create_task(
            factory.create(channel_env.connector_id)
        )
        await asyncio.wait_for(entered.wait(), timeout=0.5)
        with pytest.raises(WeComClientSetupError) as info:
            await asyncio.wait_for(
                factory.create(channel_env.connector_id),
                timeout=0.5,
            )
        _assert_setup_error(
            info,
            "client_initialization_in_progress",
            retryable=True,
        )
        release.set()
        handle = await asyncio.wait_for(first, timeout=0.5)
        await factory.close(handle)

    asyncio.run(scenario())
    assert len(sdk.options) == 1
    assert len(sdk.clients) == 1


def test_event_registration_exception_cleans_client_and_hides_raw_error(
    channel_env,
    capfd,
):
    sdk = FakeSdk()
    events: list[str] = []

    def fail_authenticated_registration(client, event_name):
        if event_name == "authenticated":
            client._connected = True
            raise RuntimeError(
                f"event registration failed with {SECRET_SENTINEL}"
            )

    sdk.on_behavior = fail_authenticated_registration
    factory = _factory(
        channel_env.session_factory,
        channel_env.store,
        sdk,
        logger_sink=events.append,
    )

    async def scenario():
        with pytest.raises(WeComClientSetupError) as info:
            await asyncio.wait_for(
                factory.create(channel_env.connector_id),
                timeout=0.5,
            )
        _assert_setup_error(info, "connection_failed", retryable=True)
        _assert_secret_not_in_traceback(info.value, SECRET_SENTINEL)
        assert SECRET_SENTINEL not in repr(info.value)
        assert SECRET_SENTINEL not in str(info.value)
        return info.value

    error = asyncio.run(scenario())
    captured = capfd.readouterr()
    assert len(sdk.clients) == 1
    assert sdk.clients[0].disconnect_calls == 1
    assert sdk.clients[0].is_connected is False
    assert events == []
    assert SECRET_SENTINEL not in repr(error)
    assert SECRET_SENTINEL not in captured.out
    assert SECRET_SENTINEL not in captured.err


def test_handle_construction_exception_cleans_constructed_client(
    channel_env,
    monkeypatch,
):
    sdk = FakeSdk()
    sdk.initial_connected = True

    def failing_handle(*_args, **_kwargs):
        raise RuntimeError(f"handle failed with {SECRET_SENTINEL}")

    monkeypatch.setattr(
        wecom_client_module,
        "WeComClientHandle",
        failing_handle,
    )
    factory = _factory(
        channel_env.session_factory,
        channel_env.store,
        sdk,
    )

    async def scenario():
        with pytest.raises(WeComClientSetupError) as info:
            await asyncio.wait_for(
                factory.create(channel_env.connector_id),
                timeout=0.5,
            )
        _assert_setup_error(info, "connection_failed", retryable=True)
        _assert_secret_not_in_traceback(info.value, SECRET_SENTINEL)

    asyncio.run(scenario())
    assert len(sdk.clients) == 1
    assert sdk.clients[0].disconnect_calls == 1
    assert sdk.clients[0].is_connected is False


def test_unexpected_authentication_exception_cleans_client(
    channel_env,
    monkeypatch,
):
    sdk = FakeSdk()
    sdk.initial_connected = True
    factory = _factory(
        channel_env.session_factory,
        channel_env.store,
        sdk,
    )

    async def failing_authenticate(_client, _safe_logger):
        raise RuntimeError(f"unexpected auth failure {SECRET_SENTINEL}")

    monkeypatch.setattr(factory, "_authenticate", failing_authenticate)

    async def scenario():
        with pytest.raises(WeComClientSetupError) as info:
            await asyncio.wait_for(
                factory.create(channel_env.connector_id),
                timeout=0.5,
            )
        _assert_setup_error(info, "connection_failed", retryable=True)
        _assert_secret_not_in_traceback(info.value, SECRET_SENTINEL)

    asyncio.run(scenario())
    assert len(sdk.clients) == 1
    assert sdk.clients[0].disconnect_calls == 1
    assert sdk.clients[0].is_connected is False


def test_cleanup_timeout_takes_priority_over_unexpected_exception(
    channel_env,
):
    sdk = FakeSdk()

    def fail_authenticated_registration(client, event_name):
        if event_name == "authenticated":
            client._connected = True
            raise RuntimeError(f"raw exception {SECRET_SENTINEL}")

    sdk.on_behavior = fail_authenticated_registration
    sdk.disconnect_behavior = lambda _client: None
    factory = _factory(
        channel_env.session_factory,
        channel_env.store,
        sdk,
        cleanup_timeout_seconds=0.02,
    )

    async def scenario():
        with pytest.raises(WeComClientSetupError) as info:
            await asyncio.wait_for(
                factory.create(channel_env.connector_id),
                timeout=0.5,
            )
        _assert_setup_error(
            info,
            "client_cleanup_timeout",
            retryable=False,
        )
        _assert_secret_not_in_traceback(info.value, SECRET_SENTINEL)
        with pytest.raises(WeComClientSetupError) as second:
            await asyncio.wait_for(
                factory.create(channel_env.connector_id),
                timeout=0.5,
            )
        _assert_setup_error(
            second,
            "client_cleanup_timeout",
            retryable=False,
        )

    asyncio.run(scenario())
    assert len(sdk.options) == 1
    assert len(sdk.clients) == 1
    assert sdk.clients[0].disconnect_calls == 1
    assert sdk.clients[0].is_connected is True


def test_cancelled_create_cleans_client_and_preserves_cancellation(
    channel_env,
):
    sdk = FakeSdk()
    entered = asyncio.Event()

    async def blocking_connect(client):
        client._connected = True
        entered.set()
        await asyncio.Event().wait()

    sdk.connect_behavior = blocking_connect
    factory = _factory(
        channel_env.session_factory,
        channel_env.store,
        sdk,
        auth_timeout_seconds=0.5,
    )

    async def scenario():
        task = asyncio.create_task(
            factory.create(channel_env.connector_id)
        )
        await asyncio.wait_for(entered.wait(), timeout=0.5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=0.5)
        assert len(sdk.clients) == 1
        assert sdk.clients[0].disconnect_calls == 1
        assert sdk.clients[0].is_connected is False

        async def connect_success(client):
            client._connected = True
            client.emit("authenticated")

        sdk.connect_behavior = connect_success
        handle = await asyncio.wait_for(
            factory.create(channel_env.connector_id),
            timeout=0.5,
        )
        await factory.close(handle)

    asyncio.run(scenario())
    assert len(sdk.clients) == 2


def test_poisoned_factory_rejects_inflight_create_after_authentication(
    channel_env,
):
    sdk = FakeSdk()
    factory = _factory(
        channel_env.session_factory,
        channel_env.store,
        sdk,
        auth_timeout_seconds=0.5,
        cleanup_timeout_seconds=0.02,
    )
    entered = asyncio.Event()
    release = asyncio.Event()

    async def blocking_authentication(client):
        client._connected = True
        entered.set()
        await release.wait()
        client.emit("authenticated")

    async def scenario():
        handle_a = await asyncio.wait_for(
            factory.create(channel_env.connector_id),
            timeout=0.5,
        )
        client_a = handle_a.client
        sdk.connect_behavior = blocking_authentication
        create_b = asyncio.create_task(
            factory.create(channel_env.connector_id)
        )
        await asyncio.wait_for(entered.wait(), timeout=0.5)
        client_b = sdk.clients[1]

        def disconnect_behavior(client):
            if client is client_a:
                return
            client._connected = False

        sdk.disconnect_behavior = disconnect_behavior
        with pytest.raises(WeComClientSetupError) as poison_error:
            await asyncio.wait_for(
                factory.close(handle_a),
                timeout=0.5,
            )
        _assert_setup_error(
            poison_error,
            "client_cleanup_timeout",
            retryable=False,
        )

        release.set()
        with pytest.raises(WeComClientSetupError) as create_error:
            await asyncio.wait_for(create_b, timeout=0.5)
        _assert_setup_error(
            create_error,
            "client_cleanup_timeout",
            retryable=False,
        )
        assert client_b.disconnect_calls == 1
        assert client_b.is_connected is False

        with pytest.raises(WeComClientSetupError) as third_error:
            await asyncio.wait_for(
                factory.create(channel_env.connector_id),
                timeout=0.5,
            )
        _assert_setup_error(
            third_error,
            "client_cleanup_timeout",
            retryable=False,
        )

    asyncio.run(scenario())
    assert len(sdk.options) == 2
    assert len(sdk.clients) == 2
    assert sdk.clients[0].is_connected is True
    assert sdk.clients[1].disconnect_calls == 1


def test_poisoned_factory_blocks_before_sdk_construction(channel_env):
    entered = threading.Event()
    release = threading.Event()

    class BlockingCredentialStore(InMemoryCredentialStore):
        def __init__(self):
            super().__init__()
            self.calls = 0

        def get(self, target: str) -> str:
            self.calls += 1
            if self.calls == 2:
                entered.set()
                release.wait(timeout=2.0)
            return super().get(target)

    store = BlockingCredentialStore()
    store.set(
        get_channel_secret_target(channel_env.connector_id),
        SECRET_SENTINEL,
    )
    sdk = FakeSdk()
    factory = _factory(
        channel_env.session_factory,
        store,
        sdk,
        cleanup_timeout_seconds=0.02,
    )

    async def scenario():
        handle = await asyncio.wait_for(
            factory.create(channel_env.connector_id),
            timeout=0.5,
        )
        create_second = asyncio.create_task(
            factory.create(channel_env.connector_id)
        )
        try:
            reached_secret_read = await asyncio.wait_for(
                asyncio.to_thread(entered.wait, 1.0),
                timeout=0.5,
            )
            assert reached_secret_read is True
            handle.client._connected = True
            sdk.disconnect_behavior = lambda _client: None
            with pytest.raises(WeComClientSetupError) as poison_error:
                await asyncio.wait_for(
                    factory.close(handle),
                    timeout=0.5,
                )
            _assert_setup_error(
                poison_error,
                "client_cleanup_timeout",
                retryable=False,
            )
        finally:
            release.set()

        with pytest.raises(WeComClientSetupError) as create_error:
            await asyncio.wait_for(create_second, timeout=0.5)
        _assert_setup_error(
            create_error,
            "client_cleanup_timeout",
            retryable=False,
        )

    asyncio.run(scenario())
    assert len(sdk.options) == 1
    assert len(sdk.clients) == 1


def test_concurrent_close_timeout_does_not_disconnect_twice(channel_env):
    sdk = FakeSdk()
    factory = _factory(
        channel_env.session_factory,
        channel_env.store,
        sdk,
        cleanup_timeout_seconds=0.02,
    )

    async def scenario():
        handle = await asyncio.wait_for(
            factory.create(channel_env.connector_id),
            timeout=0.5,
        )
        sdk.disconnect_behavior = lambda _client: None
        results = await asyncio.wait_for(
            asyncio.gather(
                factory.close(handle),
                factory.close(handle),
                return_exceptions=True,
            ),
            timeout=0.5,
        )
        assert len(results) == 2
        for result in results:
            assert isinstance(result, WeComClientSetupError)
            assert result.error_code == "client_cleanup_timeout"
            assert result.retryable is False
            assert result.__cause__ is None
            assert result.__context__ is None
            _assert_secret_not_in_traceback(
                result,
                SECRET_SENTINEL,
                require_create_frame=False,
            )
        assert handle.closed is False
        assert sdk.clients[0].disconnect_calls == 1
        assert sdk.clients[0].is_connected is True

    asyncio.run(scenario())
