"""Authenticated WeCom SDK client factory with lazy SDK loading."""

from __future__ import annotations

import asyncio
import threading
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any
from uuid import UUID

from backend.channels.safe_logger import (
    SafeSdkLogger,
    suppress_sdk_dependency_logging,
)
from backend.security.channel_credentials import (
    get_channel_secret,
    get_channel_secret_target,
)
from backend.security.credential_store import (
    CredentialNotFoundError,
    CredentialStore,
)
from backend.storage.models import ChannelConnector


class WeComClientSetupError(Exception):
    """Fixed-code client setup failure with no SDK exception retained."""

    def __init__(self, error_code: str, *, retryable: bool) -> None:
        self.error_code = error_code
        self.retryable = retryable
        super().__init__(error_code)


@dataclass(eq=False, repr=False)
class WeComClientHandle:
    connector_id: UUID
    client: Any
    closed: bool = False
    _close_lock: asyncio.Lock = field(default_factory=asyncio.Lock, repr=False)
    _cleanup_timed_out: bool = field(default=False, repr=False)

    def __repr__(self) -> str:
        return (
            f"WeComClientHandle(connector_id={self.connector_id}, "
            f"closed={self.closed}, client_type={type(self.client).__name__})"
        )


@dataclass(frozen=True, repr=False)
class _ConnectorConfiguration:
    connector_id: UUID
    bot_id: str
    secret_target: str


def _default_sdk_loader() -> tuple[type[Any], type[Any]]:
    suppress_sdk_dependency_logging()
    from aibot import WSClient, WSClientOptions

    return WSClient, WSClientOptions


class WeComClientFactory:
    def __init__(
        self,
        session_factory: Callable[[], Any],
        *,
        credential_store: CredentialStore | None = None,
        sdk_loader: Callable[[], tuple[type[Any], type[Any]]] | None = None,
        logger_sink: Callable[[str], None] | None = None,
        client_configure: Callable[[Any], None] | None = None,
        auth_timeout_seconds: float = 10.0,
        auth_settle_seconds: float = 0.02,
        cleanup_timeout_seconds: float = 5.0,
        poll_interval_seconds: float = 0.005,
    ) -> None:
        if min(
            auth_timeout_seconds,
            cleanup_timeout_seconds,
            poll_interval_seconds,
        ) <= 0 or auth_settle_seconds < 0:
            raise ValueError("Invalid WeCom client lifecycle timeout")
        if client_configure is not None and not callable(client_configure):
            raise ValueError("client_configure must be callable")
        self._session_factory = session_factory
        self._credential_store = credential_store
        self._sdk_loader = sdk_loader or _default_sdk_loader
        self._logger_sink = logger_sink
        self._client_configure = client_configure
        self._auth_timeout_seconds = float(auth_timeout_seconds)
        self._auth_settle_seconds = float(auth_settle_seconds)
        self._cleanup_timeout_seconds = float(cleanup_timeout_seconds)
        self._poll_interval_seconds = float(poll_interval_seconds)
        self._state_lock = threading.Lock()
        self._creating = False
        self._blocked_failure: str | None = None

    def _begin_create(self) -> None:
        with self._state_lock:
            if self._blocked_failure is not None:
                code = self._blocked_failure
                raise WeComClientSetupError(code, retryable=False)
            if self._creating:
                raise WeComClientSetupError(
                    "client_initialization_in_progress",
                    retryable=True,
                )
            self._creating = True

    def _end_create(self) -> None:
        with self._state_lock:
            self._creating = False

    def _block_factory(self, error_code: str) -> None:
        with self._state_lock:
            if self._blocked_failure is None:
                self._blocked_failure = error_code

    def _raise_if_blocked(self) -> None:
        with self._state_lock:
            code = self._blocked_failure
        if code is not None:
            raise WeComClientSetupError(code, retryable=False)

    def _confirm_creation_success(self) -> None:
        """Linearize successful creation before a handle is returned."""
        with self._state_lock:
            code = self._blocked_failure
        if code is not None:
            raise WeComClientSetupError(code, retryable=False)

    def _read_configuration(self, connector_id: UUID) -> _ConnectorConfiguration:
        failure: str | None = None
        try:
            with self._session_factory() as db:
                connector = db.get(ChannelConnector, connector_id)
                if connector is None:
                    failure = "connector_not_found"
                elif connector.channel_type != "wecom":
                    failure = "unsupported_channel_type"
                elif not connector.enabled:
                    failure = "connector_disabled"
                elif (
                    not isinstance(connector.bot_id, str)
                    or not connector.bot_id
                    or len(connector.bot_id) > 255
                    or any(
                        character.isspace() or ord(character) < 32
                        for character in connector.bot_id
                    )
                ):
                    failure = "connector_invalid"
                elif connector.secret_target != get_channel_secret_target(connector.id):
                    failure = "credential_target_mismatch"
                else:
                    return _ConnectorConfiguration(
                        connector_id=connector.id,
                        bot_id=connector.bot_id,
                        secret_target=connector.secret_target,
                    )
        except Exception:
            failure = "configuration_store_unavailable"
        if failure is not None:
            raise WeComClientSetupError(
                failure,
                retryable=failure == "configuration_store_unavailable",
            )
        raise RuntimeError("Configuration loader did not return or fail")

    def _read_secret(self, connector_id: UUID) -> str:
        failure: str | None = None
        secret: str | None = None
        try:
            secret = get_channel_secret(
                connector_id,
                store=self._credential_store,
            )
        except CredentialNotFoundError:
            failure = "credential_missing"
        except UnicodeDecodeError:
            failure = "credential_invalid"
        except OSError:
            failure = "credential_store_unavailable"
        except Exception:
            failure = "credential_store_unavailable"
        if failure is not None:
            raise WeComClientSetupError(
                failure,
                retryable=failure == "credential_store_unavailable",
            )
        if not isinstance(secret, str) or not secret.strip():
            raise WeComClientSetupError("credential_invalid", retryable=False)
        return secret

    def _load_sdk(self) -> tuple[Any, Any]:
        failure = False
        loaded: tuple[Any, Any] | None = None
        try:
            loaded = self._sdk_loader()
            if (
                not isinstance(loaded, tuple)
                or len(loaded) != 2
                or not callable(loaded[0])
                or not callable(loaded[1])
            ):
                failure = True
                loaded = None
        except Exception:
            failure = True
        if failure or loaded is None:
            raise WeComClientSetupError("sdk_unavailable", retryable=False)
        return loaded

    @staticmethod
    def _is_connected(client: Any) -> bool:
        try:
            return bool(client.is_connected)
        except Exception:
            return False

    async def _cleanup_client(self, client: Any) -> None:
        try:
            client.disconnect()
        except Exception:
            pass
        deadline = asyncio.get_running_loop().time() + self._cleanup_timeout_seconds
        while self._is_connected(client):
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                self._block_factory("client_cleanup_timeout")
                raise WeComClientSetupError(
                    "client_cleanup_timeout",
                    retryable=False,
                )
            await asyncio.sleep(min(self._poll_interval_seconds, remaining))

    async def _close_handle(self, handle: WeComClientHandle) -> None:
        async with handle._close_lock:
            if handle.closed:
                return
            if handle._cleanup_timed_out:
                if self._is_connected(handle.client):
                    self._block_factory("client_cleanup_timeout")
                    raise WeComClientSetupError(
                        "client_cleanup_timeout",
                        retryable=False,
                    )
                handle.closed = True
                return
            try:
                await self._cleanup_client(handle.client)
            except WeComClientSetupError:
                handle._cleanup_timed_out = True
                raise
            handle.closed = True

    async def close(self, handle: WeComClientHandle) -> None:
        cleanup_code: str | None = None
        cleanup_retryable = False
        try:
            await self._close_handle(handle)
        except WeComClientSetupError as error:
            cleanup_code = error.error_code
            cleanup_retryable = error.retryable
        if cleanup_code is not None:
            # Do not retain a close traceback whose frame references the Client.
            handle = None
            raise WeComClientSetupError(
                cleanup_code,
                retryable=cleanup_retryable,
            )

    async def _authenticate(
        self,
        client: Any,
        safe_logger: SafeSdkLogger,
    ) -> None:
        authenticated = asyncio.Event()
        errored = asyncio.Event()
        disconnected = asyncio.Event()

        client.on("authenticated", lambda *_args: authenticated.set())
        client.on("error", lambda *_args: errored.set())
        client.on("disconnected", lambda *_args: disconnected.set())

        loop = asyncio.get_running_loop()
        deadline = loop.time() + self._auth_timeout_seconds
        connect_error = False
        timed_out = False
        try:
            remaining = max(0.001, deadline - loop.time())
            await asyncio.wait_for(client.connect(), timeout=remaining)
        except TimeoutError:
            timed_out = True
        except Exception:
            connect_error = True

        def authentication_failed() -> bool:
            return safe_logger.authentication_failed_seen or (
                authenticated.is_set() and errored.is_set()
            )

        def ready() -> bool:
            return authenticated.is_set() and self._is_connected(client)

        # A failed connect() can still have emitted stale events before the
        # exception. Classify the failure first and never turn it into success.
        if authentication_failed():
            raise WeComClientSetupError("authentication_failed", retryable=False)
        if timed_out:
            raise WeComClientSetupError("authentication_timeout", retryable=True)
        if connect_error or errored.is_set() or disconnected.is_set():
            raise WeComClientSetupError("connection_failed", retryable=True)

        while loop.time() < deadline:
            if authentication_failed():
                raise WeComClientSetupError(
                    "authentication_failed",
                    retryable=False,
                )
            if errored.is_set() or disconnected.is_set():
                raise WeComClientSetupError("connection_failed", retryable=True)
            if ready():
                # Let callbacks queued in the same loop turn surface before
                # reporting success. The authenticated event and is_connected
                # are both required; Safe Logger is never the success source.
                await asyncio.sleep(self._auth_settle_seconds)
                if authentication_failed():
                    raise WeComClientSetupError(
                        "authentication_failed",
                        retryable=False,
                    )
                if (
                    errored.is_set()
                    or disconnected.is_set()
                    or not self._is_connected(client)
                ):
                    raise WeComClientSetupError(
                        "connection_failed",
                        retryable=True,
                    )
                return
            await asyncio.sleep(self._poll_interval_seconds)
        raise WeComClientSetupError("authentication_timeout", retryable=True)

    async def create(self, connector_id: UUID) -> WeComClientHandle:
        self._begin_create()
        handle: WeComClientHandle | None = None
        try:
            try:
                config = await asyncio.to_thread(
                    self._read_configuration,
                    connector_id,
                )
            except WeComClientSetupError as error:
                failure = error
            except Exception:
                failure = WeComClientSetupError(
                    "configuration_store_unavailable",
                    retryable=True,
                )
            else:
                failure = None
            if failure is not None:
                raise failure

            try:
                secret = await asyncio.to_thread(
                    self._read_secret,
                    config.connector_id,
                )
            except WeComClientSetupError as error:
                failure = error
            except Exception:
                failure = WeComClientSetupError(
                    "credential_store_unavailable",
                    retryable=True,
                )
            else:
                failure = None
            if failure is not None:
                raise failure
            # The secret variable is deliberately function-local and is never
            # assigned to the factory or returned handle.
            secret_value = secret

            safe_logger = SafeSdkLogger(self._logger_sink)
            sdk_failure: WeComClientSetupError | None = None
            client: Any | None = None
            options: Any | None = None
            try:
                self._raise_if_blocked()
                client_class, options_class = self._load_sdk()
                options = options_class(
                    bot_id=config.bot_id,
                    secret=secret_value,
                    logger=safe_logger,
                    max_reconnect_attempts=0,
                )
                client = client_class(options)
            except WeComClientSetupError as error:
                sdk_failure = error
            except Exception:
                sdk_failure = WeComClientSetupError(
                    "sdk_unavailable",
                    retryable=False,
                )
            finally:
                secret_value = ""
                secret = ""
                options = None
            if sdk_failure is not None:
                raise sdk_failure
            if client is None:
                raise WeComClientSetupError("sdk_unavailable", retryable=False)

            handle: WeComClientHandle | None = None
            failure_code: str | None = None
            failure_retryable = False
            cancelled = False
            try:
                if self._client_configure is not None:
                    self._client_configure(client)
                handle = WeComClientHandle(
                    connector_id=config.connector_id,
                    client=client,
                )
                await self._authenticate(client, safe_logger)
                self._confirm_creation_success()
            except WeComClientSetupError as error:
                failure_code = error.error_code
                failure_retryable = error.retryable
            except asyncio.CancelledError:
                cancelled = True
            except Exception:
                failure_code = "connection_failed"
                failure_retryable = True
            else:
                return handle

            cleanup_code: str | None = None
            cleanup_retryable = False
            try:
                if handle is None:
                    await self._cleanup_client(client)
                else:
                    await self._close_handle(handle)
            except WeComClientSetupError as error:
                cleanup_code = error.error_code
                cleanup_retryable = error.retryable

            # Clear every reference that can reach SDK Options or a Secret
            # before constructing the fixed error and capturing a traceback.
            client = None
            handle = None
            safe_logger = None
            if cleanup_code is not None:
                raise WeComClientSetupError(
                    cleanup_code,
                    retryable=cleanup_retryable,
                )
            if cancelled:
                raise asyncio.CancelledError()
            if failure_code is None:
                failure_code = "connection_failed"
                failure_retryable = True
            raise WeComClientSetupError(
                failure_code,
                retryable=failure_retryable,
            )
        finally:
            self._end_create()
