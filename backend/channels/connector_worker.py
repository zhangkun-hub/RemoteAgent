"""Connector Worker skeleton with injectable runtime, control, and SDK."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from enum import IntEnum
import logging
import math
import os
import re
import threading
from typing import Any, Protocol
from uuid import UUID

from backend.channels.connector import ConnectorRuntime, ConnectorState
from backend.channels.connector_control import (
    ConnectorControlClient,
    ConnectorControlRejected,
    ConnectorControlUnavailable,
    ConnectorExpectedIdentity,
    ConnectorFailureCode,
    ConnectorReportedState,
    FAILURE_CODES,
    REPORTED_STATES,
)
from backend.channels.deepseek_task_intent import DeepSeekTaskIntentInterpreter
from backend.channels.inbox_runner import InboxRunner
from backend.channels.outbox_consumer import ChannelOutboxConsumer
from backend.channels.outbox_runner import OutboxRunner
from backend.channels.safe_logger import SAFE_LOG_EVENTS
from backend.channels.task_event_scanner import ChannelTaskEventScanner
from backend.channels.task_intent import TaskSubmissionFailureCode
from backend.channels.wecom_client import (
    WeComClientFactory,
    WeComClientSetupError,
)
from backend.process.identity import process_started_at
from backend.process.windows_mutex import (
    LeaseErrorCode,
    WindowsNamedLeaseError,
    acquire_worker_lease,
)
from backend.security.credential_store import CredentialStore
from backend.settings import Settings
from backend.storage.models import ChannelConnector


logger = logging.getLogger(__name__)
_PIPE_NAME = re.compile(r"[A-Za-z0-9._-]{1,200}")
_INBOX_RESULT_EVENTS = {
    "accepted": "inbound_command_accepted",
    "invalid_command": "invalid_command",
    "inbound_unauthorized": "inbound_unauthorized",
    "database_busy": "database_busy",
    "internal_error": "internal_error",
    "worker_unavailable": "worker_unavailable",
    "message_identifier_conflict": "message_identifier_conflict",
    "inbound_conflict": "inbound_conflict",
    "connector_unavailable": "connector_unavailable",
    "invalid_frame": "invalid_frame",
    "unsupported_command": "unsupported_command",
    "unsupported_message_type": "unsupported_message_type",
    "unsupported_chat_type": "unsupported_chat_type",
    "bot_mismatch": "bot_mismatch",
    "invalid_message_id": "invalid_message_id",
    "invalid_sender": "invalid_sender",
    "invalid_text": "invalid_text",
    "queue_full": "queue_full",
    "stale_connection": "stale_connection",
    "connection_unavailable": "connection_unavailable",
    **{
        code.value: code.value
        for code in TaskSubmissionFailureCode
    },
}
_INBOX_EVENT_NAMES = frozenset(
    {
        "inbound_text_frame_received",
        *_INBOX_RESULT_EVENTS.values(),
    }
)


class ConnectorWorkerExitCode(IntEnum):
    STOPPED = 0
    INVALID_ARGUMENTS = 2
    REGISTRATION_REJECTED = 10
    STARTUP_FAILED = 20
    RUNTIME_FAILED = 21
    IPC_UNAVAILABLE = 22
    PROCESS_IDENTITY_UNAVAILABLE = 23
    CLEANUP_FAILED = 24
    INTERNAL_ERROR = 25
    WORKER_INSTANCE_CONFLICT = 26
    LEASE_ACQUISITION_FAILED = 27
    LEASE_RELEASE_FAILED = 28


class ConnectorWorkerFailure(Exception):
    """Fixed-code Worker failure without retaining the original exception."""

    def __init__(self, error_code: ConnectorFailureCode | str):
        code = (
            error_code.value
            if isinstance(error_code, ConnectorFailureCode)
            else str(error_code)
        )
        if code not in FAILURE_CODES:
            code = ConnectorFailureCode.RUNTIME_FAILED.value
        self.error_code = code
        super().__init__(code)


@dataclass(frozen=True, slots=True)
class ConnectorWorkerConfig:
    connector_id: UUID
    worker_generation: UUID
    control_pipe_name: str

    def __post_init__(self) -> None:
        if not isinstance(self.connector_id, UUID):
            raise ValueError("connector_id must be a UUID")
        if not isinstance(self.worker_generation, UUID):
            raise ValueError("worker_generation must be a UUID")
        if (
            not isinstance(self.control_pipe_name, str)
            or not _PIPE_NAME.fullmatch(self.control_pipe_name)
        ):
            raise ValueError("Invalid connector control pipe name")


class ConnectorRuntimeLike(Protocol):
    @property
    def state(self) -> Any: ...

    def request_stop(self) -> None: ...

    async def run(self) -> Any: ...


class ConnectorControlPort(Protocol):
    def register(self) -> None: ...

    def report_state(self, state: str) -> None: ...

    def report_failure(self, error_code: str) -> None: ...

    def wait_for_stop(self, *, timeout: float = 1.0) -> str: ...


class ConnectorWorkerLease(Protocol):
    def close_checked(self) -> bool: ...


def _default_worker_lease_factory(
    connector_id: UUID,
    worker_generation: UUID,
) -> ConnectorWorkerLease:
    return acquire_worker_lease(
        connector_id=connector_id,
        worker_generation=worker_generation,
    )


@dataclass(frozen=True, slots=True)
class _WorkerRuntimeOutcome:
    exit_code: ConnectorWorkerExitCode
    failure_code: ConnectorFailureCode | None = None
    report_stopped: bool = False


async def _wait_task_uninterruptibly(
    task: asyncio.Task[Any],
    *,
    on_cancel,
) -> BaseException | None:
    deferred_error: BaseException | None = None
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            if task.done():
                break
            try:
                on_cancel()
            except BaseException as error:
                if deferred_error is None:
                    deferred_error = error
            continue
        except BaseException as error:
            if task.done():
                break
            if deferred_error is None:
                deferred_error = error
            try:
                on_cancel()
            except BaseException as cancel_error:
                if deferred_error is None:
                    deferred_error = cancel_error
            continue
    if task.cancelled():
        try:
            task.result()
        except BaseException as error:
            return error
    try:
        task.result()
    except BaseException as error:
        return deferred_error or error
    return deferred_error


def _request_runtime_stop_safely(runtime: ConnectorRuntimeLike) -> None:
    try:
        runtime.request_stop()
    except BaseException:
        return


def _enum_value(value: object) -> str | None:
    raw = getattr(value, "value", value)
    return raw if isinstance(raw, str) else None


def _runtime_state(runtime: ConnectorRuntimeLike) -> str | None:
    value = _enum_value(getattr(runtime, "state", None))
    return value if value in REPORTED_STATES else None


def _setup_failure_code(error: WeComClientSetupError) -> ConnectorFailureCode:
    code = error.error_code
    if code == "connector_not_found":
        return ConnectorFailureCode.CONNECTOR_NOT_FOUND
    if code == "connector_disabled":
        return ConnectorFailureCode.CONNECTOR_DISABLED
    if code in {
        "connector_invalid",
        "unsupported_channel_type",
        "configuration_store_unavailable",
    }:
        return ConnectorFailureCode.CONNECTOR_UNAVAILABLE
    if code in {
        "credential_missing",
        "credential_invalid",
        "credential_store_unavailable",
        "credential_target_mismatch",
    }:
        return ConnectorFailureCode.CREDENTIAL_UNAVAILABLE
    if code == "sdk_unavailable":
        return ConnectorFailureCode.SDK_UNAVAILABLE
    if code == "authentication_failed":
        return ConnectorFailureCode.AUTHENTICATION_FAILED
    if code == "authentication_timeout":
        return ConnectorFailureCode.AUTHENTICATION_TIMEOUT
    if code == "connection_failed":
        return ConnectorFailureCode.CONNECTION_FAILED
    if code == "client_cleanup_timeout":
        return ConnectorFailureCode.CLIENT_CLEANUP_TIMEOUT
    return ConnectorFailureCode.RUNTIME_FAILED


def _failure_code_from_exception(
    error: BaseException,
    *,
    default: ConnectorFailureCode = ConnectorFailureCode.RUNTIME_FAILED,
) -> ConnectorFailureCode:
    if isinstance(error, ConnectorWorkerFailure):
        return ConnectorFailureCode(error.error_code)
    if isinstance(error, WeComClientSetupError):
        return _setup_failure_code(error)
    return default


def _runtime_failure_code(
    runtime: ConnectorRuntimeLike,
    result: object,
) -> ConnectorFailureCode:
    explicit = getattr(runtime, "failure_code", None)
    if isinstance(explicit, ConnectorFailureCode):
        return explicit
    if isinstance(explicit, str) and explicit in FAILURE_CODES:
        return ConnectorFailureCode(explicit)

    generation = getattr(runtime, "_current_generation", None)
    stage = getattr(generation, "cleanup_failure_stage", None)
    if isinstance(stage, str):
        if "client_close" in stage:
            return ConnectorFailureCode.CLIENT_CLOSE_TIMEOUT
        if "timeout" in stage or "not_drained" in stage:
            return ConnectorFailureCode.CLEANUP_TIMEOUT
    internal = getattr(generation, "internal_error", None)
    if isinstance(internal, BaseException):
        return _failure_code_from_exception(internal)
    if _enum_value(result) == ConnectorState.FAILED.value:
        return ConnectorFailureCode.RUNTIME_FAILED
    return ConnectorFailureCode.RUNTIME_FAILED


def _exit_code_for_failure(code: str) -> ConnectorWorkerExitCode:
    if code in {
        ConnectorFailureCode.CLEANUP_TIMEOUT.value,
        ConnectorFailureCode.CLIENT_CLEANUP_TIMEOUT.value,
        ConnectorFailureCode.CLIENT_CLOSE_TIMEOUT.value,
    }:
        return ConnectorWorkerExitCode.CLEANUP_FAILED
    return ConnectorWorkerExitCode.RUNTIME_FAILED


class ConnectorWorker:
    def __init__(
        self,
        config: ConnectorWorkerConfig,
        *,
        runtime_factory: Callable[[], ConnectorRuntimeLike],
        control: ConnectorControlPort | None = None,
        worker_lease_factory: Callable[
            [UUID, UUID],
            ConnectorWorkerLease,
        ] = _default_worker_lease_factory,
        process_id: int | None = None,
        process_started_at: datetime | None = None,
        status_interval: float = 0.05,
        control_wait_timeout: float = 0.25,
    ) -> None:
        if not isinstance(config, ConnectorWorkerConfig):
            raise TypeError("config must be ConnectorWorkerConfig")
        if not callable(runtime_factory):
            raise ValueError("runtime_factory must be callable")
        if not callable(worker_lease_factory):
            raise ValueError("worker_lease_factory must be callable")
        for name, value in (
            ("status_interval", status_interval),
            ("control_wait_timeout", control_wait_timeout),
        ):
            if (
                isinstance(value, bool)
                or not isinstance(value, (int, float))
                or not math.isfinite(float(value))
                or float(value) <= 0
            ):
                raise ValueError(f"{name} must be positive")
        self.config = config
        self._runtime_factory = runtime_factory
        self._control = control
        self._worker_lease_factory = worker_lease_factory
        self.process_id = os.getpid() if process_id is None else process_id
        if (
            isinstance(self.process_id, bool)
            or not isinstance(self.process_id, int)
            or self.process_id <= 0
        ):
            raise ValueError("process_id must be a positive integer")
        self.process_started_at = process_started_at
        self._status_interval = float(status_interval)
        self._control_wait_timeout = float(control_wait_timeout)
        self._runtime_lock = threading.Lock()
        self._runtime: ConnectorRuntimeLike | None = None
        self._stop_requested = threading.Event()
        self._started = False
        self._ipc_failure = False
        self._uncertain_worker_lease: Any | None = None

    def request_stop(self) -> None:
        self._stop_requested.set()
        with self._runtime_lock:
            runtime = self._runtime
        if runtime is not None:
            runtime.request_stop()

    def _expected_identity(self) -> ConnectorExpectedIdentity | None:
        if self.process_started_at is None:
            self.process_started_at = process_started_at(self.process_id)
        if self.process_started_at is None:
            return None
        return ConnectorExpectedIdentity(
            connector_id=self.config.connector_id,
            worker_generation=self.config.worker_generation,
            process_id=self.process_id,
            process_started_at=self.process_started_at,
        )

    async def _report_state_safely(
        self,
        control: ConnectorControlPort,
        state: str,
    ) -> bool:
        try:
            await asyncio.to_thread(control.report_state, state)
            return True
        except (ConnectorControlUnavailable, ConnectorControlRejected):
            return False
        except Exception:
            return False

    async def _report_failure_safely(
        self,
        control: ConnectorControlPort,
        error_code: ConnectorFailureCode,
    ) -> None:
        try:
            await asyncio.to_thread(
                control.report_failure,
                error_code.value,
            )
        except Exception:
            pass

    async def _control_loop(
        self,
        runtime: ConnectorRuntimeLike,
        control: ConnectorControlPort,
    ) -> None:
        while not self._stop_requested.is_set():
            try:
                command = await asyncio.to_thread(
                    control.wait_for_stop,
                    timeout=self._control_wait_timeout,
                )
            except asyncio.CancelledError:
                raise
            except (
                ConnectorControlUnavailable,
                ConnectorControlRejected,
            ):
                self._ipc_failure = True
                runtime.request_stop()
                return
            except Exception:
                self._ipc_failure = True
                runtime.request_stop()
                return
            if command == "stop":
                runtime.request_stop()
                return

    async def _run_runtime_outcome(
        self,
        control: ConnectorControlPort,
    ) -> _WorkerRuntimeOutcome:
        try:
            runtime = self._runtime_factory()
        except Exception as error:
            code = _failure_code_from_exception(
                error,
                default=ConnectorFailureCode.RUNTIME_FAILED,
            )
            logger.warning(
                "connector_worker_initialization_failed "
                "connector_id=%s worker_generation=%s pid=%s code=%s",
                self.config.connector_id,
                self.config.worker_generation,
                self.process_id,
                code.value,
            )
            return _WorkerRuntimeOutcome(
                exit_code=ConnectorWorkerExitCode.STARTUP_FAILED,
                failure_code=code,
            )

        logger.info(
            "connector_worker_runtime_initialized "
            "connector_id=%s worker_generation=%s pid=%s",
            self.config.connector_id,
            self.config.worker_generation,
            self.process_id,
        )
        with self._runtime_lock:
            self._runtime = runtime
        if self._stop_requested.is_set():
            _request_runtime_stop_safely(runtime)

        last_reported: str | None = None
        initial_state = _runtime_state(runtime)
        if initial_state is not None:
            if await self._report_state_safely(control, initial_state):
                last_reported = initial_state
            else:
                self._ipc_failure = True
                _request_runtime_stop_safely(runtime)

        run_task = asyncio.create_task(runtime.run())
        control_task = asyncio.create_task(
            self._control_loop(runtime, control)
        )
        try:
            while not run_task.done():
                if not self._ipc_failure:
                    current_state = _runtime_state(runtime)
                    if (
                        current_state is not None
                        and current_state != last_reported
                    ):
                        if await self._report_state_safely(
                            control,
                            current_state,
                        ):
                            last_reported = current_state
                        else:
                            self._ipc_failure = True
                            _request_runtime_stop_safely(runtime)
                if run_task.done():
                    break
                waiters = {run_task}
                if not control_task.done():
                    waiters.add(control_task)
                await asyncio.wait(
                    waiters,
                    timeout=self._status_interval,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if control_task.done():
                    try:
                        control_task.result()
                    except asyncio.CancelledError as error:
                        _request_runtime_stop_safely(runtime)
                        raise error
                    except Exception:
                        self._ipc_failure = True
                        _request_runtime_stop_safely(runtime)
                    except BaseException:
                        _request_runtime_stop_safely(runtime)
                        raise

            try:
                result = await run_task
            except asyncio.CancelledError:
                raise
            except Exception as error:
                code = _failure_code_from_exception(error)
                return _WorkerRuntimeOutcome(
                    exit_code=_exit_code_for_failure(code.value),
                    failure_code=code,
                )

            if self._ipc_failure:
                return _WorkerRuntimeOutcome(
                    exit_code=ConnectorWorkerExitCode.IPC_UNAVAILABLE,
                    failure_code=ConnectorFailureCode.IPC_UNAVAILABLE,
                )

            result_value = _enum_value(result)
            if result_value == ConnectorState.STOPPED.value:
                return _WorkerRuntimeOutcome(
                    exit_code=ConnectorWorkerExitCode.STOPPED,
                    report_stopped=True,
                )

            code = _runtime_failure_code(runtime, result)
            return _WorkerRuntimeOutcome(
                exit_code=_exit_code_for_failure(code.value),
                failure_code=code,
            )
        except asyncio.CancelledError:
            _request_runtime_stop_safely(runtime)
            raise
        finally:
            with self._runtime_lock:
                self._runtime = None
            if not run_task.done():
                _request_runtime_stop_safely(runtime)
            _ = await _wait_task_uninterruptibly(
                run_task,
                on_cancel=lambda: _request_runtime_stop_safely(runtime),
            )
            if not control_task.done():
                control_task.cancel()
            _ = await _wait_task_uninterruptibly(
                control_task,
                on_cancel=control_task.cancel,
            )

    async def _finish_runtime_outcome(
        self,
        control: ConnectorControlPort,
        outcome: _WorkerRuntimeOutcome,
    ) -> ConnectorWorkerExitCode:
        if outcome.failure_code is not None:
            await self._report_failure_safely(
                control,
                outcome.failure_code,
            )
            logger.warning(
                "connector_worker_runtime_failed connector_id=%s "
                "worker_generation=%s pid=%s code=%s",
                self.config.connector_id,
                self.config.worker_generation,
                self.process_id,
                outcome.failure_code.value,
            )
            return outcome.exit_code
        if outcome.report_stopped:
            reported = await self._report_state_safely(
                control,
                ConnectorReportedState.STOPPED.value,
            )
            if not reported:
                logger.warning(
                    "connector_worker_stop_report_failed connector_id=%s "
                    "worker_generation=%s pid=%s code=%s",
                    self.config.connector_id,
                    self.config.worker_generation,
                    self.process_id,
                    ConnectorFailureCode.IPC_UNAVAILABLE.value,
                )
                return ConnectorWorkerExitCode.IPC_UNAVAILABLE
        logger.info(
            "connector_worker_stopped connector_id=%s "
            "worker_generation=%s pid=%s exit_code=%s",
            self.config.connector_id,
            self.config.worker_generation,
            self.process_id,
            int(outcome.exit_code),
        )
        return outcome.exit_code

    async def run(self) -> ConnectorWorkerExitCode:
        if self._started:
            raise RuntimeError("ConnectorWorker can only run once")
        self._started = True
        logger.info(
            "connector_worker_started connector_id=%s "
            "worker_generation=%s pid=%s",
            self.config.connector_id,
            self.config.worker_generation,
            self.process_id,
        )
        expected = self._expected_identity()
        if expected is None:
            logger.warning(
                "connector_worker_exit connector_id=%s "
                "worker_generation=%s pid=%s code=%s",
                self.config.connector_id,
                self.config.worker_generation,
                self.process_id,
                ConnectorWorkerExitCode.PROCESS_IDENTITY_UNAVAILABLE.value,
            )
            return ConnectorWorkerExitCode.PROCESS_IDENTITY_UNAVAILABLE
        control = self._control or ConnectorControlClient(
            self.config.control_pipe_name,
            expected,
        )
        self._control = control

        try:
            await asyncio.to_thread(control.register)
        except ConnectorControlRejected as error:
            logger.warning(
                "connector_worker_registration_rejected "
                "connector_id=%s worker_generation=%s pid=%s code=%s",
                self.config.connector_id,
                self.config.worker_generation,
                self.process_id,
                error.code,
            )
            return ConnectorWorkerExitCode.REGISTRATION_REJECTED
        except ConnectorControlUnavailable:
            logger.warning(
                "connector_worker_registration_failed connector_id=%s "
                "worker_generation=%s pid=%s code=%s",
                self.config.connector_id,
                self.config.worker_generation,
                self.process_id,
                ConnectorFailureCode.IPC_UNAVAILABLE.value,
            )
            return ConnectorWorkerExitCode.IPC_UNAVAILABLE
        logger.info(
            "connector_worker_registered connector_id=%s "
            "worker_generation=%s pid=%s",
            self.config.connector_id,
            self.config.worker_generation,
            self.process_id,
        )

        try:
            lease = await asyncio.to_thread(
                self._worker_lease_factory,
                self.config.connector_id,
                self.config.worker_generation,
            )
        except WindowsNamedLeaseError as error:
            self._uncertain_worker_lease = error.uncertain_lease
            conflict = (
                error.error_code is LeaseErrorCode.LEASE_ALREADY_EXISTS
            )
            code = (
                ConnectorFailureCode.WORKER_INSTANCE_CONFLICT
                if conflict
                else ConnectorFailureCode.WORKER_LEASE_ACQUISITION_FAILED
            )
            exit_code = (
                ConnectorWorkerExitCode.WORKER_INSTANCE_CONFLICT
                if conflict
                else ConnectorWorkerExitCode.LEASE_ACQUISITION_FAILED
            )
            await self._report_failure_safely(control, code)
            logger.warning(
                "connector_worker_lease_acquisition_failed "
                "connector_id=%s worker_generation=%s pid=%s code=%s",
                self.config.connector_id,
                self.config.worker_generation,
                self.process_id,
                code.value,
            )
            return exit_code
        except Exception:
            code = ConnectorFailureCode.WORKER_LEASE_ACQUISITION_FAILED
            await self._report_failure_safely(control, code)
            logger.warning(
                "connector_worker_lease_acquisition_failed "
                "connector_id=%s worker_generation=%s pid=%s code=%s",
                self.config.connector_id,
                self.config.worker_generation,
                self.process_id,
                code.value,
            )
            return ConnectorWorkerExitCode.LEASE_ACQUISITION_FAILED

        logger.info(
            "connector_worker_initialized connector_id=%s "
            "worker_generation=%s pid=%s",
            self.config.connector_id,
            self.config.worker_generation,
            self.process_id,
        )
        try:
            outcome = await self._run_runtime_outcome(control)
        except BaseException:
            try:
                released = await asyncio.to_thread(lease.close_checked)
            except BaseException:
                released = False
            if not released:
                self._uncertain_worker_lease = lease
                try:
                    await self._report_failure_safely(
                        control,
                        ConnectorFailureCode.WORKER_LEASE_RELEASE_FAILED,
                    )
                except BaseException:
                    pass
            raise

        try:
            released = bool(
                await asyncio.to_thread(lease.close_checked)
            )
        except Exception:
            released = False
        except BaseException:
            self._uncertain_worker_lease = lease
            raise
        if not released:
            self._uncertain_worker_lease = lease
            await self._report_failure_safely(
                control,
                ConnectorFailureCode.WORKER_LEASE_RELEASE_FAILED,
            )
            logger.warning(
                "connector_worker_lease_release_failed connector_id=%s "
                "worker_generation=%s pid=%s code=%s",
                self.config.connector_id,
                self.config.worker_generation,
                self.process_id,
                ConnectorFailureCode.WORKER_LEASE_RELEASE_FAILED.value,
            )
            return ConnectorWorkerExitCode.LEASE_RELEASE_FAILED
        return await self._finish_runtime_outcome(control, outcome)

    def run_sync(self) -> ConnectorWorkerExitCode:
        return asyncio.run(self.run())


def _load_connector_bot_id(
    connector_id: UUID,
    session_factory: Callable[[], Any],
) -> str:
    try:
        with session_factory() as db:
            connector = db.get(ChannelConnector, connector_id)
    except Exception:
        raise ConnectorWorkerFailure(
            ConnectorFailureCode.CONNECTOR_UNAVAILABLE
        ) from None
    if connector is None:
        raise ConnectorWorkerFailure(
            ConnectorFailureCode.CONNECTOR_NOT_FOUND
        )
    if connector.channel_type != "wecom":
        raise ConnectorWorkerFailure(
            ConnectorFailureCode.CONNECTOR_UNAVAILABLE
        )
    if not connector.enabled:
        raise ConnectorWorkerFailure(
            ConnectorFailureCode.CONNECTOR_DISABLED
        )
    bot_id = connector.bot_id
    if (
        not isinstance(bot_id, str)
        or not bot_id
        or len(bot_id) > 255
        or any(character.isspace() or ord(character) < 32 for character in bot_id)
    ):
        raise ConnectorWorkerFailure(
            ConnectorFailureCode.CONNECTOR_UNAVAILABLE
        )
    return bot_id


def build_connector_runtime(
    connector_id: UUID,
    *,
    worker_generation: UUID,
    session_factory: Callable[[], Any],
    settings: Settings,
    credential_store: CredentialStore | None = None,
    sdk_loader: Callable[[], tuple[type[Any], type[Any]]] | None = None,
) -> ConnectorRuntime:
    """Build the production runtime while keeping SDK and credentials injectable."""
    expected_bot_id = _load_connector_bot_id(connector_id, session_factory)

    def log_inbox_event(event_name: str) -> None:
        if event_name not in _INBOX_EVENT_NAMES:
            return
        try:
            logger.info(
                "connector_inbox_event connector_id=%s "
                "worker_generation=%s pid=%s event=%s",
                connector_id,
                worker_generation,
                os.getpid(),
                event_name,
            )
        except Exception:
            pass

    def inbox_event_sink(code: str) -> None:
        if not isinstance(code, str):
            return
        event_name = _INBOX_RESULT_EVENTS.get(code)
        if event_name is not None:
            log_inbox_event(event_name)

    def observe_text_frame(_frame: object) -> None:
        log_inbox_event("inbound_text_frame_received")

    task_intent_interpreter = (
        DeepSeekTaskIntentInterpreter(
            model=settings.codex_deepseek_model,
            credential_store=credential_store,
            timeout_seconds=settings.deepseek_task_intent_timeout_seconds,
            max_output_tokens=(
                settings.deepseek_task_intent_max_output_tokens
            ),
            proxy_url=settings.codex_proxy_url,
            no_proxy=settings.codex_no_proxy,
        )
        if settings.deepseek_task_intent_enabled
        else None
    )
    inbox_runner = InboxRunner(
        session_factory,
        connector_id,
        expected_bot_id,
        settings=settings,
        event_sink=inbox_event_sink,
        task_intent_interpreter=task_intent_interpreter,
    )

    def log_sdk_event(event_code: str) -> None:
        if event_code not in SAFE_LOG_EVENTS:
            return
        logger.info(
            "connector_wecom_sdk_event connector_id=%s "
            "worker_generation=%s pid=%s event=%s",
            connector_id,
            worker_generation,
            os.getpid(),
            event_code,
        )

    def factory_builder(callbacks):
        def configure_client(client: Any) -> None:
            client.on("message.text", observe_text_frame)
            callbacks.configure_client(client)

        return WeComClientFactory(
            session_factory,
            credential_store=credential_store,
            sdk_loader=sdk_loader,
            logger_sink=log_sdk_event,
            client_configure=configure_client,
        )

    def outbox_runner_builder(generation, _handle, sender):
        consumer = ChannelOutboxConsumer(
            session_factory,
            sender,
            connector_id=connector_id,
            claim_owner=(
                f"connector-worker:{connector_id}:"
                f"{worker_generation}:{generation}"
            ),
        )
        scanner = ChannelTaskEventScanner(
            session_factory,
            connector_id,
        )
        return OutboxRunner(consumer, scanner)

    return ConnectorRuntime(
        connector_id,
        factory_builder=factory_builder,
        outbox_runner_builder=outbox_runner_builder,
        inbox_runner=inbox_runner,
    )


def create_connector_worker(
    config: ConnectorWorkerConfig,
    *,
    session_factory: Callable[[], Any],
    settings: Settings,
    credential_store: CredentialStore | None = None,
    sdk_loader: Callable[[], tuple[type[Any], type[Any]]] | None = None,
    control: ConnectorControlPort | None = None,
    process_id: int | None = None,
    process_started_at_override: datetime | None = None,
) -> ConnectorWorker:
    def runtime_factory() -> ConnectorRuntime:
        return build_connector_runtime(
            config.connector_id,
            worker_generation=config.worker_generation,
            session_factory=session_factory,
            settings=settings,
            credential_store=credential_store,
            sdk_loader=sdk_loader,
        )

    return ConnectorWorker(
        config,
        runtime_factory=runtime_factory,
        control=control,
        process_id=process_id,
        process_started_at=process_started_at_override,
    )

