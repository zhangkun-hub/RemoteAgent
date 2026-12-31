"""Per-worker Connector control protocol over a restricted Named Pipe."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
import math
import threading
import time
from typing import Any, Protocol
from uuid import UUID

from backend.process.identity import process_identity_matches
from backend.process.ipc import (
    ConfirmableNamedPipe,
    NamedPipeRequestError,
    named_pipe_request,
)


class ConnectorMessageType(StrEnum):
    REGISTER = "register"
    REPORT_STATE = "report_state"
    REPORT_FAILURE = "report_failure"
    WAIT_FOR_STOP = "wait_for_stop"


class ConnectorReportedState(StrEnum):
    STARTING = "STARTING"
    INITIALIZING = "INITIALIZING"
    CONNECTING = "CONNECTING"
    RUNNING = "RUNNING"
    RESET_REQUIRED = "RESET_REQUIRED"
    STOPPING = "STOPPING"
    STOPPED = "STOPPED"
    FAILED = "FAILED"


class ConnectorFailureCode(StrEnum):
    CONNECTOR_NOT_FOUND = "connector_not_found"
    CONNECTOR_DISABLED = "connector_disabled"
    CONNECTOR_UNAVAILABLE = "connector_unavailable"
    CREDENTIAL_UNAVAILABLE = "credential_unavailable"
    SDK_UNAVAILABLE = "sdk_unavailable"
    AUTHENTICATION_FAILED = "authentication_failed"
    AUTHENTICATION_TIMEOUT = "authentication_timeout"
    CONNECTION_FAILED = "connection_failed"
    CLIENT_CLEANUP_TIMEOUT = "client_cleanup_timeout"
    RUNTIME_FAILED = "runtime_failed"
    CLEANUP_TIMEOUT = "cleanup_timeout"
    CLIENT_CLOSE_TIMEOUT = "client_close_timeout"
    IPC_UNAVAILABLE = "ipc_unavailable"
    INVALID_ARGUMENTS = "invalid_arguments"
    PROCESS_IDENTITY_UNAVAILABLE = "process_identity_unavailable"
    WORKER_INSTANCE_CONFLICT = "worker_instance_conflict"
    WORKER_LEASE_ACQUISITION_FAILED = "worker_lease_acquisition_failed"
    WORKER_LEASE_RELEASE_FAILED = "worker_lease_release_failed"


class ConnectorProtocolCode(StrEnum):
    OK = "ok"
    INVALID_REQUEST = "invalid_request"
    INVALID_CONNECTOR = "invalid_connector"
    INVALID_GENERATION = "invalid_generation"
    INVALID_IDENTITY = "invalid_identity"
    STALE_GENERATION = "stale_generation"
    IDENTITY_ALREADY_BOUND = "identity_already_bound"
    REGISTRATION_TIMEOUT = "registration_timeout"
    NOT_REGISTERED = "not_registered"
    INVALID_MESSAGE_TYPE = "invalid_message_type"
    INVALID_STATE = "invalid_state"
    INVALID_ERROR_CODE = "invalid_error_code"
    INVALID_RESPONSE = "invalid_response"
    IPC_UNAVAILABLE = "ipc_unavailable"
    INTERNAL_ERROR = "internal_error"


MESSAGE_TYPES = frozenset(item.value for item in ConnectorMessageType)
REPORTED_STATES = frozenset(item.value for item in ConnectorReportedState)
FAILURE_CODES = frozenset(item.value for item in ConnectorFailureCode)
PROTOCOL_CODES = frozenset(item.value for item in ConnectorProtocolCode)

_ENVELOPE_KEYS = frozenset(
    {
        "connector_id",
        "worker_generation",
        "process_id",
        "process_started_at",
        "message_type",
        "payload",
    }
)
_MAX_WAIT_SECONDS = 30.0
_DEFAULT_REQUEST_TIMEOUT_SECONDS = 2.0
_DEFAULT_REGISTRATION_REQUEST_TIMEOUT_SECONDS = 7.0
_DEFAULT_WAIT_TIMEOUT_GRACE_SECONDS = 2.0


class ConnectorControlRejected(RuntimeError):
    """A request was rejected with a fixed protocol code."""

    def __init__(self, code: str):
        if code not in PROTOCOL_CODES:
            code = ConnectorProtocolCode.INTERNAL_ERROR.value
        self.code = code
        super().__init__(code)


class ConnectorControlUnavailable(RuntimeError):
    """The per-worker control transport cannot be used."""

    def __init__(
        self,
        message: str = "Connector control transport is unavailable",
        *,
        transport_code: str | None = None,
        winerror: int | None = None,
    ) -> None:
        self.transport_code = (
            transport_code
            if isinstance(transport_code, str)
            and 0 < len(transport_code) <= 64
            and all(
                character.isalnum() or character == "_"
                for character in transport_code
            )
            else None
        )
        self.winerror = (
            winerror
            if isinstance(winerror, int) and not isinstance(winerror, bool)
            else None
        )
        super().__init__(message)


@dataclass(frozen=True, slots=True, repr=False)
class ConnectorExpectedIdentity:
    connector_id: UUID
    worker_generation: UUID
    process_id: int
    process_started_at: datetime

    def __post_init__(self) -> None:
        if not isinstance(self.connector_id, UUID):
            raise ValueError("connector_id must be a UUID")
        if not isinstance(self.worker_generation, UUID):
            raise ValueError("worker_generation must be a UUID")
        if (
            isinstance(self.process_id, bool)
            or not isinstance(self.process_id, int)
            or self.process_id <= 0
        ):
            raise ValueError("process_id must be a positive integer")
        if (
            not isinstance(self.process_started_at, datetime)
            or self.process_started_at.tzinfo is None
        ):
            raise ValueError("process_started_at must be timezone-aware")

    def __repr__(self) -> str:
        return (
            "ConnectorExpectedIdentity("
            f"connector_id={self.connector_id}, "
            f"worker_generation={self.worker_generation}, "
            f"process_id={self.process_id})"
        )


def _accepted(result: dict[str, Any] | None = None) -> dict[str, Any]:
    return {
        "ok": True,
        "code": ConnectorProtocolCode.OK.value,
        "result": result or {},
    }


def _rejected(code: ConnectorProtocolCode) -> dict[str, Any]:
    return {
        "ok": False,
        "code": code.value,
        "result": None,
    }


def _parse_timestamp(value: object) -> datetime | None:
    if not isinstance(value, str) or not value or len(value) > 80:
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return None
    return parsed.astimezone(UTC)


class ConnectorControlState:
    """Thread-safe server state for one Worker generation and one Pipe."""

    def __init__(
        self,
        expected: ConnectorExpectedIdentity,
        *,
        identity_matcher: Callable[[int, datetime], bool | None] = (
            process_identity_matches
        ),
    ) -> None:
        if not isinstance(expected, ConnectorExpectedIdentity):
            raise TypeError("expected must be ConnectorExpectedIdentity")
        self._initialize(
            expected=expected,
            connector_id=expected.connector_id,
            worker_generation=expected.worker_generation,
            registration_timeout_seconds=None,
            identity_matcher=identity_matcher,
        )

    @classmethod
    def pending(
        cls,
        connector_id: UUID,
        worker_generation: UUID,
        *,
        registration_timeout_seconds: float = 5.0,
        identity_matcher: Callable[[int, datetime], bool | None] = (
            process_identity_matches
        ),
    ) -> "ConnectorControlState":
        if not isinstance(connector_id, UUID):
            raise ValueError("connector_id must be a UUID")
        if not isinstance(worker_generation, UUID):
            raise ValueError("worker_generation must be a UUID")
        if (
            isinstance(registration_timeout_seconds, bool)
            or not isinstance(registration_timeout_seconds, (int, float))
            or not math.isfinite(float(registration_timeout_seconds))
            or not 0 < float(registration_timeout_seconds) <= _MAX_WAIT_SECONDS
        ):
            raise ValueError("registration_timeout_seconds must be positive")
        state = cls.__new__(cls)
        state._initialize(
            expected=None,
            connector_id=connector_id,
            worker_generation=worker_generation,
            registration_timeout_seconds=float(
                registration_timeout_seconds
            ),
            identity_matcher=identity_matcher,
        )
        return state

    def _initialize(
        self,
        *,
        expected: ConnectorExpectedIdentity | None,
        connector_id: UUID,
        worker_generation: UUID,
        registration_timeout_seconds: float | None,
        identity_matcher: Callable[[int, datetime], bool | None],
    ) -> None:
        if not callable(identity_matcher):
            raise ValueError("identity_matcher must be callable")
        self._expected = expected
        self._pending_connector_id = connector_id
        self._pending_worker_generation = worker_generation
        self._registration_timeout_seconds = registration_timeout_seconds
        self._identity_matcher = identity_matcher
        self._lock = threading.RLock()
        self._condition = threading.Condition(self._lock)
        self._identity_bound = expected is not None
        self._registered = False
        self._reported_state: str | None = None
        self._failure_code: str | None = None
        self._stop_requested = False
        self._closed = False
        self._revision = 0
        self._waiting_registrations = 0

    @property
    def expected(self) -> ConnectorExpectedIdentity | None:
        with self._lock:
            return self._expected

    @property
    def identity_bound(self) -> bool:
        with self._lock:
            return self._identity_bound

    @property
    def registration_timeout_seconds(self) -> float | None:
        return self._registration_timeout_seconds

    @property
    def revision(self) -> int:
        with self._lock:
            return self._revision

    @property
    def registration_waiters(self) -> int:
        with self._lock:
            return self._waiting_registrations

    @property
    def registered(self) -> bool:
        with self._lock:
            return self._registered

    @property
    def reported_state(self) -> str | None:
        with self._lock:
            return self._reported_state

    @property
    def failure_code(self) -> str | None:
        with self._lock:
            return self._failure_code

    @property
    def stop_requested(self) -> bool:
        with self._lock:
            return self._stop_requested

    @property
    def closed(self) -> bool:
        with self._lock:
            return self._closed

    def _changed_locked(self) -> None:
        self._revision += 1
        self._condition.notify_all()

    def request_stop(self) -> None:
        with self._condition:
            if not self._stop_requested and not self._closed:
                self._stop_requested = True
                self._changed_locked()

    def close(self) -> None:
        with self._condition:
            if not self._closed:
                self._closed = True
                self._changed_locked()

    def bind_identity(self, expected: ConnectorExpectedIdentity) -> None:
        if not isinstance(expected, ConnectorExpectedIdentity):
            raise TypeError("expected must be ConnectorExpectedIdentity")
        with self._condition:
            if self._closed:
                raise ConnectorControlRejected(
                    ConnectorProtocolCode.IPC_UNAVAILABLE.value
                )
            if self._identity_bound:
                raise ConnectorControlRejected(
                    ConnectorProtocolCode.IDENTITY_ALREADY_BOUND.value
                )
            if expected.connector_id != self._pending_connector_id:
                raise ConnectorControlRejected(
                    ConnectorProtocolCode.INVALID_CONNECTOR.value
                )
            if expected.worker_generation != self._pending_worker_generation:
                raise ConnectorControlRejected(
                    ConnectorProtocolCode.STALE_GENERATION.value
                )
            self._expected = expected
            self._identity_bound = True
            self._changed_locked()

    def wait_for_change(
        self,
        after_revision: int,
        *,
        timeout: float,
    ) -> tuple[int, dict[str, Any]]:
        if (
            isinstance(after_revision, bool)
            or not isinstance(after_revision, int)
            or after_revision < 0
        ):
            raise ValueError("after_revision must be a non-negative integer")
        if (
            isinstance(timeout, bool)
            or not isinstance(timeout, (int, float))
            or not math.isfinite(float(timeout))
            or not 0 < float(timeout) <= _MAX_WAIT_SECONDS
        ):
            raise ValueError("timeout must be positive")
        with self._condition:
            deadline = time.monotonic() + float(timeout)
            while self._revision == after_revision and not self._closed:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                self._condition.wait(remaining)
            return self._revision, self._snapshot_locked()

    def _snapshot_locked(self) -> dict[str, Any]:
        return {
            "registered": self._registered,
            "reported_state": self._reported_state,
            "failure_code": self._failure_code,
            "stop_requested": self._stop_requested,
        }

    def handle_message(
        self,
        message: object,
        client_pid: int,
    ) -> dict[str, Any]:
        try:
            return self._handle_message(message, client_pid)
        except Exception:
            return _rejected(ConnectorProtocolCode.INTERNAL_ERROR)

    def _handle_message(
        self,
        message: object,
        client_pid: int,
    ) -> dict[str, Any]:
        if (
            isinstance(client_pid, bool)
            or not isinstance(client_pid, int)
            or client_pid <= 0
        ):
            return _rejected(ConnectorProtocolCode.INVALID_IDENTITY)
        if type(message) is not dict or set(message) != _ENVELOPE_KEYS:
            return _rejected(ConnectorProtocolCode.INVALID_REQUEST)

        connector_value = message["connector_id"]
        generation_value = message["worker_generation"]
        message_type = message["message_type"]
        payload = message["payload"]
        process_id = message["process_id"]
        started_at = _parse_timestamp(message["process_started_at"])

        if not isinstance(connector_value, str):
            return _rejected(ConnectorProtocolCode.INVALID_CONNECTOR)
        try:
            connector_id = UUID(connector_value)
        except (ValueError, AttributeError):
            return _rejected(ConnectorProtocolCode.INVALID_CONNECTOR)

        if not isinstance(generation_value, str):
            return _rejected(ConnectorProtocolCode.INVALID_GENERATION)
        try:
            worker_generation = UUID(generation_value)
        except (ValueError, AttributeError):
            return _rejected(ConnectorProtocolCode.INVALID_GENERATION)

        if connector_id != self._pending_connector_id:
            return _rejected(ConnectorProtocolCode.INVALID_CONNECTOR)
        if worker_generation != self._pending_worker_generation:
            return _rejected(ConnectorProtocolCode.STALE_GENERATION)
        if (
            not isinstance(message_type, str)
            or message_type not in MESSAGE_TYPES
        ):
            return _rejected(ConnectorProtocolCode.INVALID_MESSAGE_TYPE)
        if type(payload) is not dict:
            return _rejected(ConnectorProtocolCode.INVALID_REQUEST)
        if (
            isinstance(process_id, bool)
            or not isinstance(process_id, int)
            or process_id <= 0
            or started_at is None
        ):
            return _rejected(ConnectorProtocolCode.INVALID_IDENTITY)

        if message_type == ConnectorMessageType.REGISTER.value:
            if payload:
                return _rejected(ConnectorProtocolCode.INVALID_REQUEST)
            with self._condition:
                if self._closed:
                    return _rejected(ConnectorProtocolCode.IPC_UNAVAILABLE)
                if not self._identity_bound:
                    timeout = self._registration_timeout_seconds
                    if timeout is None:
                        return _rejected(
                            ConnectorProtocolCode.INVALID_IDENTITY
                        )
                    self._waiting_registrations += 1
                    self._changed_locked()
                    try:
                        deadline = time.monotonic() + timeout
                        while (
                            not self._identity_bound
                            and not self._closed
                        ):
                            remaining = deadline - time.monotonic()
                            if remaining <= 0:
                                break
                            self._condition.wait(remaining)
                    finally:
                        self._waiting_registrations -= 1
                        self._changed_locked()
                if self._closed:
                    return _rejected(ConnectorProtocolCode.IPC_UNAVAILABLE)
                if not self._identity_bound:
                    return _rejected(
                        ConnectorProtocolCode.REGISTRATION_TIMEOUT
                    )
                expected = self._expected
                if expected is None:
                    return _rejected(
                        ConnectorProtocolCode.INVALID_IDENTITY
                    )
        else:
            with self._lock:
                if self._closed:
                    return _rejected(ConnectorProtocolCode.IPC_UNAVAILABLE)
                if not self._identity_bound or self._expected is None:
                    return _rejected(ConnectorProtocolCode.NOT_REGISTERED)
                expected = self._expected

        if (
            process_id != client_pid
            or process_id != expected.process_id
            or started_at != expected.process_started_at.astimezone(UTC)
        ):
            return _rejected(ConnectorProtocolCode.INVALID_IDENTITY)
        try:
            actual_identity = self._identity_matcher(
                client_pid,
                expected.process_started_at,
            )
        except Exception:
            return _rejected(ConnectorProtocolCode.INVALID_IDENTITY)
        if actual_identity is not True:
            return _rejected(ConnectorProtocolCode.INVALID_IDENTITY)

        if message_type == ConnectorMessageType.REGISTER.value:
            with self._condition:
                if self._closed:
                    return _rejected(ConnectorProtocolCode.IPC_UNAVAILABLE)
                if not self._registered:
                    self._registered = True
                    self._changed_locked()
            return _accepted()

        with self._lock:
            if self._closed:
                return _rejected(ConnectorProtocolCode.IPC_UNAVAILABLE)
            if not self._registered:
                return _rejected(ConnectorProtocolCode.NOT_REGISTERED)

        if message_type == ConnectorMessageType.REPORT_STATE.value:
            if set(payload) != {"state"}:
                return _rejected(ConnectorProtocolCode.INVALID_REQUEST)
            state = payload["state"]
            if (
                not isinstance(state, str)
                or state not in REPORTED_STATES
            ):
                return _rejected(ConnectorProtocolCode.INVALID_STATE)
            with self._condition:
                if self._closed:
                    return _rejected(
                        ConnectorProtocolCode.IPC_UNAVAILABLE
                    )
                if not self._registered:
                    return _rejected(ConnectorProtocolCode.NOT_REGISTERED)
                self._reported_state = state
                self._changed_locked()
            return _accepted()

        if message_type == ConnectorMessageType.REPORT_FAILURE.value:
            if set(payload) != {"error_code"}:
                return _rejected(ConnectorProtocolCode.INVALID_REQUEST)
            error_code = payload["error_code"]
            if (
                not isinstance(error_code, str)
                or error_code not in FAILURE_CODES
            ):
                return _rejected(ConnectorProtocolCode.INVALID_ERROR_CODE)
            with self._condition:
                if self._closed:
                    return _rejected(
                        ConnectorProtocolCode.IPC_UNAVAILABLE
                    )
                if not self._registered:
                    return _rejected(ConnectorProtocolCode.NOT_REGISTERED)
                self._failure_code = error_code
                self._reported_state = ConnectorReportedState.FAILED.value
                self._changed_locked()
            return _accepted()

        if message_type == ConnectorMessageType.WAIT_FOR_STOP.value:
            if set(payload) != {"timeout_seconds"}:
                return _rejected(ConnectorProtocolCode.INVALID_REQUEST)
            timeout = payload["timeout_seconds"]
            if (
                isinstance(timeout, bool)
                or not isinstance(timeout, (int, float))
                or not math.isfinite(float(timeout))
                or not 0 < float(timeout) <= _MAX_WAIT_SECONDS
            ):
                return _rejected(ConnectorProtocolCode.INVALID_REQUEST)
            with self._condition:
                deadline = time.monotonic() + float(timeout)
                while (
                    not self._stop_requested
                    and not self._closed
                ):
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        break
                    self._condition.wait(remaining)
                if self._closed:
                    return _rejected(
                        ConnectorProtocolCode.IPC_UNAVAILABLE
                    )
                command = (
                    "stop"
                    if self._stop_requested
                    else "none"
                )
            return _accepted({"command": command})

        return _rejected(ConnectorProtocolCode.INVALID_MESSAGE_TYPE)

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return self._snapshot_locked()


class ConnectorControlTransport(Protocol):
    def request(self, message: dict[str, Any]) -> dict[str, Any]: ...


class NamedPipeControlTransport:
    def __init__(
        self,
        pipe_name: str,
        *,
        connect_retries: int = 3,
        connect_backoff: float = 0.05,
        request_timeout_seconds: float = _DEFAULT_REQUEST_TIMEOUT_SECONDS,
        registration_request_timeout_seconds: float = (
            _DEFAULT_REGISTRATION_REQUEST_TIMEOUT_SECONDS
        ),
        wait_timeout_grace_seconds: float = (
            _DEFAULT_WAIT_TIMEOUT_GRACE_SECONDS
        ),
    ) -> None:
        for name, value in (
            ("request_timeout_seconds", request_timeout_seconds),
            (
                "registration_request_timeout_seconds",
                registration_request_timeout_seconds,
            ),
            ("wait_timeout_grace_seconds", wait_timeout_grace_seconds),
        ):
            if (
                isinstance(value, bool)
                or not isinstance(value, (int, float))
                or not math.isfinite(float(value))
                or float(value) <= 0
            ):
                raise ValueError(f"{name} must be positive")
        self.pipe_name = pipe_name
        self.connect_retries = connect_retries
        self.connect_backoff = connect_backoff
        self.request_timeout_seconds = float(request_timeout_seconds)
        self.registration_request_timeout_seconds = float(
            registration_request_timeout_seconds
        )
        self.wait_timeout_grace_seconds = float(wait_timeout_grace_seconds)

    def _request_timeout(self, message: dict[str, Any]) -> float:
        message_type = message.get("message_type")
        if message_type == ConnectorMessageType.REGISTER.value:
            return self.registration_request_timeout_seconds
        if message_type == ConnectorMessageType.WAIT_FOR_STOP.value:
            payload = message.get("payload")
            if isinstance(payload, dict):
                timeout = payload.get("timeout_seconds")
                if (
                    not isinstance(timeout, bool)
                    and isinstance(timeout, (int, float))
                    and math.isfinite(float(timeout))
                    and 0 < float(timeout) <= _MAX_WAIT_SECONDS
                ):
                    return (
                        min(float(timeout), _MAX_WAIT_SECONDS)
                        + self.wait_timeout_grace_seconds
                    )
        return self.request_timeout_seconds

    def request(self, message: dict[str, Any]) -> dict[str, Any]:
        try:
            response = named_pipe_request(
                self.pipe_name,
                message,
                connect_retries=self.connect_retries,
                connect_backoff=self.connect_backoff,
                timeout_seconds=self._request_timeout(message),
            )
        except NamedPipeRequestError as error:
            raise ConnectorControlUnavailable(
                "Connector control pipe is unavailable",
                transport_code=getattr(error, "code", None),
                winerror=getattr(error, "winerror", None),
            ) from None
        if not isinstance(response, dict) or response.get("ok") is not True:
            raise ConnectorControlUnavailable(
                "Connector control pipe rejected the transport request",
                transport_code="response_invalid",
            )
        result = response.get("result")
        if type(result) is not dict:
            raise ConnectorControlUnavailable(
                "Connector control response is invalid",
                transport_code="response_invalid",
            )
        return result


class ConnectorControlClient:
    def __init__(
        self,
        pipe_name: str,
        expected: ConnectorExpectedIdentity,
        *,
        transport: ConnectorControlTransport | None = None,
        connect_retries: int = 3,
        connect_backoff: float = 0.05,
        request_timeout_seconds: float = _DEFAULT_REQUEST_TIMEOUT_SECONDS,
        registration_request_timeout_seconds: float = (
            _DEFAULT_REGISTRATION_REQUEST_TIMEOUT_SECONDS
        ),
        wait_timeout_grace_seconds: float = (
            _DEFAULT_WAIT_TIMEOUT_GRACE_SECONDS
        ),
    ) -> None:
        if not isinstance(expected, ConnectorExpectedIdentity):
            raise TypeError("expected must be ConnectorExpectedIdentity")
        self.expected = expected
        self._transport = transport or NamedPipeControlTransport(
            pipe_name,
            connect_retries=connect_retries,
            connect_backoff=connect_backoff,
            request_timeout_seconds=request_timeout_seconds,
            registration_request_timeout_seconds=(
                registration_request_timeout_seconds
            ),
            wait_timeout_grace_seconds=wait_timeout_grace_seconds,
        )

    def _request(
        self,
        message_type: ConnectorMessageType,
        payload: dict[str, Any],
    ) -> dict[str, Any]:
        expected = self.expected
        message = {
            "connector_id": str(expected.connector_id),
            "worker_generation": str(expected.worker_generation),
            "process_id": expected.process_id,
            "process_started_at": (
                expected.process_started_at.astimezone(UTC).isoformat()
            ),
            "message_type": message_type.value,
            "payload": payload,
        }
        try:
            response = self._transport.request(message)
        except ConnectorControlUnavailable:
            raise
        except NamedPipeRequestError as error:
            raise ConnectorControlUnavailable(
                "Connector control transport failed",
                transport_code=getattr(error, "code", None),
                winerror=getattr(error, "winerror", None),
            ) from None
        except OSError as error:
            raise ConnectorControlUnavailable(
                "Connector control transport failed",
                transport_code="transport_failed",
                winerror=getattr(error, "winerror", None),
            ) from None
        if not isinstance(response, dict):
            raise ConnectorControlUnavailable(
                "Connector control response is invalid",
                transport_code="response_invalid",
            )
        if response.get("ok") is not True:
            code = response.get("code")
            if not isinstance(code, str) or code not in PROTOCOL_CODES:
                code = ConnectorProtocolCode.INTERNAL_ERROR.value
            raise ConnectorControlRejected(code)
        result = response.get("result")
        if result is None:
            return {}
        if type(result) is not dict:
            raise ConnectorControlRejected(
                ConnectorProtocolCode.INVALID_RESPONSE.value
            )
        return result

    def register(self) -> None:
        self._request(ConnectorMessageType.REGISTER, {})

    def report_state(self, state: str) -> None:
        if state not in REPORTED_STATES:
            raise ConnectorControlRejected(
                ConnectorProtocolCode.INVALID_STATE.value
            )
        self._request(
            ConnectorMessageType.REPORT_STATE,
            {"state": state},
        )

    def report_failure(self, error_code: str) -> None:
        if error_code not in FAILURE_CODES:
            raise ConnectorControlRejected(
                ConnectorProtocolCode.INVALID_ERROR_CODE.value
            )
        self._request(
            ConnectorMessageType.REPORT_FAILURE,
            {"error_code": error_code},
        )

    def wait_for_stop(self, *, timeout: float = 1.0) -> str:
        result = self._request(
            ConnectorMessageType.WAIT_FOR_STOP,
            {"timeout_seconds": timeout},
        )
        command = result.get("command")
        if command not in {"none", "stop"}:
            raise ConnectorControlRejected(
                ConnectorProtocolCode.INVALID_RESPONSE.value
            )
        return command


class ConnectorControlServer:
    """One Named Pipe server dedicated to one Connector Worker generation."""

    def __init__(
        self,
        pipe_name: str,
        expected: ConnectorExpectedIdentity,
        *,
        identity_matcher: Callable[[int, datetime], bool | None] = (
            process_identity_matches
        ),
        pipe_factory: Callable[[str], Any] = ConfirmableNamedPipe,
    ) -> None:
        if not isinstance(pipe_name, str) or not pipe_name:
            raise ValueError("pipe_name must be a non-empty string")
        if not callable(pipe_factory):
            raise ValueError("pipe_factory must be callable")
        self._initialize(
            pipe_name=pipe_name,
            state=ConnectorControlState(
                expected,
                identity_matcher=identity_matcher,
            ),
            pipe_factory=pipe_factory,
        )

    @classmethod
    def pending(
        cls,
        pipe_name: str,
        connector_id: UUID,
        worker_generation: UUID,
        *,
        registration_timeout_seconds: float = 5.0,
        identity_matcher: Callable[[int, datetime], bool | None] = (
            process_identity_matches
        ),
        pipe_factory: Callable[[str], Any] = ConfirmableNamedPipe,
    ) -> "ConnectorControlServer":
        server = cls.__new__(cls)
        server._initialize(
            pipe_name=pipe_name,
            state=ConnectorControlState.pending(
                connector_id,
                worker_generation,
                registration_timeout_seconds=(
                    registration_timeout_seconds
                ),
                identity_matcher=identity_matcher,
            ),
            pipe_factory=pipe_factory,
        )
        return server

    def _initialize(
        self,
        *,
        pipe_name: str,
        state: ConnectorControlState,
        pipe_factory: Callable[[str], Any],
    ) -> None:
        if not isinstance(pipe_name, str) or not pipe_name:
            raise ValueError("pipe_name must be a non-empty string")
        if not callable(pipe_factory):
            raise ValueError("pipe_factory must be callable")
        self.pipe_name = pipe_name
        self.state = state
        self._pipe_factory = pipe_factory
        self._pipe: Any | None = None
        self._thread: threading.Thread | None = None
        self._lock = threading.Lock()
        self._close_confirmed = False
        self._closing = False

    def _handle_request(
        self,
        payload: dict[str, Any],
        client_pid: int,
    ) -> dict[str, Any]:
        try:
            return self.state.handle_message(payload, client_pid)
        except Exception:
            return _rejected(ConnectorProtocolCode.INTERNAL_ERROR)

    def start(self) -> None:
        with self._lock:
            if self._closing or self._close_confirmed or self.state.closed:
                raise RuntimeError("connector_control_server_closed")
            if self._thread is not None:
                return
            if self._pipe is not None:
                raise RuntimeError("connector_control_server_start_failed")
            pipe = self._pipe_factory(self.pipe_name)
            self._pipe = pipe
            try:
                thread = threading.Thread(
                    target=pipe.serve_forever,
                    args=(self._handle_request,),
                    name=f"connector-control-{self.pipe_name}",
                    daemon=True,
                )
                self._thread = thread
                thread.start()
            except BaseException:
                self._thread = None
                try:
                    stop = getattr(pipe, "stop", None)
                    if callable(stop):
                        stop()
                except BaseException:
                    pass
                raise

    def wait_ready(self, timeout: float = 5.0) -> bool:
        pipe = self._pipe
        ready = getattr(pipe, "ready", None)
        if ready is None:
            return False
        return bool(ready.wait(timeout))

    def request_stop(self) -> None:
        self.state.request_stop()

    def bind_identity(self, expected: ConnectorExpectedIdentity) -> None:
        self.state.bind_identity(expected)

    def close(self, *, timeout_seconds: float = 2.0) -> bool:
        if (
            isinstance(timeout_seconds, bool)
            or not isinstance(timeout_seconds, (int, float))
            or not math.isfinite(float(timeout_seconds))
            or timeout_seconds <= 0
        ):
            raise ValueError("timeout_seconds must be positive")
        with self._lock:
            if self._close_confirmed:
                return True
            self._closing = True
            pipe = self._pipe
            thread = self._thread
        self.state.close()
        deadline = time.monotonic() + float(timeout_seconds)
        if pipe is None:
            with self._lock:
                self._close_confirmed = True
            return True
        remaining = max(0.0, deadline - time.monotonic())
        stop_and_join = getattr(pipe, "stop_and_join", None)
        try:
            if callable(stop_and_join):
                confirmed = (
                    stop_and_join(
                        timeout_seconds=remaining,
                        listener_thread=thread,
                    )
                    is True
                )
            else:
                pipe.stop()
                confirmed = True
        except Exception:
            confirmed = False
        if thread is not None and thread is threading.current_thread():
            return False
        if thread is not None:
            remaining = max(0.0, deadline - time.monotonic())
            if remaining <= 0:
                return False
            thread.join(remaining)
            confirmed = confirmed and not thread.is_alive()
        if confirmed:
            with self._lock:
                self._close_confirmed = True
        return bool(confirmed)

