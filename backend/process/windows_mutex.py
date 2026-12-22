"""Windows named Handle leases for cooperative single-instance services."""

from __future__ import annotations

import ctypes
import os
import re
import threading
from ctypes import wintypes
from enum import StrEnum
from typing import Any, Protocol
from uuid import UUID


PARENT_LEASE_NAME = "Local\\RemoteAgent.ConnectorSupervisor.Singleton"
_WORKER_PREFIX = "Local\\RemoteAgent.ConnectorWorker."
_LEASE_NAME = re.compile(r"Local\\[A-Za-z0-9._-]{1,190}")
_ERROR_SUCCESS = 0
_ERROR_INVALID_HANDLE = 6
_ERROR_ALREADY_EXISTS = 183


class LeaseScope(StrEnum):
    PARENT = "parent"
    WORKER = "worker"


class LeaseState(StrEnum):
    OPEN = "open"
    CLOSED = "closed"
    CLOSE_FAILED = "close_failed"


class LeaseErrorCode(StrEnum):
    LEASE_ALREADY_EXISTS = "lease_already_exists"
    LEASE_OBJECT_TYPE_CONFLICT = "lease_object_type_conflict"
    LEASE_CREATE_FAILED = "lease_create_failed"
    LEASE_CONFLICT_HANDLE_CLOSE_FAILED = (
        "lease_conflict_handle_close_failed"
    )
    LEASE_CLOSE_FAILED = "lease_close_failed"
    WINDOWS_API_UNSUPPORTED = "windows_api_unsupported"
    LEASE_INVALID_NAME = "lease_invalid_name"


class WindowsNamedLeaseError(RuntimeError):
    def __init__(
        self,
        error_code: LeaseErrorCode,
        *,
        cleanup_confirmed: bool,
        uncertain_lease: "WindowsNamedLease | None" = None,
    ) -> None:
        self.error_code = error_code
        self.cleanup_confirmed = cleanup_confirmed
        self.uncertain_lease = uncertain_lease
        super().__init__(error_code.value)


class _Kernel32Backend(Protocol):
    def create_mutex(
        self,
        name: str,
        *,
        pending_owner: "WindowsNamedLease",
    ) -> int: ...

    def close_handle(self, handle: int) -> bool: ...


class _CtypesKernel32Backend:
    def __init__(
        self,
        kernel32: Any | None = None,
        *,
        set_last_error=None,
        get_last_error=None,
    ) -> None:
        if kernel32 is None:
            if os.name != "nt":
                raise OSError("windows_api_unsupported")
            kernel32 = ctypes.WinDLL(
                "kernel32",
                use_last_error=True,
            )
        if set_last_error is None:
            set_last_error = ctypes.set_last_error
        if get_last_error is None:
            get_last_error = ctypes.get_last_error
        self._kernel32 = kernel32
        self._set_last_error = set_last_error
        self._get_last_error = get_last_error
        kernel32.CreateMutexW.argtypes = [
            ctypes.c_void_p,
            wintypes.BOOL,
            wintypes.LPCWSTR,
        ]
        kernel32.CreateMutexW.restype = wintypes.HANDLE
        kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
        kernel32.CloseHandle.restype = wintypes.BOOL

    def create_mutex(
        self,
        name: str,
        *,
        pending_owner: "WindowsNamedLease",
    ) -> int:
        self._set_last_error(_ERROR_SUCCESS)
        raw_handle = None
        try:
            raw_handle = self._kernel32.CreateMutexW(None, False, name)
            error = int(self._get_last_error())
            if raw_handle not in (None, 0):
                pending_owner._adopt_handle(int(raw_handle))
            return error
        except BaseException as error:
            if raw_handle not in (None, 0):
                closed = False
                try:
                    closed = self.close_handle(int(raw_handle))
                except BaseException:
                    closed = False
                if closed:
                    pending_owner._mark_closed()
                else:
                    pending_owner._mark_close_failed(
                        handle=int(raw_handle),
                        error_code=(
                            LeaseErrorCode
                            .LEASE_CONFLICT_HANDLE_CLOSE_FAILED
                        ),
                    )
                    _attach_uncertain_lease(error, pending_owner)
            raise

    def close_handle(self, handle: int) -> bool:
        return bool(self._kernel32.CloseHandle(wintypes.HANDLE(handle)))


class WindowsNamedLease:
    """A process-lifetime lease backed by a named Mutex object Handle."""

    __slots__ = (
        "_close_backend",
        "_connector_id",
        "_generation",
        "_handle",
        "_last_error_code",
        "_lock",
        "_name",
        "_scope",
        "_state",
    )

    def __init__(
        self,
        *,
        name: str,
        scope: LeaseScope,
        handle: int | None,
        state: LeaseState,
        connector_id: UUID | None = None,
        generation: UUID | None = None,
        last_error_code: LeaseErrorCode | None = None,
        close_backend: _Kernel32Backend | None = None,
    ) -> None:
        self._name = name
        self._scope = scope
        self._handle = handle
        self._state = state
        self._connector_id = connector_id
        self._generation = generation
        self._last_error_code = last_error_code
        self._close_backend = close_backend
        self._lock = threading.Lock()

    @property
    def name(self) -> str:
        return self._name

    @property
    def scope(self) -> LeaseScope:
        return self._scope

    @property
    def connector_id(self) -> UUID | None:
        return self._connector_id

    @property
    def generation(self) -> UUID | None:
        return self._generation

    @property
    def state(self) -> LeaseState:
        with self._lock:
            return self._state

    @property
    def is_open(self) -> bool:
        return self.state is LeaseState.OPEN

    @property
    def handle(self) -> int | None:
        with self._lock:
            return self._handle

    @property
    def last_error_code(self) -> LeaseErrorCode | None:
        with self._lock:
            return self._last_error_code

    def _adopt_handle(self, handle: int) -> None:
        with self._lock:
            if self._state is not LeaseState.OPEN or self._handle is not None:
                raise RuntimeError("lease_handle_already_adopted")
            self._handle = handle

    def _mark_close_failed(
        self,
        *,
        handle: int | None = None,
        error_code: LeaseErrorCode = LeaseErrorCode.LEASE_CLOSE_FAILED,
    ) -> None:
        with self._lock:
            if handle is not None:
                self._handle = handle
            self._state = LeaseState.CLOSE_FAILED
            self._last_error_code = error_code

    def _mark_closed(self) -> None:
        with self._lock:
            self._handle = None
            self._state = LeaseState.CLOSED
            self._last_error_code = None

    def close_checked(self) -> bool:
        """Attempt CloseHandle at most once for the lifetime of this lease."""

        with self._lock:
            if self._state is LeaseState.CLOSED:
                return True
            if self._state is LeaseState.CLOSE_FAILED:
                return False
            if self._handle is None:
                self._state = LeaseState.CLOSE_FAILED
                self._last_error_code = LeaseErrorCode.LEASE_CLOSE_FAILED
                return False
            backend = self._close_backend
            if backend is None:
                try:
                    backend = _CtypesKernel32Backend()
                except OSError:
                    self._state = LeaseState.CLOSE_FAILED
                    self._last_error_code = (
                        LeaseErrorCode.WINDOWS_API_UNSUPPORTED
                    )
                    return False
            handle = self._handle
            try:
                closed = backend.close_handle(handle)
            except BaseException as error:
                self._state = LeaseState.CLOSE_FAILED
                self._last_error_code = LeaseErrorCode.LEASE_CLOSE_FAILED
                if not isinstance(error, Exception):
                    _attach_uncertain_lease(error, self)
                    raise
                closed = False
            if closed:
                self._handle = None
                self._state = LeaseState.CLOSED
                self._last_error_code = None
                return True
            self._state = LeaseState.CLOSE_FAILED
            self._last_error_code = LeaseErrorCode.LEASE_CLOSE_FAILED
            return False


def _attach_uncertain_lease(
    error: BaseException,
    lease: WindowsNamedLease,
) -> None:
    try:
        setattr(error, "uncertain_lease", lease)
    except BaseException:
        pass


def worker_lease_name(connector_id: UUID) -> str:
    if not isinstance(connector_id, UUID):
        raise WindowsNamedLeaseError(
            LeaseErrorCode.LEASE_INVALID_NAME,
            cleanup_confirmed=True,
        )
    name = f"{_WORKER_PREFIX}{connector_id}"
    return _validate_name(name)


def _validate_name(name: str) -> str:
    if (
        not isinstance(name, str)
        or "\x00" in name
        or _LEASE_NAME.fullmatch(name) is None
    ):
        raise WindowsNamedLeaseError(
            LeaseErrorCode.LEASE_INVALID_NAME,
            cleanup_confirmed=True,
        )
    return name


def _acquire_lease(
    *,
    name: str,
    scope: LeaseScope,
    connector_id: UUID | None = None,
    generation: UUID | None = None,
    backend: _Kernel32Backend | None = None,
) -> WindowsNamedLease:
    name = _validate_name(name)
    if backend is None:
        if os.name != "nt":
            raise WindowsNamedLeaseError(
                LeaseErrorCode.WINDOWS_API_UNSUPPORTED,
                cleanup_confirmed=True,
            )
        backend = _CtypesKernel32Backend()

    # Allocate every fallible object before creating a kernel Handle.
    owner = WindowsNamedLease(
        name=name,
        scope=scope,
        handle=None,
        state=LeaseState.OPEN,
        connector_id=connector_id,
        generation=generation,
        close_backend=backend,
    )
    try:
        error = backend.create_mutex(
            name,
            pending_owner=owner,
        )
    except BaseException as create_error:
        if not isinstance(create_error, Exception):
            raise
        if owner.state is LeaseState.CLOSE_FAILED:
            raise WindowsNamedLeaseError(
                LeaseErrorCode.LEASE_CONFLICT_HANDLE_CLOSE_FAILED,
                cleanup_confirmed=False,
                uncertain_lease=owner,
            ) from None
        if owner.state is LeaseState.CLOSED:
            raise
        raise WindowsNamedLeaseError(
            LeaseErrorCode.LEASE_CREATE_FAILED,
            cleanup_confirmed=True,
        ) from None

    if owner.handle is None:
        error_code = (
            LeaseErrorCode.LEASE_OBJECT_TYPE_CONFLICT
            if error == _ERROR_INVALID_HANDLE
            else LeaseErrorCode.LEASE_CREATE_FAILED
        )
        raise WindowsNamedLeaseError(
            error_code,
            cleanup_confirmed=True,
        )

    if error == _ERROR_ALREADY_EXISTS:
        if owner.close_checked():
            raise WindowsNamedLeaseError(
                LeaseErrorCode.LEASE_ALREADY_EXISTS,
                cleanup_confirmed=True,
            )
        owner._mark_close_failed(
            error_code=LeaseErrorCode.LEASE_CONFLICT_HANDLE_CLOSE_FAILED,
        )
        raise WindowsNamedLeaseError(
            LeaseErrorCode.LEASE_CONFLICT_HANDLE_CLOSE_FAILED,
            cleanup_confirmed=False,
            uncertain_lease=owner,
        )

    if error != _ERROR_SUCCESS:
        if owner.close_checked():
            raise WindowsNamedLeaseError(
                LeaseErrorCode.LEASE_CREATE_FAILED,
                cleanup_confirmed=True,
            )
        owner._mark_close_failed(
            error_code=LeaseErrorCode.LEASE_CONFLICT_HANDLE_CLOSE_FAILED,
        )
        raise WindowsNamedLeaseError(
            LeaseErrorCode.LEASE_CONFLICT_HANDLE_CLOSE_FAILED,
            cleanup_confirmed=False,
            uncertain_lease=owner,
        )

    return owner


def acquire_parent_lease(
    *,
    backend: _Kernel32Backend | None = None,
) -> WindowsNamedLease:
    return _acquire_lease(
        name=PARENT_LEASE_NAME,
        scope=LeaseScope.PARENT,
        backend=backend,
    )


def acquire_worker_lease(
    *,
    connector_id: UUID,
    worker_generation: UUID,
    backend: _Kernel32Backend | None = None,
) -> WindowsNamedLease:
    if not isinstance(worker_generation, UUID):
        raise ValueError("worker_generation must be a UUID")
    return _acquire_lease(
        name=worker_lease_name(connector_id),
        scope=LeaseScope.WORKER,
        connector_id=connector_id,
        generation=worker_generation,
        backend=backend,
    )


__all__ = [
    "LeaseErrorCode",
    "LeaseScope",
    "LeaseState",
    "PARENT_LEASE_NAME",
    "WindowsNamedLease",
    "WindowsNamedLeaseError",
    "acquire_parent_lease",
    "acquire_worker_lease",
    "worker_lease_name",
]
