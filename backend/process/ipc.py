"""Restricted local Named Pipe IPC between Workers and the process Supervisor."""

from __future__ import annotations

import ctypes
import base64
import json
import math
import os
import threading
import time
from dataclasses import dataclass
from ctypes import wintypes
from typing import Any, Callable


class SupervisorUnavailable(RuntimeError):
    pass


class SupervisorNotReady(SupervisorUnavailable):
    pass


class ExecutionLost(RuntimeError):
    """The Supervisor confirmed this execution no longer has a live Job."""


class WriteGateClosed(RuntimeError):
    """The authoritative Supervisor write gate denied a process launch."""


class StdinBackpressure(SupervisorUnavailable):
    """The Supervisor stdin queue is full; retry or stop the task."""


class OutputOverflowError(SupervisorUnavailable):
    """The Supervisor terminated the Job because output exceeded its quota."""


class NamedPipeRequestError(RuntimeError):
    """Generic Named Pipe transport failure without request content."""

    def __init__(
        self,
        message: str,
        *,
        code: str = "transport_error",
        winerror: int | None = None,
    ) -> None:
        self.code = code if isinstance(code, str) and code else "transport_error"
        self.winerror = (
            winerror
            if isinstance(winerror, int) and not isinstance(winerror, bool)
            else None
        )
        super().__init__(message)


ERROR_FILE_NOT_FOUND = 2
ERROR_PIPE_BUSY = 231
ERROR_TIMEOUT = 1460
FILE_FLAG_OVERLAPPED = 0x40000000
ERROR_IO_PENDING = 997
ERROR_OPERATION_ABORTED = 995
ERROR_NOT_FOUND = 1168
ERROR_BROKEN_PIPE = 109
ERROR_NO_DATA = 232
ERROR_PIPE_NOT_CONNECTED = 233
WAIT_OBJECT_0 = 0
WAIT_TIMEOUT = 258
_CLIENT_CANCEL_CONFIRM_TIMEOUT_SECONDS = 1.0
_TRANSIENT_CONNECT_ERRORS = frozenset(
    {
        ERROR_FILE_NOT_FOUND,
        ERROR_PIPE_BUSY,
    }
)


def _open_named_pipe(
    kernel32,
    name: str,
    *,
    retries: int = 3,
    backoff: float = 0.05,
    deadline: float | None = None,
    overlapped: bool = False,
):
    """Open a named pipe with bounded retries on transient busy/not-found.

    ``WaitNamedPipeW`` returns ERROR_FILE_NOT_FOUND immediately when no pipe
    instance exists for the name.  ``CreateFileW`` can return ERROR_PIPE_BUSY
    when two clients race for the listener's current pending instance.  The
    server re-creates instances one at a time, so bounded retries absorb both
    short windows without masking permanent errors or exceeding the deadline.
    """
    for attempt in range(retries + 1):
        wait_ms = 1500
        if deadline is not None:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None, ERROR_TIMEOUT
            wait_ms = max(1, min(1500, math.ceil(remaining * 1000)))
        if kernel32.WaitNamedPipeW(name, wait_ms):
            flags = FILE_FLAG_OVERLAPPED if overlapped else 0
            handle = kernel32.CreateFileW(
                name,
                0xC0000000,
                0,
                None,
                3,
                flags,
                None,
            )
            if handle != ctypes.c_void_p(-1).value:
                return handle, 0
            error = kernel32.GetLastError()
        else:
            error = kernel32.GetLastError()
        if error in _TRANSIENT_CONNECT_ERRORS and attempt < retries:
            if deadline is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return None, ERROR_TIMEOUT
                time.sleep(min(backoff, remaining))
            else:
                time.sleep(backoff)
            continue
        return None, error
    return None, 0


def _token_user_sid(token) -> str:
    advapi32 = ctypes.WinDLL("advapi32", use_last_error=True)
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    needed = wintypes.DWORD()
    advapi32.GetTokenInformation.argtypes = [
        ctypes.c_void_p, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD, ctypes.POINTER(wintypes.DWORD)
    ]
    advapi32.GetTokenInformation.restype = wintypes.BOOL
    advapi32.GetTokenInformation(token, 1, None, 0, ctypes.byref(needed))
    token_user = ctypes.create_string_buffer(needed.value)
    if not advapi32.GetTokenInformation(token, 1, token_user, needed, ctypes.byref(needed)):
        raise ctypes.WinError(ctypes.get_last_error())
    sid = ctypes.cast(token_user, ctypes.POINTER(ctypes.c_void_p)).contents.value
    sid_text = wintypes.LPWSTR()
    advapi32.ConvertSidToStringSidW.argtypes = [ctypes.c_void_p, ctypes.POINTER(wintypes.LPWSTR)]
    advapi32.ConvertSidToStringSidW.restype = wintypes.BOOL
    if not advapi32.ConvertSidToStringSidW(sid, ctypes.byref(sid_text)):
        raise ctypes.WinError(ctypes.get_last_error())
    try:
        return ctypes.wstring_at(sid_text)
    finally:
        kernel32.LocalFree(sid_text)


def current_user_sid() -> str:
    """Return the current process token's user SID in SDDL form."""
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    advapi32 = ctypes.WinDLL("advapi32", use_last_error=True)
    token = ctypes.c_void_p()
    kernel32.GetCurrentProcess.restype = ctypes.c_void_p
    advapi32.OpenProcessToken.argtypes = [ctypes.c_void_p, wintypes.DWORD, ctypes.POINTER(ctypes.c_void_p)]
    advapi32.OpenProcessToken.restype = wintypes.BOOL
    if not advapi32.OpenProcessToken(kernel32.GetCurrentProcess(), 0x0008, ctypes.byref(token)):
        raise ctypes.WinError(ctypes.get_last_error())
    try:
        return _token_user_sid(token)
    finally:
        kernel32.CloseHandle(token)


def client_process_matches_session(client_pid: int) -> bool:
    """Allow local IPC clients only from the same Windows user and logon Session."""
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    advapi32 = ctypes.WinDLL("advapi32", use_last_error=True)
    kernel32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    kernel32.OpenProcess.restype = ctypes.c_void_p
    kernel32.ProcessIdToSessionId.argtypes = [wintypes.DWORD, ctypes.POINTER(wintypes.DWORD)]
    kernel32.ProcessIdToSessionId.restype = wintypes.BOOL
    advapi32.OpenProcessToken.argtypes = [ctypes.c_void_p, wintypes.DWORD, ctypes.POINTER(ctypes.c_void_p)]
    advapi32.OpenProcessToken.restype = wintypes.BOOL
    process = kernel32.OpenProcess(0x1000, False, client_pid)
    if not process:
        return False
    token = ctypes.c_void_p()
    try:
        if not advapi32.OpenProcessToken(process, 0x0008, ctypes.byref(token)):
            return False
        try:
            if _token_user_sid(token) != current_user_sid():
                return False
        finally:
            kernel32.CloseHandle(token)
        client_session, server_session = wintypes.DWORD(), wintypes.DWORD()
        if not kernel32.ProcessIdToSessionId(client_pid, ctypes.byref(client_session)):
            return False
        if not kernel32.ProcessIdToSessionId(kernel32.GetCurrentProcessId(), ctypes.byref(server_session)):
            return False
        return client_session.value == server_session.value
    finally:
        kernel32.CloseHandle(process)


class NamedPipe:
    PIPE_ACCESS_DUPLEX = 0x00000003
    FILE_FLAG_FIRST_PIPE_INSTANCE = 0x00080000
    PIPE_TYPE_MESSAGE = 0x00000004
    PIPE_READMODE_MESSAGE = 0x00000002
    PIPE_WAIT = 0x00000000
    PIPE_REJECT_REMOTE_CLIENTS = 0x00000008
    PIPE_UNLIMITED_INSTANCES = 255
    ERROR_PIPE_CONNECTED = 535
    ERROR_MORE_DATA = 234
    ERROR_PIPE_CONNECTED_STATUS = 0x00000000
    MAX_MESSAGE_BYTES = 1_048_576

    def __init__(self, name: str):
        if os.name != "nt":
            raise OSError("RemoteAgent Named Pipe IPC is Windows-only")
        self.name = name
        self.path = rf"\\.\pipe\{name}"
        self.kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        self.advapi32 = ctypes.WinDLL("advapi32", use_last_error=True)
        self._stopping = threading.Event()
        self._listen_handle = None
        self._first_instance = True
        self.ready = threading.Event()
        self._configure_apis()

    def _configure_apis(self) -> None:
        self.advapi32.ConvertStringSecurityDescriptorToSecurityDescriptorW.argtypes = [
            wintypes.LPCWSTR,
            wintypes.DWORD,
            ctypes.POINTER(ctypes.c_void_p),
            ctypes.POINTER(wintypes.DWORD),
        ]
        self.advapi32.ConvertStringSecurityDescriptorToSecurityDescriptorW.restype = wintypes.BOOL
        self.kernel32.CreateNamedPipeW.argtypes = [
            wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, wintypes.DWORD,
            wintypes.DWORD, wintypes.DWORD, wintypes.DWORD, ctypes.c_void_p,
        ]
        self.kernel32.CreateNamedPipeW.restype = ctypes.c_void_p
        self.kernel32.ConnectNamedPipe.argtypes = [ctypes.c_void_p, ctypes.c_void_p]
        self.kernel32.ConnectNamedPipe.restype = wintypes.BOOL
        self.kernel32.GetNamedPipeClientProcessId.argtypes = [ctypes.c_void_p, ctypes.POINTER(wintypes.ULONG)]
        self.kernel32.GetNamedPipeClientProcessId.restype = wintypes.BOOL
        self.kernel32.ReadFile.argtypes = [
            ctypes.c_void_p, ctypes.c_void_p, wintypes.DWORD,
            ctypes.POINTER(wintypes.DWORD), ctypes.c_void_p,
        ]
        self.kernel32.ReadFile.restype = wintypes.BOOL
        self.kernel32.WriteFile.argtypes = [
            ctypes.c_void_p, ctypes.c_void_p, wintypes.DWORD,
            ctypes.POINTER(wintypes.DWORD), ctypes.c_void_p,
        ]
        self.kernel32.WriteFile.restype = wintypes.BOOL
        self.kernel32.DisconnectNamedPipe.argtypes = [ctypes.c_void_p]
        self.kernel32.CloseHandle.argtypes = [ctypes.c_void_p]
        self.kernel32.CancelIoEx.argtypes = [ctypes.c_void_p, ctypes.c_void_p]
        self.kernel32.LocalFree.argtypes = [ctypes.c_void_p]

    def serve_forever(self, handler: Callable[[dict[str, Any], int], dict[str, Any]]) -> None:
        while not self._stopping.is_set():
            security_descriptor = ctypes.c_void_p()
            # The system ACL is broad enough to establish the local pipe; the
            # server rejects clients outside its user/session before reading.
            sddl = "D:P(A;;GA;;;WD)"
            if not self.advapi32.ConvertStringSecurityDescriptorToSecurityDescriptorW(
                sddl, 1, ctypes.byref(security_descriptor), None
            ):
                raise ctypes.WinError(ctypes.get_last_error())
            class SecurityAttributes(ctypes.Structure):
                _fields_ = [
                    ("length", wintypes.DWORD),
                    ("security_descriptor", ctypes.c_void_p),
                    ("inherit_handle", wintypes.BOOL),
                ]

            security = SecurityAttributes(ctypes.sizeof(SecurityAttributes), security_descriptor, False)
            flags = self.PIPE_ACCESS_DUPLEX
            if self._first_instance:
                flags |= self.FILE_FLAG_FIRST_PIPE_INSTANCE
            try:
                handle = self.kernel32.CreateNamedPipeW(
                    self.path,
                    flags,
                    self.PIPE_TYPE_MESSAGE
                    | self.PIPE_READMODE_MESSAGE
                    | self.PIPE_WAIT
                    | self.PIPE_REJECT_REMOTE_CLIENTS,
                    self.PIPE_UNLIMITED_INSTANCES,
                    65536,
                    65536,
                    1000,
                    ctypes.byref(security),
                )
                create_error = ctypes.get_last_error() if handle == ctypes.c_void_p(-1).value else 0
            finally:
                self.kernel32.LocalFree(security_descriptor)
            if handle == ctypes.c_void_p(-1).value:
                raise ctypes.WinError(create_error)
            self.ready.set()
            self._first_instance = False
            self._listen_handle = handle
            connected = self.kernel32.ConnectNamedPipe(handle, None)
            error = ctypes.get_last_error()
            if not connected and error != self.ERROR_PIPE_CONNECTED:
                self.kernel32.CloseHandle(handle)
                self._listen_handle = None
                if self._stopping.is_set():
                    return
                raise ctypes.WinError(error)
            threading.Thread(
                target=self._serve_connection,
                args=(handle, handler),
                name="remote-agent-pipe-client",
                daemon=True,
            ).start()
            self._listen_handle = None

    def _serve_connection(self, handle, handler) -> None:
        response_written = False
        try:
            client_pid = wintypes.ULONG()
            if not self.kernel32.GetNamedPipeClientProcessId(handle, ctypes.byref(client_pid)):
                raise ctypes.WinError(ctypes.get_last_error())
            if not client_process_matches_session(int(client_pid.value)):
                raise PermissionError("Named Pipe client is outside the Supervisor user/session")
            payload = json.loads(self._read_message(handle).decode("utf-8"))
            if not isinstance(payload, dict):
                raise ValueError("IPC request must be a JSON object")
            try:
                response = {"ok": True, "result": handler(payload, int(client_pid.value))}
            except Exception as exc:
                response = {"ok": False, "error": type(exc).__name__, "detail": str(exc)[:500]}
            self._write_message(handle, json.dumps(response, separators=(",", ":")).encode("utf-8"))
            response_written = True
        except Exception:
            # The peer may disconnect at any point; never log request content here.
            pass
        finally:
            # A one-shot response must remain readable after the server closes.
            # DisconnectNamedPipe can discard an unread message; CloseHandle
            # disconnects the instance while allowing the client to drain it.
            if not response_written:
                self.kernel32.DisconnectNamedPipe(handle)
            self.kernel32.CloseHandle(handle)

    def _read_message(self, handle) -> bytes:
        chunks = []
        total = 0
        while True:
            buffer = ctypes.create_string_buffer(65536)
            read = wintypes.DWORD()
            ok = self.kernel32.ReadFile(handle, buffer, len(buffer), ctypes.byref(read), None)
            if not ok and ctypes.get_last_error() != self.ERROR_MORE_DATA:
                raise ctypes.WinError(ctypes.get_last_error())
            total += read.value
            if total > self.MAX_MESSAGE_BYTES:
                raise ValueError("IPC request exceeds the message limit")
            chunks.append(buffer.raw[: read.value])
            if ok:
                return b"".join(chunks)

    def _write_message(self, handle, data: bytes) -> None:
        if len(data) > self.MAX_MESSAGE_BYTES:
            raise ValueError("IPC response exceeds the message limit")
        buffer = ctypes.create_string_buffer(data)
        written = wintypes.DWORD()
        if not self.kernel32.WriteFile(handle, buffer, len(data), ctypes.byref(written), None):
            raise ctypes.WinError(ctypes.get_last_error())
        if written.value != len(data):
            raise OSError("Named Pipe wrote an incomplete response")

    def stop(self) -> None:
        self._stopping.set()
        if self._listen_handle:
            self.kernel32.CancelIoEx(self._listen_handle, None)


class _ConfirmableOverlapped(ctypes.Structure):
    _fields_ = [
        ("internal", ctypes.c_size_t),
        ("internal_high", ctypes.c_size_t),
        ("offset", wintypes.DWORD),
        ("offset_high", wintypes.DWORD),
        ("event", wintypes.HANDLE),
    ]


@dataclass
class _ConfirmableConnection:
    handle: int
    thread: threading.Thread | None = None
    close_failed: bool = False


@dataclass
class _UnresolvedOverlappedOperation:
    handle: int
    buffer: Any | None
    overlapped: _ConfirmableOverlapped
    event_handle: int
    wait_result: int | None = None
    win32_error: int | None = None


class _PipeStopped(Exception):
    pass


class _PipeCancellationUnconfirmed(Exception):
    def __init__(
        self,
        *,
        wait_result: int | None = None,
        win32_error: int | None = None,
    ):
        self.wait_result = wait_result
        self.win32_error = win32_error
        super().__init__("Named Pipe cancellation could not be confirmed")


class _PipeWaitFailure(OSError):
    def __init__(self, *, result: int, win32_error: int):
        self.result = result
        self.win32_error = win32_error
        super().__init__(win32_error, "Named Pipe wait failed")


class ConfirmableNamedPipe:
    """Overlapped Named Pipe whose listener and handlers can be confirmed stopped."""

    PIPE_ACCESS_DUPLEX = 0x00000003
    FILE_FLAG_FIRST_PIPE_INSTANCE = 0x00080000
    FILE_FLAG_OVERLAPPED = 0x40000000
    PIPE_TYPE_MESSAGE = 0x00000004
    PIPE_READMODE_MESSAGE = 0x00000002
    PIPE_WAIT = 0x00000000
    PIPE_REJECT_REMOTE_CLIENTS = 0x00000008
    PIPE_UNLIMITED_INSTANCES = 255
    ERROR_BROKEN_PIPE = 109
    ERROR_MORE_DATA = 234
    ERROR_NO_DATA = 232
    ERROR_PIPE_NOT_CONNECTED = 233
    ERROR_PIPE_CONNECTED = 535
    ERROR_IO_PENDING = 997
    ERROR_OPERATION_ABORTED = 995
    ERROR_NOT_FOUND = 1168
    WAIT_OBJECT_0 = 0
    WAIT_OBJECT_0_PLUS_ONE = 1
    WAIT_FAILED = 0xFFFFFFFF
    INFINITE = 0xFFFFFFFF
    ERROR_IO_INCOMPLETE = 996
    MAX_MESSAGE_BYTES = 1_048_576
    _CONFIRMED_OVERLAPPED_ERRORS = frozenset(
        {
            ERROR_OPERATION_ABORTED,
            ERROR_MORE_DATA,
            ERROR_BROKEN_PIPE,
            ERROR_NO_DATA,
            ERROR_PIPE_NOT_CONNECTED,
        }
    )

    def __init__(
        self,
        name: str,
        *,
        before_connect: Callable[[], None] | None = None,
    ):
        if os.name != "nt":
            raise OSError("RemoteAgent Named Pipe IPC is Windows-only")
        self.name = name
        self.path = rf"\\.\pipe\{name}"
        self.kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        self.advapi32 = ctypes.WinDLL("advapi32", use_last_error=True)
        self._before_connect = before_connect
        self._condition = threading.Condition(threading.RLock())
        self._state = "RUNNING"
        self._first_instance = True
        self._connections: dict[int, _ConfirmableConnection] = {}
        self._next_connection_id = 1
        self._close_failures = 0
        self._unresolved_operations: list[
            _UnresolvedOverlappedOperation
        ] = []
        self._listener_exit_confirmed = False
        self._stop_event_close_failed = False
        self.ready = threading.Event()
        self._configure_apis()
        self._stop_event = self.kernel32.CreateEventW(
            None,
            True,
            False,
            None,
        )
        if not self._stop_event:
            raise ctypes.WinError(ctypes.get_last_error())
        self._stop_event_closed = False

    def _configure_apis(self) -> None:
        kernel32 = self.kernel32
        self.advapi32.ConvertStringSecurityDescriptorToSecurityDescriptorW.argtypes = [
            wintypes.LPCWSTR,
            wintypes.DWORD,
            ctypes.POINTER(ctypes.c_void_p),
            ctypes.POINTER(wintypes.DWORD),
        ]
        self.advapi32.ConvertStringSecurityDescriptorToSecurityDescriptorW.restype = wintypes.BOOL
        kernel32.CreateNamedPipeW.argtypes = [
            wintypes.LPCWSTR,
            wintypes.DWORD,
            wintypes.DWORD,
            wintypes.DWORD,
            wintypes.DWORD,
            wintypes.DWORD,
            wintypes.DWORD,
            ctypes.c_void_p,
        ]
        kernel32.CreateNamedPipeW.restype = wintypes.HANDLE
        kernel32.ConnectNamedPipe.argtypes = [wintypes.HANDLE, ctypes.c_void_p]
        kernel32.ConnectNamedPipe.restype = wintypes.BOOL
        kernel32.GetNamedPipeClientProcessId.argtypes = [
            wintypes.HANDLE,
            ctypes.POINTER(wintypes.ULONG),
        ]
        kernel32.GetNamedPipeClientProcessId.restype = wintypes.BOOL
        kernel32.ReadFile.argtypes = [
            wintypes.HANDLE,
            ctypes.c_void_p,
            wintypes.DWORD,
            ctypes.POINTER(wintypes.DWORD),
            ctypes.c_void_p,
        ]
        kernel32.ReadFile.restype = wintypes.BOOL
        kernel32.WriteFile.argtypes = [
            wintypes.HANDLE,
            ctypes.c_void_p,
            wintypes.DWORD,
            ctypes.POINTER(wintypes.DWORD),
            ctypes.c_void_p,
        ]
        kernel32.WriteFile.restype = wintypes.BOOL
        kernel32.DisconnectNamedPipe.argtypes = [wintypes.HANDLE]
        kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
        kernel32.CloseHandle.restype = wintypes.BOOL
        kernel32.CancelIoEx.argtypes = [wintypes.HANDLE, ctypes.c_void_p]
        kernel32.CancelIoEx.restype = wintypes.BOOL
        kernel32.CreateEventW.argtypes = [
            ctypes.c_void_p,
            wintypes.BOOL,
            wintypes.BOOL,
            wintypes.LPCWSTR,
        ]
        kernel32.CreateEventW.restype = wintypes.HANDLE
        kernel32.SetEvent.argtypes = [wintypes.HANDLE]
        kernel32.SetEvent.restype = wintypes.BOOL
        kernel32.WaitForMultipleObjects.argtypes = [
            wintypes.DWORD,
            ctypes.POINTER(wintypes.HANDLE),
            wintypes.BOOL,
            wintypes.DWORD,
        ]
        kernel32.WaitForMultipleObjects.restype = wintypes.DWORD
        kernel32.GetOverlappedResult.argtypes = [
            wintypes.HANDLE,
            ctypes.POINTER(_ConfirmableOverlapped),
            ctypes.POINTER(wintypes.DWORD),
            wintypes.BOOL,
        ]
        kernel32.GetOverlappedResult.restype = wintypes.BOOL
        kernel32.LocalFree.argtypes = [ctypes.c_void_p]

    def _close_handle(self, handle: int) -> bool:
        if not handle:
            return True
        if self.kernel32.CloseHandle(handle):
            return True
        with self._condition:
            self._close_failures += 1
        return False

    def _retain_unresolved_operation(
        self,
        handle: int,
        buffer: Any | None,
        overlapped: _ConfirmableOverlapped,
        event_handle: int,
        *,
        wait_result: int | None = None,
        win32_error: int | None = None,
    ) -> None:
        unresolved = _UnresolvedOverlappedOperation(
            handle=handle,
            buffer=buffer,
            overlapped=overlapped,
            event_handle=event_handle,
            wait_result=wait_result,
            win32_error=win32_error,
        )
        with self._condition:
            if not any(
                current.overlapped is overlapped
                for current in self._unresolved_operations
            ):
                self._unresolved_operations.append(unresolved)

    def _is_confirmed_completion_error(self, error: int) -> bool:
        return int(error) in self._CONFIRMED_OVERLAPPED_ERRORS

    def _wait_failure_confirmed(
        self,
        handle: int,
        overlapped: _ConfirmableOverlapped,
    ) -> None:
        cancelled = self.kernel32.CancelIoEx(
            handle,
            ctypes.byref(overlapped),
        )
        error = ctypes.get_last_error()
        if cancelled:
            transferred = wintypes.DWORD()
            if not self.kernel32.GetOverlappedResult(
                handle,
                ctypes.byref(overlapped),
                ctypes.byref(transferred),
                True,
            ):
                completion_error = int(ctypes.get_last_error())
                if not self._is_confirmed_completion_error(completion_error):
                    raise _PipeCancellationUnconfirmed(
                        win32_error=completion_error,
                    )
            return
        if error != self.ERROR_NOT_FOUND:
            raise _PipeCancellationUnconfirmed(win32_error=int(error))
        transferred = wintypes.DWORD()
        if self.kernel32.GetOverlappedResult(
            handle,
            ctypes.byref(overlapped),
            ctypes.byref(transferred),
            False,
        ):
            return
        completion_error = int(ctypes.get_last_error())
        if self._is_confirmed_completion_error(completion_error):
            return
        raise _PipeCancellationUnconfirmed(win32_error=completion_error)

    def _create_security(self):
        descriptor = ctypes.c_void_p()
        if not self.advapi32.ConvertStringSecurityDescriptorToSecurityDescriptorW(
            "D:P(A;;GA;;;WD)",
            1,
            ctypes.byref(descriptor),
            None,
        ):
            raise ctypes.WinError(ctypes.get_last_error())
        class SecurityAttributes(ctypes.Structure):
            _fields_ = [
                ("length", wintypes.DWORD),
                ("descriptor", ctypes.c_void_p),
                ("inherit", wintypes.BOOL),
            ]
        return descriptor, SecurityAttributes(
            ctypes.sizeof(SecurityAttributes),
            descriptor,
            False,
        )

    def _wait_overlapped(
        self,
        handle: int,
        overlapped: _ConfirmableOverlapped,
        event_handle: int,
    ) -> tuple[int, bool]:
        handles = (wintypes.HANDLE * 2)(
            self._stop_event,
            event_handle,
        )
        result = self.kernel32.WaitForMultipleObjects(
            2,
            handles,
            False,
            self.INFINITE,
        )
        if result == self.WAIT_OBJECT_0:
            cancelled = self.kernel32.CancelIoEx(
                handle,
                ctypes.byref(overlapped),
            )
            error = ctypes.get_last_error()
            transferred = wintypes.DWORD()
            if cancelled:
                if not self.kernel32.GetOverlappedResult(
                    handle,
                    ctypes.byref(overlapped),
                    ctypes.byref(transferred),
                    True,
                ):
                    completion_error = int(ctypes.get_last_error())
                    if not self._is_confirmed_completion_error(completion_error):
                        raise _PipeCancellationUnconfirmed(
                            wait_result=int(result),
                            win32_error=completion_error,
                        )
                raise _PipeStopped()
            if error != self.ERROR_NOT_FOUND:
                raise _PipeCancellationUnconfirmed(
                    wait_result=int(result),
                    win32_error=int(error),
                )
            if self.kernel32.GetOverlappedResult(
                handle,
                ctypes.byref(overlapped),
                ctypes.byref(transferred),
                False,
            ):
                raise _PipeStopped()
            completion_error = int(ctypes.get_last_error())
            if self._is_confirmed_completion_error(completion_error):
                raise _PipeStopped()
            raise _PipeCancellationUnconfirmed(
                wait_result=int(result),
                win32_error=completion_error,
            )
        if result != self.WAIT_OBJECT_0_PLUS_ONE:
            wait_error = int(ctypes.get_last_error())
            try:
                self._wait_failure_confirmed(handle, overlapped)
            except _PipeCancellationUnconfirmed as error:
                raise _PipeCancellationUnconfirmed(
                    wait_result=int(result),
                    win32_error=wait_error,
                ) from error
            raise _PipeWaitFailure(
                result=int(result),
                win32_error=wait_error,
            )
        transferred = wintypes.DWORD()
        if not self.kernel32.GetOverlappedResult(
            handle,
            ctypes.byref(overlapped),
            ctypes.byref(transferred),
            True,
        ):
            error = ctypes.get_last_error()
            if error == self.ERROR_OPERATION_ABORTED:
                raise _PipeStopped()
            if error == self.ERROR_MORE_DATA:
                return int(transferred.value), True
            raise ctypes.WinError(error)
        return int(transferred.value), False

    def _connect_overlapped(self, handle: int) -> bool:
        if self._before_connect is not None:
            self._before_connect()
        overlapped = _ConfirmableOverlapped()
        event_handle = self.kernel32.CreateEventW(None, True, False, None)
        if not event_handle:
            raise ctypes.WinError(ctypes.get_last_error())
        overlapped.event = event_handle
        retain_resources = False
        try:
            connected = self.kernel32.ConnectNamedPipe(
                handle,
                ctypes.byref(overlapped),
            )
            if connected:
                return True
            error = ctypes.get_last_error()
            if error == self.ERROR_PIPE_CONNECTED:
                return True
            if error != self.ERROR_IO_PENDING:
                raise ctypes.WinError(error)
            self._wait_overlapped(handle, overlapped, event_handle)
            return True
        except _PipeCancellationUnconfirmed as error:
            self._retain_unresolved_operation(
                handle,
                None,
                overlapped,
                event_handle,
                wait_result=error.wait_result,
                win32_error=error.win32_error,
            )
            retain_resources = True
            raise
        except _PipeStopped:
            return False
        finally:
            if not retain_resources:
                self._close_handle(event_handle)

    def serve_forever(self, handler: Callable[[dict[str, Any], int], dict[str, Any]]) -> None:
        try:
            while True:
                with self._condition:
                    if self._state != "RUNNING":
                        return
                descriptor, security = self._create_security()
                flags = self.PIPE_ACCESS_DUPLEX | self.FILE_FLAG_OVERLAPPED
                if self._first_instance:
                    flags |= self.FILE_FLAG_FIRST_PIPE_INSTANCE
                try:
                    handle = self.kernel32.CreateNamedPipeW(
                        self.path,
                        flags,
                        self.PIPE_TYPE_MESSAGE
                        | self.PIPE_READMODE_MESSAGE
                        | self.PIPE_WAIT
                        | self.PIPE_REJECT_REMOTE_CLIENTS,
                        self.PIPE_UNLIMITED_INSTANCES,
                        65536,
                        65536,
                        1000,
                        ctypes.byref(security),
                    )
                finally:
                    self.kernel32.LocalFree(descriptor)
                if not handle:
                    raise ctypes.WinError(ctypes.get_last_error())
                self.ready.set()
                self._first_instance = False
                try:
                    connected = self._connect_overlapped(handle)
                    if not connected:
                        self._close_handle(handle)
                        return
                    with self._condition:
                        if self._state != "RUNNING":
                            stopped = True
                        else:
                            stopped = False
                            connection_id = self._next_connection_id
                            self._next_connection_id += 1
                            record = _ConfirmableConnection(handle)
                            thread = threading.Thread(
                                target=self._serve_connection,
                                args=(record, handler),
                                name="remote-agent-confirmable-pipe-client",
                                daemon=True,
                            )
                            record.thread = thread
                            self._connections[connection_id] = record
                            try:
                                thread.start()
                            except Exception:
                                self._connections.pop(connection_id, None)
                                raise
                    if stopped:
                        self._close_handle(handle)
                        return
                except _PipeCancellationUnconfirmed:
                    return
                except BaseException:
                    self._close_handle(handle)
                    raise
        finally:
            with self._condition:
                self._listener_exit_confirmed = True
                self._condition.notify_all()

    def _serve_connection(
        self,
        record: _ConfirmableConnection,
        handler: Callable[[dict[str, Any], int], dict[str, Any]],
    ) -> None:
        handle = record.handle
        response_written = False
        try:
            client_pid = wintypes.ULONG()
            if not self.kernel32.GetNamedPipeClientProcessId(
                handle,
                ctypes.byref(client_pid),
            ):
                raise ctypes.WinError(ctypes.get_last_error())
            if not client_process_matches_session(int(client_pid.value)):
                raise PermissionError(
                    "Named Pipe client is outside the Supervisor user/session"
                )
            payload = json.loads(
                self._read_message(handle).decode("utf-8")
            )
            if not isinstance(payload, dict):
                raise ValueError("IPC request must be a JSON object")
            try:
                response = {
                    "ok": True,
                    "result": handler(payload, int(client_pid.value)),
                }
            except Exception as exc:
                response = {
                    "ok": False,
                    "error": type(exc).__name__,
                    "detail": str(exc)[:500],
                }
            self._write_message(handle, json.dumps(response, separators=(",", ":")).encode("utf-8"))
            response_written = True
        except _PipeStopped:
            pass
        except _PipeCancellationUnconfirmed:
            record.close_failed = True
        except Exception:
            pass
        finally:
            if record.close_failed:
                return
            # CloseHandle lets a one-shot client drain the response already
            # written to the pipe. An explicit DisconnectNamedPipe can discard
            # that unread message, leaving the client with WinError 233.
            if not response_written:
                self.kernel32.DisconnectNamedPipe(handle)
            if self._close_handle(handle):
                with self._condition:
                    for connection_id, current in tuple(self._connections.items()):
                        if current is record:
                            self._connections.pop(connection_id, None)
                            break
                    self._condition.notify_all()
            else:
                record.close_failed = True

    def _read_message(self, handle: int) -> bytes:
        chunks = []
        total = 0
        while True:
            buffer = ctypes.create_string_buffer(65536)
            overlapped = _ConfirmableOverlapped()
            event_handle = self.kernel32.CreateEventW(None, True, False, None)
            if not event_handle:
                raise ctypes.WinError(ctypes.get_last_error())
            overlapped.event = event_handle
            retain_resources = False
            try:
                read = wintypes.DWORD()
                ok = self.kernel32.ReadFile(
                    handle,
                    buffer,
                    len(buffer),
                    ctypes.byref(read),
                    ctypes.byref(overlapped),
                )
                if not ok:
                    error = ctypes.get_last_error()
                    if error != self.ERROR_IO_PENDING:
                        if error == self.ERROR_MORE_DATA:
                            chunk_size = int(read.value)
                            more_data = True
                        else:
                            raise ctypes.WinError(error)
                    else:
                        chunk_size, more_data = self._wait_overlapped(
                            handle,
                            overlapped,
                            event_handle,
                        )
                else:
                    chunk_size = int(read.value)
                    more_data = False
                total += chunk_size
                if total > self.MAX_MESSAGE_BYTES:
                    raise ValueError("IPC request exceeds the message limit")
                chunks.append(buffer.raw[:chunk_size])
                if not more_data:
                    return b"".join(chunks)
            except _PipeCancellationUnconfirmed as error:
                self._retain_unresolved_operation(
                    handle,
                    buffer,
                    overlapped,
                    event_handle,
                    wait_result=error.wait_result,
                    win32_error=error.win32_error,
                )
                retain_resources = True
                raise
            finally:
                if not retain_resources:
                    self._close_handle(event_handle)

    def _write_message(self, handle: int, data: bytes) -> None:
        if len(data) > self.MAX_MESSAGE_BYTES:
            raise ValueError("IPC response exceeds the message limit")
        buffer = ctypes.create_string_buffer(data)
        overlapped = _ConfirmableOverlapped()
        event_handle = self.kernel32.CreateEventW(None, True, False, None)
        if not event_handle:
            raise ctypes.WinError(ctypes.get_last_error())
        overlapped.event = event_handle
        retain_resources = False
        try:
            written = wintypes.DWORD()
            ok = self.kernel32.WriteFile(
                handle,
                buffer,
                len(data),
                ctypes.byref(written),
                ctypes.byref(overlapped),
            )
            if not ok:
                error = ctypes.get_last_error()
                if error != self.ERROR_IO_PENDING:
                    raise ctypes.WinError(error)
                written.value, _ = self._wait_overlapped(
                    handle,
                    overlapped,
                    event_handle,
                )
            if written.value != len(data):
                raise OSError("Named Pipe wrote an incomplete response")
        except _PipeCancellationUnconfirmed as error:
            self._retain_unresolved_operation(
                handle,
                buffer,
                overlapped,
                event_handle,
                wait_result=error.wait_result,
                win32_error=error.win32_error,
            )
            retain_resources = True
            raise
        finally:
            if not retain_resources:
                self._close_handle(event_handle)

    def stop_and_join(
        self,
        *,
        timeout_seconds: float,
        listener_thread: threading.Thread | None = None,
    ) -> bool:
        deadline = time.monotonic() + timeout_seconds
        with self._condition:
            if self._state == "STOPPED":
                return True
            if self._stop_event_close_failed:
                return False
            self._state = "STOPPING"
            self.kernel32.SetEvent(self._stop_event)
            threads = [
                record.thread
                for record in self._connections.values()
                if record.thread is not None
            ]
            if listener_thread is not None:
                threads.append(listener_thread)
        current = threading.current_thread()
        if current in threads:
            return False
        for thread in threads:
            if thread.ident is None:
                return False
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            thread.join(remaining)
        if any(thread.is_alive() for thread in threads):
            return False
        with self._condition:
            if any(record.thread and record.thread.is_alive() for record in self._connections.values()):
                return False
            if (
                self._connections
                or self._close_failures
                or self._unresolved_operations
            ):
                return False
            if not self._stop_event_closed:
                if not self._close_handle(self._stop_event):
                    self._stop_event_close_failed = True
                    return False
                self._stop_event_closed = True
            self._state = "STOPPED"
            return True


class _ClientIoTimeout(Exception):
    pass


class _ClientIoUnconfirmed(Exception):
    pass


@dataclass(slots=True)
class _UnresolvedClientIo:
    handle: int
    buffer: Any
    overlapped: _ConfirmableOverlapped
    event_handle: int
    operation: str


_UNRESOLVED_CLIENT_IO: list[_UnresolvedClientIo] = []
_UNRESOLVED_CLIENT_IO_LOCK = threading.Lock()


def _retain_unresolved_client_io(
    handle: int,
    buffer: Any,
    overlapped: _ConfirmableOverlapped,
    event_handle: int,
    operation: str,
) -> None:
    with _UNRESOLVED_CLIENT_IO_LOCK:
        _UNRESOLVED_CLIENT_IO.append(
            _UnresolvedClientIo(
                handle=handle,
                buffer=buffer,
                overlapped=overlapped,
                event_handle=event_handle,
                operation=operation,
            )
        )


def _client_overlapped_result(
    kernel32,
    handle: int,
    overlapped: _ConfirmableOverlapped,
) -> tuple[int, bool]:
    transferred = wintypes.DWORD()
    if kernel32.GetOverlappedResult(
        handle,
        ctypes.byref(overlapped),
        ctypes.byref(transferred),
        False,
    ):
        return int(transferred.value), False
    error = int(ctypes.get_last_error())
    if error == NamedPipe.ERROR_MORE_DATA:
        return int(transferred.value), True
    raise NamedPipeRequestError(
        "Named Pipe overlapped operation failed",
        code="overlapped_failed",
        winerror=error,
    )


def _cancel_client_overlapped(
    kernel32,
    handle: int,
    overlapped: _ConfirmableOverlapped,
    event_handle: int,
) -> tuple[int, bool]:
    kernel32.CancelIoEx(handle, ctypes.byref(overlapped))
    confirmation = kernel32.WaitForSingleObject(
        event_handle,
        int(_CLIENT_CANCEL_CONFIRM_TIMEOUT_SECONDS * 1000),
    )
    if confirmation != WAIT_OBJECT_0:
        raise _ClientIoUnconfirmed()
    transferred = wintypes.DWORD()
    if kernel32.GetOverlappedResult(
        handle,
        ctypes.byref(overlapped),
        ctypes.byref(transferred),
        False,
    ):
        return int(transferred.value), False
    error = int(ctypes.get_last_error())
    if error == NamedPipe.ERROR_MORE_DATA:
        return int(transferred.value), True
    # The event is signaled, so the kernel no longer uses the buffers.
    raise _ClientIoTimeout()


def _wait_client_overlapped(
    kernel32,
    handle: int,
    overlapped: _ConfirmableOverlapped,
    event_handle: int,
    deadline: float,
) -> tuple[int, bool]:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        return _cancel_client_overlapped(
            kernel32,
            handle,
            overlapped,
            event_handle,
        )
    timeout_ms = min(
        max(1, math.ceil(remaining * 1000)),
        0xFFFFFFFE,
    )
    result = kernel32.WaitForSingleObject(event_handle, timeout_ms)
    if result == WAIT_OBJECT_0:
        return _client_overlapped_result(
            kernel32,
            handle,
            overlapped,
        )
    if result == WAIT_TIMEOUT:
        return _cancel_client_overlapped(
            kernel32,
            handle,
            overlapped,
            event_handle,
        )
    raise _ClientIoUnconfirmed()


def _write_named_pipe_request_overlapped(
    kernel32,
    handle: int,
    data: bytes,
    *,
    deadline: float,
) -> None:
    buffer = ctypes.create_string_buffer(data)
    overlapped = _ConfirmableOverlapped()
    event_handle = kernel32.CreateEventW(None, True, False, None)
    if not event_handle:
        raise NamedPipeRequestError(
            "Could not create Named Pipe write event",
            code="write_failed",
            winerror=int(ctypes.get_last_error()),
        )
    overlapped.event = event_handle
    retain_resources = False
    try:
        written = wintypes.DWORD()
        ok = kernel32.WriteFile(
            handle,
            buffer,
            len(data),
            ctypes.byref(written),
            ctypes.byref(overlapped),
        )
        if ok:
            transferred = int(written.value)
        else:
            error = int(ctypes.get_last_error())
            if error != ERROR_IO_PENDING:
                raise NamedPipeRequestError(
                    "Could not send request to Named Pipe",
                    code="write_failed",
                    winerror=error,
                )
            try:
                transferred, _more_data = _wait_client_overlapped(
                    kernel32,
                    handle,
                    overlapped,
                    event_handle,
                    deadline,
                )
            except NamedPipeRequestError as wait_error:
                raise NamedPipeRequestError(
                    str(wait_error),
                    code="write_failed",
                    winerror=wait_error.winerror,
                ) from None
            except _ClientIoTimeout:
                raise NamedPipeRequestError(
                    "Named Pipe request timed out",
                    code="write_timeout",
                    winerror=ERROR_TIMEOUT,
                ) from None
        if transferred != len(data):
            raise NamedPipeRequestError(
                "Named Pipe wrote an incomplete request",
                code="write_incomplete",
            )
    except _ClientIoUnconfirmed:
        _retain_unresolved_client_io(
            handle,
            buffer,
            overlapped,
            event_handle,
            "write",
        )
        retain_resources = True
        raise
    finally:
        if not retain_resources:
            kernel32.CloseHandle(event_handle)


def _read_named_pipe_response_overlapped(
    kernel32,
    handle: int,
    *,
    deadline: float,
) -> bytes:
    chunks: list[bytes] = []
    total = 0
    while True:
        if time.monotonic() >= deadline:
            raise NamedPipeRequestError(
                "Named Pipe response timed out",
                code="read_timeout",
                winerror=ERROR_TIMEOUT,
            )
        buffer = ctypes.create_string_buffer(NamedPipe.MAX_MESSAGE_BYTES)
        overlapped = _ConfirmableOverlapped()
        event_handle = kernel32.CreateEventW(None, True, False, None)
        if not event_handle:
            raise NamedPipeRequestError(
                "Could not create Named Pipe read event",
                code="read_failed",
                winerror=int(ctypes.get_last_error()),
            )
        overlapped.event = event_handle
        retain_resources = False
        try:
            read = wintypes.DWORD()
            ok = kernel32.ReadFile(
                handle,
                buffer,
                len(buffer),
                ctypes.byref(read),
                ctypes.byref(overlapped),
            )
            if ok:
                transferred = int(read.value)
                more_data = False
            else:
                error = int(ctypes.get_last_error())
                if error == NamedPipe.ERROR_MORE_DATA:
                    transferred = int(read.value)
                    more_data = True
                elif error == ERROR_IO_PENDING:
                    try:
                        transferred, more_data = _wait_client_overlapped(
                            kernel32,
                            handle,
                            overlapped,
                            event_handle,
                            deadline,
                        )
                    except NamedPipeRequestError as wait_error:
                        raise NamedPipeRequestError(
                            str(wait_error),
                            code="read_failed",
                            winerror=wait_error.winerror,
                        ) from None
                    except _ClientIoTimeout:
                        raise NamedPipeRequestError(
                            "Named Pipe response timed out",
                            code="read_timeout",
                            winerror=ERROR_TIMEOUT,
                        ) from None
                else:
                    raise NamedPipeRequestError(
                        "Could not read Named Pipe response",
                        code="read_failed",
                        winerror=error,
                    )
        except _ClientIoUnconfirmed:
            _retain_unresolved_client_io(
                handle,
                buffer,
                overlapped,
                event_handle,
                "read",
            )
            retain_resources = True
            raise
        finally:
            if not retain_resources:
                kernel32.CloseHandle(event_handle)
        total += transferred
        if total > NamedPipe.MAX_MESSAGE_BYTES or (
            more_data and total >= NamedPipe.MAX_MESSAGE_BYTES
        ):
            raise NamedPipeRequestError(
                "Named Pipe response exceeds the message limit",
                code="response_too_large",
            )
        chunks.append(buffer.raw[:transferred])
        if not more_data:
            return b"".join(chunks)


def named_pipe_request(
    pipe_name: str,
    request: dict[str, Any],
    *,
    connect_retries: int = 3,
    connect_backoff: float = 0.05,
    timeout_seconds: float | None = None,
) -> dict[str, Any]:
    """Send one JSON request over a local Named Pipe and return its response."""
    if os.name != "nt":
        raise NamedPipeRequestError(
            "Named Pipe IPC is Windows-only",
            code="unsupported_platform",
        )
    if not isinstance(pipe_name, str) or not pipe_name:
        raise NamedPipeRequestError(
            "Invalid Named Pipe name",
            code="invalid_request",
        )
    if not isinstance(request, dict):
        raise NamedPipeRequestError(
            "Named Pipe request must be an object",
            code="invalid_request",
        )
    try:
        data = json.dumps(request, separators=(",", ":")).encode("utf-8")
    except (TypeError, ValueError):
        raise NamedPipeRequestError(
            "Named Pipe request is not serializable",
            code="invalid_request",
        ) from None
    if len(data) > NamedPipe.MAX_MESSAGE_BYTES:
        raise NamedPipeRequestError(
            "Named Pipe request exceeds the message limit",
            code="invalid_request",
        )
    deadline: float | None = None
    if timeout_seconds is not None:
        if (
            isinstance(timeout_seconds, bool)
            or not isinstance(timeout_seconds, (int, float))
            or not math.isfinite(float(timeout_seconds))
            or float(timeout_seconds) <= 0
        ):
            raise NamedPipeRequestError(
                "Named Pipe timeout must be positive",
                code="invalid_request",
            )
        deadline = time.monotonic() + float(timeout_seconds)

    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.WaitNamedPipeW.argtypes = [wintypes.LPCWSTR, wintypes.DWORD]
    kernel32.CreateFileW.argtypes = [
        wintypes.LPCWSTR,
        wintypes.DWORD,
        wintypes.DWORD,
        ctypes.c_void_p,
        wintypes.DWORD,
        wintypes.DWORD,
        ctypes.c_void_p,
    ]
    kernel32.CreateFileW.restype = ctypes.c_void_p
    kernel32.WriteFile.argtypes = [
        ctypes.c_void_p,
        ctypes.c_void_p,
        wintypes.DWORD,
        ctypes.POINTER(wintypes.DWORD),
        ctypes.c_void_p,
    ]
    kernel32.WriteFile.restype = wintypes.BOOL
    kernel32.ReadFile.argtypes = [
        ctypes.c_void_p,
        ctypes.c_void_p,
        wintypes.DWORD,
        ctypes.POINTER(wintypes.DWORD),
        ctypes.c_void_p,
    ]
    kernel32.ReadFile.restype = wintypes.BOOL
    kernel32.CloseHandle.argtypes = [ctypes.c_void_p]
    kernel32.CreateEventW.argtypes = [
        ctypes.c_void_p,
        wintypes.BOOL,
        wintypes.BOOL,
        wintypes.LPCWSTR,
    ]
    kernel32.CreateEventW.restype = wintypes.HANDLE
    kernel32.WaitForSingleObject.argtypes = [
        wintypes.HANDLE,
        wintypes.DWORD,
    ]
    kernel32.WaitForSingleObject.restype = wintypes.DWORD
    kernel32.CancelIoEx.argtypes = [
        wintypes.HANDLE,
        ctypes.c_void_p,
    ]
    kernel32.CancelIoEx.restype = wintypes.BOOL
    kernel32.GetOverlappedResult.argtypes = [
        wintypes.HANDLE,
        ctypes.POINTER(_ConfirmableOverlapped),
        ctypes.POINTER(wintypes.DWORD),
        wintypes.BOOL,
    ]
    kernel32.GetOverlappedResult.restype = wintypes.BOOL
    kernel32.SetNamedPipeHandleState.argtypes = [
        wintypes.HANDLE,
        ctypes.POINTER(wintypes.DWORD),
        ctypes.POINTER(wintypes.DWORD),
        ctypes.POINTER(wintypes.DWORD),
    ]
    kernel32.SetNamedPipeHandleState.restype = wintypes.BOOL
    name = rf"\\.\pipe\{pipe_name}"
    handle, error = _open_named_pipe(
        kernel32,
        name,
        retries=connect_retries,
        backoff=connect_backoff,
        deadline=deadline,
        overlapped=deadline is not None,
    )
    if handle is None:
        raise NamedPipeRequestError(
            f"Named Pipe is unavailable (WinError {error})",
            code="connect_unavailable",
            winerror=error,
        )
    retain_handle = False
    try:
        if deadline is not None:
            mode = wintypes.DWORD(NamedPipe.PIPE_READMODE_MESSAGE)
            if not kernel32.SetNamedPipeHandleState(
                handle,
                ctypes.byref(mode),
                None,
                None,
            ):
                raise NamedPipeRequestError(
                    "Could not enable Named Pipe message mode",
                    code="configure_failed",
                    winerror=int(ctypes.get_last_error()),
                )
            try:
                _write_named_pipe_request_overlapped(
                    kernel32,
                    handle,
                    data,
                    deadline=deadline,
                )
            except _ClientIoUnconfirmed:
                retain_handle = True
                raise NamedPipeRequestError(
                    "Named Pipe write cancellation could not be confirmed",
                    code="write_unconfirmed",
                ) from None
            try:
                raw_response = _read_named_pipe_response_overlapped(
                    kernel32,
                    handle,
                    deadline=deadline,
                )
            except _ClientIoUnconfirmed:
                retain_handle = True
                raise NamedPipeRequestError(
                    "Named Pipe read cancellation could not be confirmed",
                    code="read_unconfirmed",
                ) from None
        else:
            written = wintypes.DWORD()
            buffer = ctypes.create_string_buffer(data)
            if not kernel32.WriteFile(
                handle,
                buffer,
                len(data),
                ctypes.byref(written),
                None,
            ):
                error = int(ctypes.get_last_error())
                raise NamedPipeRequestError(
                    "Could not send request to Named Pipe",
                    code="write_failed",
                    winerror=error,
                )
            if written.value != len(data):
                raise NamedPipeRequestError(
                    "Named Pipe wrote an incomplete request",
                    code="write_incomplete",
                )
            chunks = []
            total = 0
            while True:
                response_buffer = ctypes.create_string_buffer(65536)
                read = wintypes.DWORD()
                ok = kernel32.ReadFile(
                    handle,
                    response_buffer,
                    len(response_buffer),
                    ctypes.byref(read),
                    None,
                )
                if not ok:
                    error = int(ctypes.get_last_error())
                    if error != NamedPipe.ERROR_MORE_DATA:
                        raise NamedPipeRequestError(
                            "Could not read Named Pipe response",
                            code="read_failed",
                            winerror=error,
                        )
                total += read.value
                if total > NamedPipe.MAX_MESSAGE_BYTES:
                    raise NamedPipeRequestError(
                        "Named Pipe response exceeds the message limit",
                        code="response_too_large",
                    )
                chunks.append(response_buffer.raw[: read.value])
                if ok:
                    raw_response = b"".join(chunks)
                    break
        try:
            response = json.loads(raw_response.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            raise NamedPipeRequestError(
                "Named Pipe response is invalid",
                code="response_invalid",
            ) from None
        if not isinstance(response, dict):
            raise NamedPipeRequestError(
                "Named Pipe response must be an object",
                code="response_invalid",
            )
        return response
    except OSError as error:
        raise NamedPipeRequestError(
            "Named Pipe transport failed",
            code="transport_failed",
            winerror=getattr(error, "winerror", None),
        ) from None
    finally:
        if not retain_handle:
            kernel32.CloseHandle(handle)


class SupervisorClient:
    def __init__(
        self,
        pipe_name: str,
        *,
        worker_id: str,
        instance_id: str,
        process_id: int,
        connect_retries: int = 3,
        connect_backoff: float = 0.05,
    ):
        self.pipe_name = pipe_name
        self.pipe_path = rf"\\.\pipe\{pipe_name}"
        self.worker_id = worker_id
        self.instance_id = instance_id
        self.process_id = process_id
        self.connect_retries = connect_retries
        self.connect_backoff = connect_backoff
        self.execution_id: str | None = None
        self.job_id: str | None = None

    def bind_execution(self, task_id: str, execution_id: str, job_id: str) -> None:
        self.task_id = task_id
        self.execution_id = execution_id
        self.job_id = job_id

    def _request(self, command: str, **payload) -> dict[str, Any]:
        request = {
            "operation": command,
            "worker_id": self.worker_id,
            "instance_id": self.instance_id,
            "process_id": self.process_id,
            "task_id": getattr(self, "task_id", None),
            "execution_id": self.execution_id,
            "job_id": self.job_id,
            **payload,
        }
        try:
            response = named_pipe_request(
                self.pipe_name,
                request,
                connect_retries=self.connect_retries,
                connect_backoff=self.connect_backoff,
            )
        except NamedPipeRequestError as error:
            raise SupervisorUnavailable(str(error)) from None
        if not response.get("ok"):
            if response.get("error") == "SupervisorNotReady":
                raise SupervisorNotReady(response.get("detail", "Supervisor is not READY"))
            if response.get("error") == "ExecutionLost":
                raise ExecutionLost(response.get("detail", "Execution has stopped"))
            if response.get("error") == "WriteGateClosed":
                raise WriteGateClosed(
                    response.get("detail", "Runtime write gate is closed")
                )
            if response.get("error") == "StdinBackpressure":
                raise StdinBackpressure(response.get("detail", "stdin queue is full"))
            if response.get("error") == "OutputOverflow":
                raise OutputOverflowError(response.get("detail", "output quota exceeded"))
            raise SupervisorUnavailable(response.get("detail", "Supervisor rejected the request"))
        return response["result"]

    def health(self) -> str:
        return str(self._request("health")["state"])

    def assert_ready(self) -> None:
        state = self.health()
        if state != "READY":
            raise SupervisorNotReady(f"Process Supervisor state is {state}")

    def execution_active(self) -> bool:
        if not self.execution_id:
            return True
        result = self._request("execution_status")
        if not result["active"]:
            raise ExecutionLost("Supervisor confirmed the execution Job is stopped")
        return True

    def start(self, command, *, cwd=None, env=None, stdio=False):
        if not self.execution_id or not self.job_id:
            raise RuntimeError("No execution is bound to this Worker")
        result = self._request("start", argv=list(command), cwd=cwd, env=env, stdio=stdio)
        return RemoteManagedProcess(self, int(result["pid"]), result["process_started_at"])

    def active_processes(self) -> int:
        """Query the Supervisor for the real Job active-process count."""
        if not self.execution_id or not self.job_id:
            return 0
        result = self._request("active_processes")
        count = int(result.get("count") or 0)
        return max(0, count)

    def write_stdin(self, data: bytes) -> dict[str, Any]:
        if not isinstance(data, bytes):
            raise TypeError("stdin data must be bytes")
        result = self._request("write_stdin", data_b64=base64.b64encode(data).decode("ascii"))
        return {"accepted": bool(result.get("accepted")), "pending": int(result.get("pending", 0))}

    def close_stdin(self) -> None:
        self._request("close_stdin")

    def flush_stdin(self, timeout: float | None = None) -> dict[str, Any]:
        result = self._request("stdin_flush", timeout=timeout)
        return {
            "flushed": bool(result.get("flushed")),
            "written_bytes": int(result.get("written_bytes", 0)),
            "pending_bytes": int(result.get("pending_bytes", 0)),
            "closed": bool(result.get("closed")),
            "error": result.get("error"),
        }

    def stdin_status(self) -> dict[str, Any]:
        return dict(self._request("stdin_status"))

    def read_output(self, stream: str, *, after_seq: int = 0, max_bytes: int = 64 * 1024):
        result = self._request(
            "read_output",
            stream=stream,
            after_seq=int(after_seq),
            max_bytes=int(max_bytes),
        )
        return (
            result["stream"],
            int(result["sequence"]),
            base64.b64decode(result["data_b64"]),
            bool(result["eof"]),
        )

    def terminate(self, managed, *, exit_code: int = 1) -> int:
        result = self._request("terminate", exit_code=exit_code)
        return int(result.get("exit_code") or 0)

    def wait(self, managed, *, timeout_seconds=None, cancellation_requested=None, poll_interval=0.1):
        started = time.monotonic()
        while True:
            status = self._request("process_status")
            if status["stopped"]:
                return RemoteProcessResult(status["state"], status.get("exit_code"))
            cancelled = cancellation_requested() if callable(cancellation_requested) else bool(
                cancellation_requested and cancellation_requested.is_set()
            )
            if cancelled:
                self.terminate(managed)
                return RemoteProcessResult("cancelled", None)
            if timeout_seconds is not None and time.monotonic() - started >= timeout_seconds:
                self.terminate(managed)
                return RemoteProcessResult("timed_out", None)
            time.sleep(poll_interval)

    def close(self) -> None:
        if self.execution_id:
            result = self._request("stop_execution")
            if not result.get("confirmed"):
                raise SupervisorUnavailable("Supervisor did not confirm execution process-tree shutdown")

    def acknowledge_finished(self) -> None:
        if self.execution_id:
            self._request("execution_finished")
            self.execution_id = None
            self.job_id = None


class RemoteManagedProcess:
    def __init__(self, supervisor: SupervisorClient, process_id: int, process_started_at: str):
        self.supervisor = supervisor
        self.process_id = process_id
        self.process_started_at = process_started_at
        self.returncode: int | None = None


@dataclass(frozen=True)
class RemoteProcessResult:
    state: str
    exit_code: int | None


class SupervisorControlClient:
    """Same-user local client for the Supervisor-owned Runtime Write Gate."""

    def __init__(
        self,
        pipe_name: str,
        *,
        connect_retries: int = 3,
        connect_backoff: float = 0.05,
    ):
        self.pipe_name = pipe_name
        self.connect_retries = connect_retries
        self.connect_backoff = connect_backoff

    def _request(self, command: str, **payload: Any) -> dict[str, Any]:
        try:
            response = named_pipe_request(
                self.pipe_name,
                {"operation": command, **payload},
                connect_retries=self.connect_retries,
                connect_backoff=self.connect_backoff,
            )
        except NamedPipeRequestError as error:
            raise SupervisorUnavailable(str(error)) from None
        if not response.get("ok"):
            if response.get("error") == "SupervisorNotReady":
                raise SupervisorNotReady(
                    response.get("detail", "Supervisor is not READY")
                )
            raise SupervisorUnavailable(
                response.get("detail", "Supervisor rejected the request")
            )
        return response["result"]

    def status(self) -> dict[str, Any]:
        return dict(self._request("write_gate_status"))

    def open(self) -> dict[str, Any]:
        return dict(self._request("write_gate_open"))

    def close(self) -> dict[str, Any]:
        return dict(self._request("write_gate_close"))
