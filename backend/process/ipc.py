"""Restricted local Named Pipe IPC between Workers and the process Supervisor."""

from __future__ import annotations

import ctypes
import base64
import json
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


class StdinBackpressure(SupervisorUnavailable):
    """The Supervisor stdin queue is full; retry or stop the task."""


class OutputOverflowError(SupervisorUnavailable):
    """The Supervisor terminated the Job because output exceeded its quota."""


ERROR_FILE_NOT_FOUND = 2


def _open_named_pipe(kernel32, name: str, *, retries: int = 3, backoff: float = 0.05):
    """Open a named pipe, retrying only transient ERROR_FILE_NOT_FOUND (2).

    ``WaitNamedPipeW`` returns ERROR_FILE_NOT_FOUND immediately when no pipe
    instance exists for the name.  The Supervisor listener re-creates instances
    one at a time, so a client polling rapidly can observe a brief zero-instance
    window.  A bounded retry on WinError 2 absorbs that window without masking a
    Supervisor that has actually died (other errors fail immediately).
    """
    for attempt in range(retries + 1):
        if kernel32.WaitNamedPipeW(name, 1500):
            handle = kernel32.CreateFileW(name, 0xC0000000, 0, None, 3, 0, None)
            if handle != ctypes.c_void_p(-1).value:
                return handle, 0
            error = kernel32.GetLastError()
        else:
            error = kernel32.GetLastError()
        if error == ERROR_FILE_NOT_FOUND and attempt < retries:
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
        except Exception:
            # The peer may disconnect at any point; never log request content here.
            pass
        finally:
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
        if os.name != "nt":
            raise SupervisorUnavailable("Supervisor IPC is Windows-only")
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.WaitNamedPipeW.argtypes = [wintypes.LPCWSTR, wintypes.DWORD]
        kernel32.CreateFileW.argtypes = [
            wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, ctypes.c_void_p,
            wintypes.DWORD, wintypes.DWORD, ctypes.c_void_p,
        ]
        kernel32.CreateFileW.restype = ctypes.c_void_p
        kernel32.WriteFile.argtypes = [
            ctypes.c_void_p, ctypes.c_void_p, wintypes.DWORD,
            ctypes.POINTER(wintypes.DWORD), ctypes.c_void_p,
        ]
        kernel32.WriteFile.restype = wintypes.BOOL
        kernel32.CloseHandle.argtypes = [ctypes.c_void_p]
        name = f"\\\\.\\pipe\\{self.pipe_name}"
        handle, error = _open_named_pipe(
            kernel32,
            name,
            retries=self.connect_retries,
            backoff=self.connect_backoff,
        )
        if handle is None:
            raise SupervisorUnavailable(f"Process Supervisor pipe is unavailable (WinError {error})")
        try:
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
            data = json.dumps(request, separators=(",", ":")).encode("utf-8")
            written = wintypes.DWORD()
            buffer = ctypes.create_string_buffer(data)
            if not kernel32.WriteFile(handle, buffer, len(data), ctypes.byref(written), None):
                raise SupervisorUnavailable("Could not send request to Process Supervisor")
            response = self._read_response(kernel32, handle)
        finally:
            kernel32.CloseHandle(handle)
        if not response.get("ok"):
            if response.get("error") == "SupervisorNotReady":
                raise SupervisorNotReady(response.get("detail", "Supervisor is not READY"))
            if response.get("error") == "ExecutionLost":
                raise ExecutionLost(response.get("detail", "Execution has stopped"))
            if response.get("error") == "StdinBackpressure":
                raise StdinBackpressure(response.get("detail", "stdin queue is full"))
            if response.get("error") == "OutputOverflow":
                raise OutputOverflowError(response.get("detail", "output quota exceeded"))
            raise SupervisorUnavailable(response.get("detail", "Supervisor rejected the request"))
        return response["result"]

    @staticmethod
    def _read_response(kernel32, handle) -> dict[str, Any]:
        kernel32.ReadFile.argtypes = [
            ctypes.c_void_p, ctypes.c_void_p, wintypes.DWORD,
            ctypes.POINTER(wintypes.DWORD), ctypes.c_void_p,
        ]
        chunks = []
        while True:
            buffer = ctypes.create_string_buffer(65536)
            read = wintypes.DWORD()
            ok = kernel32.ReadFile(handle, buffer, len(buffer), ctypes.byref(read), None)
            if not ok and ctypes.get_last_error() != NamedPipe.ERROR_MORE_DATA:
                raise SupervisorUnavailable("Could not read Process Supervisor response")
            chunks.append(buffer.raw[: read.value])
            if ok:
                return json.loads(b"".join(chunks).decode("utf-8"))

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
