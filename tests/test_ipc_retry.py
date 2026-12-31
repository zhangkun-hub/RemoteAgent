import ctypes
from ctypes import wintypes
import json
import os
import threading
import time
from types import SimpleNamespace
from uuid import uuid4

import pytest

import backend.process.ipc as ipc_module
from backend.channels.connector_control import (
    ConnectorControlServer,
    ConnectorExpectedIdentity,
    ConnectorMessageType,
    ConnectorReportedState,
)
from backend.process.identity import process_started_at
from backend.process.ipc import (
    ConfirmableNamedPipe,
    NamedPipe,
    NamedPipeRequestError,
    _open_named_pipe,
    named_pipe_request,
)


INVALID_HANDLE = ctypes.c_void_p(-1).value
_PIPE_ACCESS_DUPLEX = 0x00000003
_PIPE_TYPE_MESSAGE = 0x00000004
_PIPE_READMODE_MESSAGE = 0x00000002
_PIPE_WAIT = 0x00000000


class _SecurityAttributes(ctypes.Structure):
    _fields_ = [
        ("length", wintypes.DWORD),
        ("descriptor", ctypes.c_void_p),
        ("inherit", wintypes.BOOL),
    ]


class RawMessagePipeServer:
    def __init__(
        self,
        name,
        body,
        *,
        inbound_buffer=65536,
        outbound_buffer=65536,
    ):
        self.name = name
        self.body = body
        self.inbound_buffer = inbound_buffer
        self.outbound_buffer = outbound_buffer
        self.ready = threading.Event()
        self.connected = threading.Event()
        self.done = threading.Event()
        self.thread = threading.Thread(
            target=self._serve,
            name="remote-agent-raw-pipe-test",
            daemon=True,
        )

    def start(self):
        self.thread.start()
        return self

    def _serve(self):
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        advapi32 = ctypes.WinDLL("advapi32", use_last_error=True)
        advapi32.ConvertStringSecurityDescriptorToSecurityDescriptorW.argtypes = [
            wintypes.LPCWSTR,
            wintypes.DWORD,
            ctypes.POINTER(ctypes.c_void_p),
            ctypes.c_void_p,
        ]
        advapi32.ConvertStringSecurityDescriptorToSecurityDescriptorW.restype = (
            wintypes.BOOL
        )
        descriptor = ctypes.c_void_p()
        assert advapi32.ConvertStringSecurityDescriptorToSecurityDescriptorW(
            "D:P(A;;GA;;;WD)",
            1,
            ctypes.byref(descriptor),
            None,
        )
        security = _SecurityAttributes(
            ctypes.sizeof(_SecurityAttributes),
            descriptor,
            False,
        )
        kernel32.CreateNamedPipeW.argtypes = [
            wintypes.LPCWSTR,
            wintypes.DWORD,
            wintypes.DWORD,
            wintypes.DWORD,
            wintypes.DWORD,
            wintypes.DWORD,
            wintypes.DWORD,
            ctypes.POINTER(_SecurityAttributes),
        ]
        kernel32.CreateNamedPipeW.restype = wintypes.HANDLE
        kernel32.ConnectNamedPipe.argtypes = [
            wintypes.HANDLE,
            ctypes.c_void_p,
        ]
        kernel32.ConnectNamedPipe.restype = wintypes.BOOL
        kernel32.DisconnectNamedPipe.argtypes = [wintypes.HANDLE]
        kernel32.DisconnectNamedPipe.restype = wintypes.BOOL
        kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
        kernel32.LocalFree.argtypes = [ctypes.c_void_p]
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
        handle = kernel32.CreateNamedPipeW(
            "\\\\.\\pipe\\" + self.name,
            _PIPE_ACCESS_DUPLEX,
            _PIPE_TYPE_MESSAGE | _PIPE_READMODE_MESSAGE | _PIPE_WAIT,
            1,
            self.outbound_buffer,
            self.inbound_buffer,
            0,
            ctypes.byref(security),
        )
        kernel32.LocalFree(descriptor)
        self.ready.set()
        try:
            kernel32.ConnectNamedPipe(handle, None)
            self.connected.set()
            self.body(kernel32, handle)
        finally:
            kernel32.DisconnectNamedPipe(handle)
            kernel32.CloseHandle(handle)
            self.done.set()

    @staticmethod
    def read_message(kernel32, handle):
        buffer = ctypes.create_string_buffer(65536)
        read = wintypes.DWORD()
        assert kernel32.ReadFile(
            handle,
            buffer,
            len(buffer),
            ctypes.byref(read),
            None,
        )
        return buffer.raw[: read.value]

    @staticmethod
    def write_message(kernel32, handle, data):
        buffer = ctypes.create_string_buffer(data)
        written = wintypes.DWORD()
        return bool(
            kernel32.WriteFile(
                handle,
                buffer,
                len(data),
                ctypes.byref(written),
                None,
            )
        ), int(written.value)


class FakeKernel32:
    def __init__(self, wait_results, create_results, errors):
        self._wait = list(wait_results)
        self._create = list(create_results)
        self._errors = list(errors)
        self.wait_calls = 0
        self.create_calls = 0

    def WaitNamedPipeW(self, _name, _timeout):
        self.wait_calls += 1
        return self._wait[min(self.wait_calls - 1, len(self._wait) - 1)]

    def CreateFileW(self, *_args):
        self.create_calls += 1
        return self._create[min(self.create_calls - 1, len(self._create) - 1)]

    def GetLastError(self):
        return self._errors.pop(0) if self._errors else 0


def test_retries_transient_file_not_found_then_connects():
    kernel32 = FakeKernel32(wait_results=[False, False, True], create_results=[1234], errors=[2, 2])
    handle, error = _open_named_pipe(kernel32, r"\\.\pipe\test", retries=3, backoff=0)
    assert handle == 1234 and error == 0
    assert kernel32.wait_calls == 3
    assert kernel32.create_calls == 1


def test_retries_create_file_not_found_then_connects():
    kernel32 = FakeKernel32(
        wait_results=[True, True],
        create_results=[INVALID_HANDLE, 5678],
        errors=[2],
    )
    handle, error = _open_named_pipe(kernel32, r"\\.\pipe\test", retries=2, backoff=0)
    assert handle == 5678 and error == 0
    assert kernel32.create_calls == 2


def test_retries_pipe_busy_then_connects():
    kernel32 = FakeKernel32(
        wait_results=[True, True],
        create_results=[INVALID_HANDLE, 6789],
        errors=[ipc_module.ERROR_PIPE_BUSY],
    )
    handle, error = _open_named_pipe(
        kernel32,
        r"\\.\pipe\test",
        retries=2,
        backoff=0,
    )
    assert handle == 6789 and error == 0
    assert kernel32.wait_calls == 2
    assert kernel32.create_calls == 2


def test_exhausts_retries_with_file_not_found():
    kernel32 = FakeKernel32(wait_results=[False] * 4, create_results=[], errors=[2, 2, 2, 2])
    handle, error = _open_named_pipe(kernel32, r"\\.\pipe\test", retries=3, backoff=0)
    assert handle is None and error == 2
    assert kernel32.wait_calls == 4


def test_exhausts_retries_with_pipe_busy():
    kernel32 = FakeKernel32(
        wait_results=[True] * 4,
        create_results=[INVALID_HANDLE] * 4,
        errors=[ipc_module.ERROR_PIPE_BUSY] * 4,
    )
    handle, error = _open_named_pipe(
        kernel32,
        r"\\.\pipe\test",
        retries=3,
        backoff=0,
    )
    assert handle is None and error == ipc_module.ERROR_PIPE_BUSY
    assert kernel32.create_calls == 4


def test_pipe_busy_retry_respects_deadline(monkeypatch):
    clock = {"now": 100.0}

    def monotonic():
        return clock["now"]

    def sleep(delay):
        clock["now"] += delay

    monkeypatch.setattr(
        ipc_module,
        "time",
        SimpleNamespace(monotonic=monotonic, sleep=sleep),
    )
    kernel32 = FakeKernel32(
        wait_results=[True] * 10,
        create_results=[INVALID_HANDLE] * 10,
        errors=[ipc_module.ERROR_PIPE_BUSY] * 10,
    )
    handle, error = _open_named_pipe(
        kernel32,
        r"\\.\pipe\test",
        retries=10,
        backoff=0.05,
        deadline=100.12,
    )
    assert handle is None
    assert error == ipc_module.ERROR_TIMEOUT
    assert clock["now"] == pytest.approx(100.12)
    assert kernel32.create_calls == 3


def test_does_not_retry_non_transient_error():
    # A Supervisor that has actually died/misbehaved must not be masked.
    kernel32 = FakeKernel32(wait_results=[False], create_results=[], errors=[5])
    handle, error = _open_named_pipe(kernel32, r"\\.\pipe\test", retries=3, backoff=0)
    assert handle is None and error == 5
    assert kernel32.wait_calls == 1


def test_real_confirmable_pipe_handles_two_concurrent_clients():
    name = f"RemoteAgent.Test.Concurrent.{uuid4().hex}"

    def handler(request, _client_pid):
        return {"slot": request["slot"]}

    pipe = ConfirmableNamedPipe(name)
    listener = threading.Thread(
        target=pipe.serve_forever,
        args=(handler,),
        name="remote-agent-concurrent-pipe-test",
        daemon=True,
    )
    listener.start()
    assert pipe.ready.wait(timeout=5.0)
    try:
        for round_index in range(20):
            barrier = threading.Barrier(2)
            results = {}
            errors = []

            def call(slot):
                barrier.wait(timeout=2.0)
                try:
                    results[slot] = named_pipe_request(
                        name,
                        {"round": round_index, "slot": slot},
                        connect_retries=3,
                        connect_backoff=0.005,
                        timeout_seconds=2.0,
                    )
                except BaseException as error:
                    errors.append(error)

            threads = [
                threading.Thread(target=call, args=(slot,), daemon=True)
                for slot in range(2)
            ]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(timeout=3.0)
                assert thread.is_alive() is False
            assert errors == []
            assert {
                slot: response["result"]["slot"]
                for slot, response in results.items()
            } == {0: 0, 1: 1}
    finally:
        assert pipe.stop_and_join(
            timeout_seconds=3.0,
            listener_thread=listener,
        )


@pytest.mark.skipif(os.name != "nt", reason="Windows Named Pipe semantics")
def test_confirmable_pipe_allows_delayed_read_after_server_close():
    name = f"RemoteAgent.Test.DelayedRead.{uuid4().hex}"
    handled = []

    def handler(request, _client_pid):
        handled.append(request)
        return {"state": "RUNNING"}

    pipe = ConfirmableNamedPipe(name)
    listener = threading.Thread(
        target=pipe.serve_forever,
        args=(handler,),
        name="remote-agent-delayed-read-pipe-test",
        daemon=True,
    )
    listener.start()
    assert pipe.ready.wait(timeout=5.0)
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.SetNamedPipeHandleState.argtypes = [
        wintypes.HANDLE,
        ctypes.POINTER(wintypes.DWORD),
        ctypes.POINTER(wintypes.DWORD),
        ctypes.POINTER(wintypes.DWORD),
    ]
    kernel32.SetNamedPipeHandleState.restype = wintypes.BOOL
    kernel32.CloseHandle.argtypes = [ctypes.c_void_p]
    kernel32.CloseHandle.restype = wintypes.BOOL
    handle = None
    try:
        deadline = time.monotonic() + 2.0
        handle, error = _open_named_pipe(
            kernel32,
            rf"\\.\pipe\{name}",
            retries=3,
            backoff=0.01,
            deadline=deadline,
            overlapped=True,
        )
        assert handle is not None and error == 0
        mode = wintypes.DWORD(
            ipc_module.NamedPipe.PIPE_READMODE_MESSAGE
        )
        assert kernel32.SetNamedPipeHandleState(
            handle,
            ctypes.byref(mode),
            None,
            None,
        )
        request = {
            "message_type": "report_state",
            "payload": {"state": "RUNNING"},
        }
        ipc_module._write_named_pipe_request_overlapped(
            kernel32,
            handle,
            json.dumps(request).encode("utf-8"),
            deadline=deadline,
        )
        with pipe._condition:
            assert pipe._condition.wait_for(
                lambda: not pipe._connections,
                timeout=3.0,
            )
        raw_response = (
            ipc_module._read_named_pipe_response_overlapped(
                kernel32,
                handle,
                deadline=time.monotonic() + 2.0,
            )
        )
        assert json.loads(raw_response.decode("utf-8")) == {
            "ok": True,
            "result": {"state": "RUNNING"},
        }
        assert handled == [request]
    finally:
        if handle is not None:
            kernel32.CloseHandle(handle)
        assert pipe.stop_and_join(
            timeout_seconds=3.0,
            listener_thread=listener,
        )


@pytest.mark.skipif(os.name != "nt", reason="Windows Named Pipe semantics")
def test_connector_report_state_running_survives_server_close():
    started_at = process_started_at(os.getpid())
    assert started_at is not None
    expected = ConnectorExpectedIdentity(
        connector_id=uuid4(),
        worker_generation=uuid4(),
        process_id=os.getpid(),
        process_started_at=started_at,
    )
    pipe_name = (
        f"RemoteAgent.Connector.{expected.connector_id.hex}."
        f"{expected.worker_generation.hex}"
    )

    def envelope(message_type, payload):
        return {
            "connector_id": str(expected.connector_id),
            "worker_generation": str(expected.worker_generation),
            "process_id": expected.process_id,
            "process_started_at": expected.process_started_at.isoformat(),
            "message_type": message_type.value,
            "payload": payload,
        }

    server = ConnectorControlServer(pipe_name, expected)
    server.start()
    assert server.wait_ready(timeout=5.0)
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.SetNamedPipeHandleState.argtypes = [
        wintypes.HANDLE,
        ctypes.POINTER(wintypes.DWORD),
        ctypes.POINTER(wintypes.DWORD),
        ctypes.POINTER(wintypes.DWORD),
    ]
    kernel32.SetNamedPipeHandleState.restype = wintypes.BOOL
    kernel32.CloseHandle.argtypes = [ctypes.c_void_p]
    kernel32.CloseHandle.restype = wintypes.BOOL
    handle = None
    try:
        registered = named_pipe_request(
            pipe_name,
            envelope(ConnectorMessageType.REGISTER, {}),
            connect_retries=3,
            connect_backoff=0.01,
            timeout_seconds=2.0,
        )
        assert registered["ok"] is True
        assert server.state.registered is True

        deadline = time.monotonic() + 2.0
        handle, error = _open_named_pipe(
            kernel32,
            rf"\\.\pipe\{pipe_name}",
            retries=3,
            backoff=0.01,
            deadline=deadline,
            overlapped=True,
        )
        assert handle is not None and error == 0
        mode = wintypes.DWORD(
            ipc_module.NamedPipe.PIPE_READMODE_MESSAGE
        )
        assert kernel32.SetNamedPipeHandleState(
            handle,
            ctypes.byref(mode),
            None,
            None,
        )
        running = envelope(
            ConnectorMessageType.REPORT_STATE,
            {"state": ConnectorReportedState.RUNNING.value},
        )
        ipc_module._write_named_pipe_request_overlapped(
            kernel32,
            handle,
            json.dumps(running).encode("utf-8"),
            deadline=deadline,
        )
        pipe = server._pipe
        with pipe._condition:
            assert pipe._condition.wait_for(
                lambda: not pipe._connections,
                timeout=3.0,
            )
        raw_response = (
            ipc_module._read_named_pipe_response_overlapped(
                kernel32,
                handle,
                deadline=time.monotonic() + 2.0,
            )
        )
        response = json.loads(raw_response.decode("utf-8"))
        assert response["ok"] is True
        assert response["result"]["ok"] is True
        assert server.state.reported_state == "RUNNING"
    finally:
        if handle is not None:
            kernel32.CloseHandle(handle)
        assert server.close(timeout_seconds=3.0) is True


@pytest.mark.skipif(os.name != "nt", reason="Windows Named Pipe semantics")
def test_named_pipe_allows_delayed_read_after_server_close():
    name = f"RemoteAgent.Test.SyncDelayedRead.{uuid4().hex}"
    handled = []

    def handler(request, _client_pid):
        handled.append(request)
        return {"status": "accepted"}

    pipe = NamedPipe(name)
    closed = threading.Event()
    real_kernel32 = pipe.kernel32

    class TrackingKernel32:
        def __init__(self):
            self.connection_handle = None

        def GetNamedPipeClientProcessId(self, handle, client_pid):
            self.connection_handle = int(handle)
            return real_kernel32.GetNamedPipeClientProcessId(
                handle,
                client_pid,
            )

        def CloseHandle(self, handle):
            result = real_kernel32.CloseHandle(handle)
            if (
                self.connection_handle is not None
                and int(handle) == self.connection_handle
            ):
                closed.set()
            return result

        def __getattr__(self, item):
            return getattr(real_kernel32, item)

    pipe.kernel32 = TrackingKernel32()
    listener = threading.Thread(
        target=pipe.serve_forever,
        args=(handler,),
        name="remote-agent-sync-delayed-read-test",
        daemon=True,
    )
    listener.start()
    assert pipe.ready.wait(timeout=5.0)
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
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
    kernel32.CloseHandle.restype = wintypes.BOOL
    handle = None
    try:
        handle, error = _open_named_pipe(
            kernel32,
            rf"\\.\pipe\{name}",
            retries=3,
            backoff=0.01,
            overlapped=False,
        )
        assert handle is not None and error == 0
        request = {"probe": "sync-delayed-read"}
        data = json.dumps(request).encode("utf-8")
        request_buffer = ctypes.create_string_buffer(data)
        written = wintypes.DWORD()
        assert kernel32.WriteFile(
            handle,
            request_buffer,
            len(data),
            ctypes.byref(written),
            None,
        )
        assert written.value == len(data)
        assert closed.wait(timeout=3.0)
        response_buffer = ctypes.create_string_buffer(65536)
        read = wintypes.DWORD()
        assert kernel32.ReadFile(
            handle,
            response_buffer,
            len(response_buffer),
            ctypes.byref(read),
            None,
        )
        assert json.loads(
            response_buffer.raw[: read.value].decode("utf-8")
        ) == {
            "ok": True,
            "result": {"status": "accepted"},
        }
        assert handled == [request]
    finally:
        if handle is not None:
            kernel32.CloseHandle(handle)
        pipe.stop()
        listener.join(timeout=3.0)
        assert not listener.is_alive()


@pytest.mark.skipif(os.name != "nt", reason="Windows Named Pipe semantics")
def test_named_pipe_handles_concurrent_clients_and_large_response():
    name = f"RemoteAgent.Test.SyncConcurrent.{uuid4().hex}"
    payload = "x" * 90000

    def handler(request, _client_pid):
        return {
            "slot": request["slot"],
            "payload": payload,
        }

    pipe = NamedPipe(name)
    listener = threading.Thread(
        target=pipe.serve_forever,
        args=(handler,),
        name="remote-agent-sync-concurrent-test",
        daemon=True,
    )
    listener.start()
    assert pipe.ready.wait(timeout=5.0)
    try:
        barrier = threading.Barrier(2)
        results = {}
        errors = []

        def call(slot):
            barrier.wait(timeout=2.0)
            try:
                results[slot] = named_pipe_request(
                    name,
                    {"slot": slot},
                    connect_retries=3,
                    connect_backoff=0.01,
                    timeout_seconds=2.0,
                )
            except BaseException as error:
                errors.append(error)

        threads = [
            threading.Thread(target=call, args=(slot,), daemon=True)
            for slot in range(2)
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=3.0)
            assert not thread.is_alive()
        assert errors == []
        assert {
            slot: response["result"]
            for slot, response in results.items()
        } == {
            0: {"slot": 0, "payload": payload},
            1: {"slot": 1, "payload": payload},
        }
    finally:
        pipe.stop()
        listener.join(timeout=3.0)
        assert not listener.is_alive()


@pytest.mark.skipif(os.name != "nt", reason="Windows Named Pipe semantics")
def test_named_pipe_response_write_failure_never_looks_successful():
    name = f"RemoteAgent.Test.SyncWriteFailure.{uuid4().hex}"

    class FailingWritePipe(NamedPipe):
        def _write_message(self, handle, data):
            raise OSError("synthetic server write failure")

    pipe = FailingWritePipe(name)
    listener = threading.Thread(
        target=pipe.serve_forever,
        args=(lambda _request, _pid: {"accepted": True},),
        name="remote-agent-sync-write-failure-test",
        daemon=True,
    )
    listener.start()
    assert pipe.ready.wait(timeout=5.0)
    try:
        with pytest.raises(NamedPipeRequestError) as captured:
            named_pipe_request(
                name,
                {"probe": "write-failure"},
                connect_retries=0,
                timeout_seconds=1.0,
            )
        assert captured.value.code == "read_failed"
        assert captured.value.winerror in {
            ipc_module.ERROR_PIPE_NOT_CONNECTED,
            ipc_module.ERROR_BROKEN_PIPE,
        }
    finally:
        pipe.stop()
        listener.join(timeout=3.0)
        assert not listener.is_alive()


@pytest.mark.skipif(os.name != "nt", reason="Windows Named Pipe semantics")
def test_delayed_read_reports_failure_when_server_closes_without_response():
    name = f"RemoteAgent.Test.NoResponse.{uuid4().hex}"
    server = RawMessagePipeServer(
        name,
        RawMessagePipeServer.read_message,
    ).start()
    assert server.ready.wait(timeout=5.0)
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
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
    kernel32.CloseHandle.restype = wintypes.BOOL
    handle = None
    try:
        handle, error = _open_named_pipe(
            kernel32,
            rf"\\.\pipe\{name}",
            retries=3,
            backoff=0.01,
            overlapped=False,
        )
        assert handle is not None and error == 0
        data = b'{"probe":"no-response"}'
        request_buffer = ctypes.create_string_buffer(data)
        written = wintypes.DWORD()
        assert kernel32.WriteFile(
            handle,
            request_buffer,
            len(data),
            ctypes.byref(written),
            None,
        )
        assert written.value == len(data)
        assert server.done.wait(timeout=3.0)
        response_buffer = ctypes.create_string_buffer(65536)
        read = wintypes.DWORD()
        ok = kernel32.ReadFile(
            handle,
            response_buffer,
            len(response_buffer),
            ctypes.byref(read),
            None,
        )
        assert not ok
        assert ctypes.get_last_error() in {
            ipc_module.ERROR_PIPE_NOT_CONNECTED,
            ipc_module.ERROR_BROKEN_PIPE,
        }
    finally:
        if handle is not None:
            kernel32.CloseHandle(handle)
        assert server.done.wait(timeout=3.0)


def test_timed_request_times_out_when_server_handler_never_responds():
    name = f"RemoteAgent.Test.TimedRequest.{uuid4().hex}"
    handler_entered = threading.Event()
    release_handler = threading.Event()

    def handler(_request, _client_pid):
        handler_entered.set()
        assert release_handler.wait(timeout=5.0)
        return {"ok": True}

    pipe = ConfirmableNamedPipe(name)
    listener = threading.Thread(
        target=pipe.serve_forever,
        args=(handler,),
        name="remote-agent-timed-pipe-test",
        daemon=True,
    )
    listener.start()
    assert pipe.ready.wait(timeout=5.0)
    try:
        started = time.monotonic()
        with pytest.raises(NamedPipeRequestError, match="timed out"):
            named_pipe_request(
                name,
                {"value": "request"},
                connect_retries=0,
                timeout_seconds=0.05,
            )
        elapsed = time.monotonic() - started
        assert elapsed < 1.0
        assert handler_entered.wait(timeout=1.0)
    finally:
        release_handler.set()
        assert pipe.stop_and_join(
            timeout_seconds=2.0,
            listener_thread=listener,
        )


def test_timed_write_is_cancelled_when_server_does_not_read():
    name = f"RemoteAgent.Test.BlockedWrite.{uuid4().hex}"
    release_server = threading.Event()

    def body(_kernel32, _handle):
        release_server.wait(timeout=5.0)

    server = RawMessagePipeServer(
        name,
        body,
        inbound_buffer=1024,
    ).start()
    assert server.ready.wait(timeout=5.0)
    result = {}
    finished = threading.Event()

    def client():
        started = time.monotonic()
        try:
            named_pipe_request(
                name,
                {"payload": "x" * 50000},
                connect_retries=3,
                connect_backoff=0.01,
                timeout_seconds=0.1,
            )
        except Exception as error:
            result["error"] = str(error)
        result["elapsed"] = time.monotonic() - started
        finished.set()

    client_thread = threading.Thread(target=client, daemon=True)
    client_thread.start()
    try:
        assert finished.wait(timeout=2.0)
        assert result["elapsed"] < 1.5
        assert "timed out" in result["error"]
    finally:
        release_server.set()
        assert server.done.wait(timeout=3.0)
        client_thread.join(timeout=1.0)


def test_timed_request_reassembles_large_single_message():
    name = f"RemoteAgent.Test.Segmented.{uuid4().hex}"
    payload = "x" * 90000

    def handler(_request, _client_pid):
        return {"payload": payload}

    pipe = ConfirmableNamedPipe(name)
    listener = threading.Thread(
        target=pipe.serve_forever,
        args=(handler,),
        daemon=True,
    )
    listener.start()
    assert pipe.ready.wait(timeout=5.0)
    try:
        response = named_pipe_request(
            name,
            {"probe": "large-response"},
            connect_retries=3,
            timeout_seconds=2.0,
        )
        assert response["ok"] is True
        assert response["result"]["payload"] == payload
    finally:
        assert pipe.stop_and_join(
            timeout_seconds=2.0,
            listener_thread=listener,
        )


def test_timed_request_rejects_incomplete_response_message_before_deadline():
    name = f"RemoteAgent.Test.Partial.{uuid4().hex}"
    release_second = threading.Event()
    state = {}

    def body(kernel32, handle):
        RawMessagePipeServer.read_message(kernel32, handle)
        state["first"] = RawMessagePipeServer.write_message(
            kernel32,
            handle,
            b'{"ok":true,"result":{"value":"',
        )
        release_second.wait(timeout=5.0)
        state["second"] = RawMessagePipeServer.write_message(
            kernel32,
            handle,
            b'complete"}}',
        )

    server = RawMessagePipeServer(name, body).start()
    assert server.ready.wait(timeout=5.0)
    try:
        started = time.monotonic()
        with pytest.raises(
            NamedPipeRequestError,
            match="response is invalid",
        ):
            named_pipe_request(
                name,
                {"probe": "partial"},
                connect_retries=3,
                timeout_seconds=1.0,
            )
        assert time.monotonic() - started < 0.5
        assert state["first"] == (True, 30)
    finally:
        release_second.set()
        assert server.done.wait(timeout=3.0)


class _Api:
    def __init__(self, callback):
        self.callback = callback
        self.argtypes = None
        self.restype = None

    def __call__(self, *args):
        return self.callback(*args)


class _FakeWinDll:
    def __init__(self):
        noop = lambda *_args: True
        for name in (
            "WaitNamedPipeW",
            "CreateFileW",
            "WriteFile",
            "ReadFile",
            "CloseHandle",
            "CreateEventW",
            "WaitForSingleObject",
            "CancelIoEx",
            "GetOverlappedResult",
            "SetNamedPipeHandleState",
        ):
            setattr(self, name, _Api(noop))


def test_connect_failure_preserves_safe_transport_code(monkeypatch):
    fake_kernel = _FakeWinDll()
    monkeypatch.setattr(
        ipc_module.ctypes,
        "WinDLL",
        lambda *_args, **_kwargs: fake_kernel,
    )
    monkeypatch.setattr(
        ipc_module,
        "_open_named_pipe",
        lambda *_args, **_kwargs: (
            None,
            ipc_module.ERROR_PIPE_BUSY,
        ),
    )

    with pytest.raises(NamedPipeRequestError) as captured:
        named_pipe_request(
            "sensitive.pipe.name",
            {"probe": "connect-code"},
            timeout_seconds=0.2,
        )

    assert captured.value.code == "connect_unavailable"
    assert captured.value.winerror == ipc_module.ERROR_PIPE_BUSY
    assert "sensitive.pipe.name" not in str(captured.value)


def test_connect_write_and_read_receive_same_deadline(monkeypatch):
    captured = {}
    fake_kernel = _FakeWinDll()
    monkeypatch.setattr(
        ipc_module.ctypes,
        "WinDLL",
        lambda *_args, **_kwargs: fake_kernel,
    )

    def fake_open(_kernel32, _name, *, retries, backoff, deadline, overlapped):
        captured["connect"] = deadline
        captured["connect_overlapped"] = overlapped
        return 1234, 0

    def fake_write(_kernel32, _handle, _data, *, deadline):
        captured["write"] = deadline

    def fake_read(_kernel32, _handle, *, deadline):
        captured["read"] = deadline
        return b'{"ok":true,"result":{}}'

    monkeypatch.setattr(ipc_module, "_open_named_pipe", fake_open)
    monkeypatch.setattr(
        ipc_module,
        "_write_named_pipe_request_overlapped",
        fake_write,
    )
    monkeypatch.setattr(
        ipc_module,
        "_read_named_pipe_response_overlapped",
        fake_read,
    )

    assert named_pipe_request(
        "unused",
        {"probe": "deadline"},
        timeout_seconds=0.2,
    ) == {"ok": True, "result": {}}
    assert captured["connect_overlapped"] is True
    assert captured["connect"] == captured["write"] == captured["read"]


def test_cancel_completion_race_returns_completed_result():
    transferred = wintypes.DWORD(7)

    def cancel_io_ex(_handle, _overlapped):
        return False

    def wait_for_single_object(_handle, _timeout):
        return ipc_module.WAIT_OBJECT_0

    def get_overlapped_result(_handle, _overlapped, out_size, _wait):
        out_size._obj.value = transferred.value
        return True

    kernel32 = SimpleNamespace(
        CancelIoEx=cancel_io_ex,
        WaitForSingleObject=wait_for_single_object,
        GetOverlappedResult=get_overlapped_result,
    )
    overlapped = ipc_module._ConfirmableOverlapped()
    result = ipc_module._cancel_client_overlapped(
        kernel32,
        123,
        overlapped,
        456,
    )
    assert result == (7, False)


def test_unconfirmed_cancel_retains_resources(monkeypatch):
    closed = []

    class FakeKernel32:
        def CreateEventW(self, *_args):
            return 456

        def WriteFile(self, *_args):
            return False

        def CloseHandle(self, handle):
            closed.append(handle)
            return True

    def unconfirmed(*_args, **_kwargs):
        raise ipc_module._ClientIoUnconfirmed()

    monkeypatch.setattr(ctypes, "get_last_error", lambda: ipc_module.ERROR_IO_PENDING)
    monkeypatch.setattr(
        ipc_module,
        "_wait_client_overlapped",
        unconfirmed,
    )
    before = len(ipc_module._UNRESOLVED_CLIENT_IO)
    with pytest.raises(ipc_module._ClientIoUnconfirmed):
        ipc_module._write_named_pipe_request_overlapped(
            FakeKernel32(),
            123,
            b"request",
            deadline=time.monotonic() + 1.0,
        )
    assert len(ipc_module._UNRESOLVED_CLIENT_IO) == before + 1
    retained = ipc_module._UNRESOLVED_CLIENT_IO[-1]
    assert retained.handle == 123
    assert retained.event_handle == 456
    assert closed == []
    with ipc_module._UNRESOLVED_CLIENT_IO_LOCK:
        ipc_module._UNRESOLVED_CLIENT_IO.pop()
