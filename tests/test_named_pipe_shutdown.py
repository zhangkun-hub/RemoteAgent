from __future__ import annotations

import ctypes
from ctypes import wintypes
import json
import os
import threading
import time
from uuid import uuid4

import pytest

import backend.process.ipc as ipc_module
from backend.process.ipc import (
    ConfirmableNamedPipe,
    _ConfirmableOverlapped,
    _PipeCancellationUnconfirmed,
    _PipeStopped,
    _PipeWaitFailure,
)


pytestmark = pytest.mark.skipif(
    os.name != "nt",
    reason="Confirmable Named Pipe verification requires Windows",
)

CONFIRMED_COMPLETION_ERRORS = [
    pytest.param(
        ConfirmableNamedPipe.ERROR_OPERATION_ABORTED,
        id="operation-aborted",
    ),
    pytest.param(ConfirmableNamedPipe.ERROR_MORE_DATA, id="more-data"),
    pytest.param(ConfirmableNamedPipe.ERROR_BROKEN_PIPE, id="broken-pipe"),
    pytest.param(ConfirmableNamedPipe.ERROR_NO_DATA, id="no-data"),
    pytest.param(
        ConfirmableNamedPipe.ERROR_PIPE_NOT_CONNECTED,
        id="pipe-not-connected",
    ),
]
UNCONFIRMED_COMPLETION_ERRORS = [
    pytest.param(
        ConfirmableNamedPipe.ERROR_IO_INCOMPLETE,
        id="io-incomplete",
    ),
    pytest.param(6, id="invalid-handle"),
    pytest.param(87, id="invalid-parameter"),
    pytest.param(5, id="unknown-error"),
]
CONFIRMATION_MODES = [
    pytest.param(True, 5, True, id="cancel-succeeded"),
    pytest.param(False, 1168, False, id="already-completed"),
]


class FailureKernel32:
    def __init__(
        self,
        *,
        wait_result=0,
        cancel_result=False,
        cancel_error=5,
        overlapped_result=False,
        overlapped_error=995,
        close_result=True,
        close_error=5,
    ):
        self.wait_result = wait_result
        self.cancel_result = cancel_result
        self.cancel_error = cancel_error
        self.overlapped_result = overlapped_result
        self.overlapped_error = overlapped_error
        self.close_result = close_result
        self.close_error = close_error
        self.wait_calls = []
        self.cancel_calls = []
        self.overlapped_calls = []
        self.close_calls = []

    def CreateEventW(self, *_args):
        return 0xA00

    def SetEvent(self, _handle):
        return True

    def ConnectNamedPipe(self, _handle, _overlapped):
        ctypes.set_last_error(997)
        return False

    def ReadFile(self, *_args):
        ctypes.set_last_error(997)
        return False

    def WriteFile(self, *_args):
        ctypes.set_last_error(997)
        return False

    def WaitForMultipleObjects(self, count, handles, _wait_all, _timeout):
        self.wait_calls.append((count, _timeout))
        ctypes.set_last_error(5)
        return self.wait_result

    def CancelIoEx(self, handle, _overlapped):
        self.cancel_calls.append(handle)
        ctypes.set_last_error(self.cancel_error)
        return self.cancel_result

    def GetOverlappedResult(
        self,
        handle,
        _overlapped,
        _transferred,
        wait,
    ):
        self.overlapped_calls.append((handle, bool(wait)))
        ctypes.set_last_error(self.overlapped_error)
        return self.overlapped_result

    def CloseHandle(self, handle):
        self.close_calls.append(handle)
        ctypes.set_last_error(self.close_error)
        return self.close_result


def _pipe_with_failure_kernel(fake):
    pipe = ConfirmableNamedPipe(
        f"RemoteAgent.Test.Failure.{uuid4().hex}"
    )
    real_kernel = pipe.kernel32
    pipe.kernel32 = fake
    return pipe, real_kernel


def _close_real_stop_event(pipe, real_kernel):
    real_kernel.CloseHandle.argtypes = [wintypes.HANDLE]
    real_kernel.CloseHandle.restype = wintypes.BOOL
    real_kernel.CloseHandle(pipe._stop_event)


def _start_server(pipe, handler=None):
    errors = []

    def serve():
        try:
            pipe.serve_forever(handler or (lambda _payload, _pid: {}))
        except BaseException as error:
            errors.append(error)

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    assert pipe.ready.wait(timeout=5.0)
    return thread, errors


def _open_client(pipe_path):
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.WaitNamedPipeW.argtypes = [wintypes.LPCWSTR, wintypes.DWORD]
    kernel32.WaitNamedPipeW.restype = wintypes.BOOL
    kernel32.CreateFileW.argtypes = [
        wintypes.LPCWSTR,
        wintypes.DWORD,
        wintypes.DWORD,
        ctypes.c_void_p,
        wintypes.DWORD,
        wintypes.DWORD,
        ctypes.c_void_p,
    ]
    kernel32.CreateFileW.restype = wintypes.HANDLE
    assert kernel32.WaitNamedPipeW(pipe_path, 5000)
    handle = kernel32.CreateFileW(
        pipe_path,
        0xC0000000,
        0,
        None,
        3,
        0,
        None,
    )
    assert handle
    return kernel32, handle


def _close_client(kernel32, handle):
    kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
    kernel32.CloseHandle.restype = wintypes.BOOL
    kernel32.CloseHandle(handle)


def test_listener_connect_cancel_unconfirmed_retains_full_ownership():
    fake = FailureKernel32(
        wait_result=0,
        cancel_result=False,
        cancel_error=5,
    )
    pipe, real_kernel = _pipe_with_failure_kernel(fake)
    try:
        with pytest.raises(_PipeCancellationUnconfirmed):
            pipe._connect_overlapped(0xB01)
        assert pipe._unresolved_operations[0].handle == 0xB01
        assert pipe._unresolved_operations[0].buffer is None
        assert pipe._unresolved_operations[0].event_handle == 0xA00
        assert fake.close_calls == []
        assert pipe.stop_and_join(timeout_seconds=0.1) is False
        assert fake.close_calls == []
    finally:
        _close_real_stop_event(pipe, real_kernel)


@pytest.mark.parametrize("operation", ["read", "write"])
def test_handler_io_cancel_unconfirmed_retains_buffer_event_and_handle(
    operation,
):
    fake = FailureKernel32(
        wait_result=0,
        cancel_result=False,
        cancel_error=5,
    )
    pipe, real_kernel = _pipe_with_failure_kernel(fake)
    try:
        with pytest.raises(_PipeCancellationUnconfirmed):
            if operation == "read":
                pipe._read_message(0xB02)
            else:
                pipe._write_message(0xB02, b"data")
        unresolved = pipe._unresolved_operations[0]
        assert unresolved.handle == 0xB02
        assert unresolved.buffer is not None
        assert unresolved.event_handle == 0xA00
        assert fake.close_calls == []
        assert pipe.stop_and_join(timeout_seconds=0.1) is False
    finally:
        _close_real_stop_event(pipe, real_kernel)


@pytest.mark.parametrize(
    "wait_result",
    [ConfirmableNamedPipe.WAIT_FAILED, 2],
)
def test_wait_failure_cancels_and_confirms_before_resource_release(
    wait_result,
):
    fake = FailureKernel32(
        wait_result=wait_result,
        cancel_result=True,
        overlapped_result=True,
    )
    pipe, real_kernel = _pipe_with_failure_kernel(fake)
    overlapped = _ConfirmableOverlapped()
    try:
        with pytest.raises(_PipeWaitFailure) as raised:
            pipe._wait_overlapped(0xB03, overlapped, 0xA00)
        assert raised.value.result == wait_result
        assert raised.value.win32_error == 5
        assert fake.cancel_calls == [0xB03]
        assert fake.overlapped_calls == [(0xB03, True)]
        assert pipe._unresolved_operations == []
    finally:
        _close_real_stop_event(pipe, real_kernel)


def test_wait_failure_cancel_failure_enters_unconfirmed_path():
    fake = FailureKernel32(
        wait_result=ConfirmableNamedPipe.WAIT_FAILED,
        cancel_result=False,
        cancel_error=5,
    )
    pipe, real_kernel = _pipe_with_failure_kernel(fake)
    try:
        with pytest.raises(_PipeCancellationUnconfirmed):
            pipe._wait_overlapped(
                0xB04,
                _ConfirmableOverlapped(),
                0xA00,
            )
        assert fake.cancel_calls == [0xB04]
        assert fake.overlapped_calls == []
    finally:
        _close_real_stop_event(pipe, real_kernel)


def test_wait_failure_cancel_success_with_unconfirmed_completion_is_retained():
    fake = FailureKernel32(
        wait_result=ConfirmableNamedPipe.WAIT_FAILED,
        cancel_result=True,
        overlapped_result=False,
        overlapped_error=5,
    )
    pipe, real_kernel = _pipe_with_failure_kernel(fake)
    try:
        with pytest.raises(_PipeCancellationUnconfirmed):
            pipe._wait_overlapped(
                0xB06,
                _ConfirmableOverlapped(),
                0xA00,
            )
        assert fake.cancel_calls == [0xB06]
        assert fake.overlapped_calls == [(0xB06, True)]
    finally:
        _close_real_stop_event(pipe, real_kernel)


@pytest.mark.parametrize("completion_error", [996, 5])
def test_wait_failure_not_found_requires_completion_confirmation(
    completion_error,
):
    fake = FailureKernel32(
        wait_result=ConfirmableNamedPipe.WAIT_FAILED,
        cancel_result=False,
        cancel_error=1168,
        overlapped_result=False,
        overlapped_error=completion_error,
    )
    pipe, real_kernel = _pipe_with_failure_kernel(fake)
    try:
        with pytest.raises(_PipeCancellationUnconfirmed) as raised:
            pipe._wait_overlapped(
                0xB05,
                _ConfirmableOverlapped(),
                0xA00,
            )
        assert fake.cancel_calls == [0xB05]
        assert fake.overlapped_calls == [(0xB05, False)]
        assert raised.value.wait_result == ConfirmableNamedPipe.WAIT_FAILED
        assert raised.value.win32_error == 5
    finally:
        _close_real_stop_event(pipe, real_kernel)


def test_wait_failure_not_found_confirms_only_after_get_overlapped_result():
    fake = FailureKernel32(
        wait_result=ConfirmableNamedPipe.WAIT_FAILED,
        cancel_result=False,
        cancel_error=1168,
        overlapped_result=False,
        overlapped_error=995,
    )
    pipe, real_kernel = _pipe_with_failure_kernel(fake)
    try:
        with pytest.raises(_PipeWaitFailure) as raised:
            pipe._wait_overlapped(
                0xB07,
                _ConfirmableOverlapped(),
                0xA00,
            )
        assert raised.value.result == ConfirmableNamedPipe.WAIT_FAILED
        assert raised.value.win32_error == 5
        assert fake.overlapped_calls == [(0xB07, False)]
    finally:
        _close_real_stop_event(pipe, real_kernel)


def test_stop_wait_not_found_unconfirmed_retains_listener_ownership():
    fake = FailureKernel32(
        wait_result=ConfirmableNamedPipe.WAIT_OBJECT_0,
        cancel_result=False,
        cancel_error=1168,
        overlapped_result=False,
        overlapped_error=996,
    )
    pipe, real_kernel = _pipe_with_failure_kernel(fake)
    try:
        with pytest.raises(_PipeCancellationUnconfirmed) as raised:
            pipe._connect_overlapped(0xB08)
        assert raised.value.wait_result == ConfirmableNamedPipe.WAIT_OBJECT_0
        assert raised.value.win32_error == 996
        assert fake.cancel_calls == [0xB08]
        assert fake.overlapped_calls == [(0xB08, False)]
        assert fake.close_calls == []
        unresolved = pipe._unresolved_operations[0]
        assert unresolved.handle == 0xB08
        assert unresolved.event_handle == 0xA00
        assert pipe.stop_and_join(timeout_seconds=0.1) is False
        assert fake.close_calls == []
    finally:
        _close_real_stop_event(pipe, real_kernel)


def test_stop_wait_not_found_confirmed_closes_listener_event_once():
    fake = FailureKernel32(
        wait_result=ConfirmableNamedPipe.WAIT_OBJECT_0,
        cancel_result=False,
        cancel_error=1168,
        overlapped_result=True,
    )
    pipe, real_kernel = _pipe_with_failure_kernel(fake)
    try:
        assert pipe._connect_overlapped(0xB09) is False
        assert fake.cancel_calls == [0xB09]
        assert fake.overlapped_calls == [(0xB09, False)]
        assert fake.close_calls == [0xA00]
        assert pipe._unresolved_operations == []
    finally:
        _close_real_stop_event(pipe, real_kernel)


def test_stop_wait_cancel_success_unconfirmed_retains_listener_ownership():
    fake = FailureKernel32(
        wait_result=ConfirmableNamedPipe.WAIT_OBJECT_0,
        cancel_result=True,
        overlapped_result=False,
        overlapped_error=5,
    )
    pipe, real_kernel = _pipe_with_failure_kernel(fake)
    try:
        with pytest.raises(_PipeCancellationUnconfirmed) as raised:
            pipe._connect_overlapped(0xB0A)
        assert raised.value.wait_result == ConfirmableNamedPipe.WAIT_OBJECT_0
        assert raised.value.win32_error == 5
        assert fake.cancel_calls == [0xB0A]
        assert fake.overlapped_calls == [(0xB0A, True)]
        assert fake.close_calls == []
        unresolved = pipe._unresolved_operations[0]
        assert unresolved.handle == 0xB0A
        assert unresolved.event_handle == 0xA00
    finally:
        _close_real_stop_event(pipe, real_kernel)


@pytest.mark.parametrize(
    "wait_result",
    [ConfirmableNamedPipe.WAIT_FAILED, 2],
)
def test_wait_failure_confirmed_closes_event_once_and_keeps_no_unresolved(
    wait_result,
):
    fake = FailureKernel32(
        wait_result=wait_result,
        cancel_result=True,
        overlapped_result=True,
    )
    pipe, real_kernel = _pipe_with_failure_kernel(fake)
    try:
        with pytest.raises(_PipeWaitFailure):
            pipe._connect_overlapped(0xB0B)
        assert fake.cancel_calls == [0xB0B]
        assert fake.overlapped_calls == [(0xB0B, True)]
        assert fake.close_calls == [0xA00]
        assert pipe._unresolved_operations == []
        assert pipe._close_handle(0xB0B) is True
        assert fake.close_calls == [0xA00, 0xB0B]
    finally:
        _close_real_stop_event(pipe, real_kernel)


def test_wait_failure_unconfirmed_retains_listener_ownership():
    fake = FailureKernel32(
        wait_result=ConfirmableNamedPipe.WAIT_FAILED,
        cancel_result=False,
        cancel_error=5,
    )
    pipe, real_kernel = _pipe_with_failure_kernel(fake)
    try:
        with pytest.raises(_PipeCancellationUnconfirmed) as raised:
            pipe._connect_overlapped(0xB0C)
        assert raised.value.wait_result == ConfirmableNamedPipe.WAIT_FAILED
        assert raised.value.win32_error == 5
        assert fake.close_calls == []
        unresolved = pipe._unresolved_operations[0]
        assert unresolved.handle == 0xB0C
        assert unresolved.wait_result == ConfirmableNamedPipe.WAIT_FAILED
        assert unresolved.win32_error == 5
    finally:
        _close_real_stop_event(pipe, real_kernel)


@pytest.mark.parametrize("operation", ["read", "write"])
def test_handler_wait_failure_unconfirmed_retains_full_ownership(operation):
    fake = FailureKernel32(
        wait_result=ConfirmableNamedPipe.WAIT_FAILED,
        cancel_result=True,
        overlapped_result=False,
        overlapped_error=996,
    )
    pipe, real_kernel = _pipe_with_failure_kernel(fake)
    try:
        with pytest.raises(_PipeCancellationUnconfirmed) as raised:
            if operation == "read":
                pipe._read_message(0xB0D)
            else:
                pipe._write_message(0xB0D, b"data")
        assert raised.value.wait_result == ConfirmableNamedPipe.WAIT_FAILED
        assert raised.value.win32_error == 5
        assert fake.close_calls == []
        unresolved = pipe._unresolved_operations[0]
        assert unresolved.handle == 0xB0D
        assert unresolved.buffer is not None
        assert unresolved.event_handle == 0xA00
        assert unresolved.wait_result == ConfirmableNamedPipe.WAIT_FAILED
        assert unresolved.win32_error == 5
        assert pipe.stop_and_join(timeout_seconds=0.1) is False
    finally:
        _close_real_stop_event(pipe, real_kernel)


@pytest.mark.parametrize("completion_error", CONFIRMED_COMPLETION_ERRORS)
@pytest.mark.parametrize(
    ("cancel_result", "cancel_error", "overlapped_wait"),
    CONFIRMATION_MODES,
)
def test_stop_wait_confirmed_io_error_releases_listener_resources(
    cancel_result,
    cancel_error,
    overlapped_wait,
    completion_error,
):
    fake = FailureKernel32(
        wait_result=ConfirmableNamedPipe.WAIT_OBJECT_0,
        cancel_result=cancel_result,
        cancel_error=cancel_error,
        overlapped_result=False,
        overlapped_error=completion_error,
    )
    pipe, real_kernel = _pipe_with_failure_kernel(fake)
    try:
        assert pipe._connect_overlapped(0xB10) is False
        assert fake.cancel_calls == [0xB10]
        assert fake.overlapped_calls == [(0xB10, overlapped_wait)]
        assert fake.close_calls == [0xA00]
        assert pipe._unresolved_operations == []
        assert pipe._close_handle(0xB10) is True
        assert fake.close_calls == [0xA00, 0xB10]
    finally:
        _close_real_stop_event(pipe, real_kernel)


@pytest.mark.parametrize("completion_error", UNCONFIRMED_COMPLETION_ERRORS)
@pytest.mark.parametrize(
    ("cancel_result", "cancel_error", "overlapped_wait"),
    CONFIRMATION_MODES,
)
def test_stop_wait_unconfirmed_io_error_retains_listener_resources(
    cancel_result,
    cancel_error,
    overlapped_wait,
    completion_error,
):
    fake = FailureKernel32(
        wait_result=ConfirmableNamedPipe.WAIT_OBJECT_0,
        cancel_result=cancel_result,
        cancel_error=cancel_error,
        overlapped_result=False,
        overlapped_error=completion_error,
    )
    pipe, real_kernel = _pipe_with_failure_kernel(fake)
    try:
        with pytest.raises(_PipeCancellationUnconfirmed):
            pipe._connect_overlapped(0xB11)
        assert fake.cancel_calls == [0xB11]
        assert fake.overlapped_calls == [(0xB11, overlapped_wait)]
        assert fake.close_calls == []
        unresolved = pipe._unresolved_operations[0]
        assert unresolved.handle == 0xB11
        assert unresolved.event_handle == 0xA00
        assert pipe.stop_and_join(timeout_seconds=0.1) is False
        assert fake.close_calls == []
    finally:
        _close_real_stop_event(pipe, real_kernel)


@pytest.mark.parametrize("completion_error", CONFIRMED_COMPLETION_ERRORS)
@pytest.mark.parametrize(
    ("cancel_result", "cancel_error", "overlapped_wait"),
    CONFIRMATION_MODES,
)
def test_wait_failure_confirmed_io_error_closes_listener_event_once(
    cancel_result,
    cancel_error,
    overlapped_wait,
    completion_error,
):
    fake = FailureKernel32(
        wait_result=ConfirmableNamedPipe.WAIT_FAILED,
        cancel_result=cancel_result,
        cancel_error=cancel_error,
        overlapped_result=False,
        overlapped_error=completion_error,
    )
    pipe, real_kernel = _pipe_with_failure_kernel(fake)
    try:
        with pytest.raises(_PipeWaitFailure) as raised:
            pipe._connect_overlapped(0xB12)
        assert raised.value.result == ConfirmableNamedPipe.WAIT_FAILED
        assert raised.value.win32_error == 5
        assert fake.cancel_calls == [0xB12]
        assert fake.overlapped_calls == [(0xB12, overlapped_wait)]
        assert fake.close_calls == [0xA00]
        assert pipe._unresolved_operations == []
        assert pipe._close_handle(0xB12) is True
        assert fake.close_calls == [0xA00, 0xB12]
    finally:
        _close_real_stop_event(pipe, real_kernel)


@pytest.mark.parametrize("completion_error", UNCONFIRMED_COMPLETION_ERRORS)
@pytest.mark.parametrize(
    ("cancel_result", "cancel_error", "overlapped_wait"),
    CONFIRMATION_MODES,
)
def test_wait_failure_unconfirmed_io_error_retains_listener_resources(
    cancel_result,
    cancel_error,
    overlapped_wait,
    completion_error,
):
    fake = FailureKernel32(
        wait_result=ConfirmableNamedPipe.WAIT_FAILED,
        cancel_result=cancel_result,
        cancel_error=cancel_error,
        overlapped_result=False,
        overlapped_error=completion_error,
    )
    pipe, real_kernel = _pipe_with_failure_kernel(fake)
    try:
        with pytest.raises(_PipeCancellationUnconfirmed) as raised:
            pipe._connect_overlapped(0xB13)
        assert raised.value.wait_result == ConfirmableNamedPipe.WAIT_FAILED
        assert raised.value.win32_error == 5
        assert fake.overlapped_calls == [(0xB13, overlapped_wait)]
        assert fake.close_calls == []
        unresolved = pipe._unresolved_operations[0]
        assert unresolved.handle == 0xB13
        assert unresolved.event_handle == 0xA00
        assert pipe.stop_and_join(timeout_seconds=0.1) is False
        assert fake.close_calls == []
    finally:
        _close_real_stop_event(pipe, real_kernel)


@pytest.mark.parametrize("operation", ["read", "write"])
@pytest.mark.parametrize("completion_error", CONFIRMED_COMPLETION_ERRORS)
def test_handler_stop_confirmed_io_error_closes_event_once(
    operation,
    completion_error,
):
    fake = FailureKernel32(
        wait_result=ConfirmableNamedPipe.WAIT_OBJECT_0,
        cancel_result=True,
        overlapped_result=False,
        overlapped_error=completion_error,
    )
    pipe, real_kernel = _pipe_with_failure_kernel(fake)
    try:
        with pytest.raises(_PipeStopped):
            if operation == "read":
                pipe._read_message(0xB14)
            else:
                pipe._write_message(0xB14, b"data")
        assert fake.cancel_calls == [0xB14]
        assert fake.overlapped_calls == [(0xB14, True)]
        assert fake.close_calls == [0xA00]
        assert pipe._unresolved_operations == []
        assert pipe._close_handle(0xB14) is True
        assert fake.close_calls == [0xA00, 0xB14]
    finally:
        _close_real_stop_event(pipe, real_kernel)


@pytest.mark.parametrize("operation", ["read", "write"])
@pytest.mark.parametrize("completion_error", UNCONFIRMED_COMPLETION_ERRORS)
def test_handler_stop_unconfirmed_io_error_retains_full_ownership(
    operation,
    completion_error,
):
    fake = FailureKernel32(
        wait_result=ConfirmableNamedPipe.WAIT_OBJECT_0,
        cancel_result=True,
        overlapped_result=False,
        overlapped_error=completion_error,
    )
    pipe, real_kernel = _pipe_with_failure_kernel(fake)
    try:
        with pytest.raises(_PipeCancellationUnconfirmed):
            if operation == "read":
                pipe._read_message(0xB15)
            else:
                pipe._write_message(0xB15, b"data")
        assert fake.cancel_calls == [0xB15]
        assert fake.overlapped_calls == [(0xB15, True)]
        assert fake.close_calls == []
        unresolved = pipe._unresolved_operations[0]
        assert unresolved.handle == 0xB15
        assert unresolved.buffer is not None
        assert unresolved.event_handle == 0xA00
        assert pipe.stop_and_join(timeout_seconds=0.1) is False
    finally:
        _close_real_stop_event(pipe, real_kernel)


@pytest.mark.parametrize("operation", ["read", "write"])
@pytest.mark.parametrize("completion_error", CONFIRMED_COMPLETION_ERRORS)
def test_handler_wait_failure_confirmed_io_error_closes_event_once(
    operation,
    completion_error,
):
    fake = FailureKernel32(
        wait_result=ConfirmableNamedPipe.WAIT_FAILED,
        cancel_result=True,
        overlapped_result=False,
        overlapped_error=completion_error,
    )
    pipe, real_kernel = _pipe_with_failure_kernel(fake)
    try:
        with pytest.raises(_PipeWaitFailure):
            if operation == "read":
                pipe._read_message(0xB16)
            else:
                pipe._write_message(0xB16, b"data")
        assert fake.cancel_calls == [0xB16]
        assert fake.overlapped_calls == [(0xB16, True)]
        assert fake.close_calls == [0xA00]
        assert pipe._unresolved_operations == []
        assert pipe._close_handle(0xB16) is True
        assert fake.close_calls == [0xA00, 0xB16]
    finally:
        _close_real_stop_event(pipe, real_kernel)


@pytest.mark.parametrize("operation", ["read", "write"])
@pytest.mark.parametrize("completion_error", UNCONFIRMED_COMPLETION_ERRORS)
def test_handler_wait_failure_unconfirmed_io_error_retains_full_ownership(
    operation,
    completion_error,
):
    fake = FailureKernel32(
        wait_result=ConfirmableNamedPipe.WAIT_FAILED,
        cancel_result=True,
        overlapped_result=False,
        overlapped_error=completion_error,
    )
    pipe, real_kernel = _pipe_with_failure_kernel(fake)
    try:
        with pytest.raises(_PipeCancellationUnconfirmed):
            if operation == "read":
                pipe._read_message(0xB17)
            else:
                pipe._write_message(0xB17, b"data")
        assert fake.cancel_calls == [0xB17]
        assert fake.overlapped_calls == [(0xB17, True)]
        assert fake.close_calls == []
        unresolved = pipe._unresolved_operations[0]
        assert unresolved.handle == 0xB17
        assert unresolved.buffer is not None
        assert unresolved.event_handle == 0xA00
        assert pipe.stop_and_join(timeout_seconds=0.1) is False
    finally:
        _close_real_stop_event(pipe, real_kernel)


def test_stop_event_close_failure_is_not_retried_or_reported_success():
    fake = FailureKernel32(close_result=False)
    pipe, real_kernel = _pipe_with_failure_kernel(fake)
    try:
        assert pipe.stop_and_join(timeout_seconds=0.1) is False
        assert fake.close_calls == [pipe._stop_event]
        assert pipe.stop_and_join(timeout_seconds=0.1) is False
        assert fake.close_calls == [pipe._stop_event]
    finally:
        _close_real_stop_event(pipe, real_kernel)


def test_stop_before_connect_uses_stop_event_deadline_and_retry():
    name = f"RemoteAgent.Test.StopBeforeConnect.{uuid4().hex}"
    entered = threading.Event()
    release_connect = threading.Event()

    def before_connect():
        entered.set()
        assert release_connect.wait(timeout=5.0)

    pipe = ConfirmableNamedPipe(name, before_connect=before_connect)
    listener, errors = _start_server(pipe)
    assert entered.wait(timeout=5.0)

    started = time.monotonic()
    assert pipe.stop_and_join(
        timeout_seconds=0.03,
        listener_thread=listener,
    ) is False
    elapsed = time.monotonic() - started
    assert elapsed >= 0.025
    assert listener.is_alive() is True

    release_connect.set()
    assert pipe.stop_and_join(
        timeout_seconds=2.0,
        listener_thread=listener,
    ) is True
    listener.join(timeout=1.0)
    assert listener.is_alive() is False
    assert errors == []
    assert pipe.stop_and_join(
        timeout_seconds=0.1,
        listener_thread=listener,
    ) is True


def test_connect_completed_before_stop_does_not_start_handler():
    name = f"RemoteAgent.Test.AcceptedBeforeStop.{uuid4().hex}"
    connected = threading.Event()
    release_register = threading.Event()

    class ConnectProbePipe(ConfirmableNamedPipe):
        def _connect_overlapped(self, handle):
            connected.set()
            assert release_register.wait(timeout=5.0)
            return True

    pipe = ConnectProbePipe(name)
    listener, errors = _start_server(pipe)
    assert connected.wait(timeout=5.0)
    result = []
    stopper = threading.Thread(
        target=lambda: result.append(
            pipe.stop_and_join(
                timeout_seconds=2.0,
                listener_thread=listener,
            )
        )
    )
    stopper.start()
    with pipe._condition:
        assert pipe._condition.wait_for(
            lambda: pipe._state == "STOPPING",
            timeout=2.0,
        )
    release_register.set()
    stopper.join(timeout=2.0)
    listener.join(timeout=1.0)

    assert stopper.is_alive() is False
    assert listener.is_alive() is False
    assert result == [True]
    assert errors == []
    with pipe._condition:
        assert pipe._connections == {}


def test_thread_start_failure_closes_accepted_handle_and_exits_listener(
    monkeypatch,
):
    name = f"RemoteAgent.Test.ThreadStartFailure.{uuid4().hex}"
    connect_waiting = threading.Event()
    release_connect = threading.Event()

    def before_connect():
        connect_waiting.set()
        assert release_connect.wait(timeout=5.0)

    pipe = ConfirmableNamedPipe(name, before_connect=before_connect)
    listener, errors = _start_server(pipe)
    assert connect_waiting.wait(timeout=2.0)

    class StartFailureThread:
        def __init__(self, **_kwargs):
            self._target = None

        def start(self):
            raise RuntimeError("thread start failed")

        def is_alive(self):
            return False

    monkeypatch.setattr(ipc_module.threading, "Thread", StartFailureThread)
    kernel32, client = _open_client(pipe.path)
    release_connect.set()
    try:
        listener.join(timeout=2.0)
    finally:
        _close_client(kernel32, client)
        monkeypatch.undo()

    assert listener.is_alive() is False
    assert len(errors) == 1
    assert isinstance(errors[0], RuntimeError)
    with pipe._condition:
        assert pipe._connections == {}


def test_listener_thread_can_stop_itself_without_self_join():
    name = f"RemoteAgent.Test.SelfClose.{uuid4().hex}"
    self_result = []

    class SelfClosePipe(ConfirmableNamedPipe):
        def _connect_overlapped(self, handle):
            self_result.append(
                self.stop_and_join(
                    timeout_seconds=1.0,
                    listener_thread=threading.current_thread(),
                )
            )
            return False

    pipe = SelfClosePipe(name)
    listener, errors = _start_server(pipe)
    listener.join(timeout=2.0)

    assert self_result == [False]
    assert listener.is_alive() is False
    assert errors == []
    assert pipe.stop_and_join(
        timeout_seconds=1.0,
        listener_thread=listener,
    ) is True


def test_pending_overlapped_read_is_cancelled_by_stop():
    name = f"RemoteAgent.Test.PendingRead.{uuid4().hex}"
    pipe = ConfirmableNamedPipe(name)
    listener, errors = _start_server(pipe)
    kernel32, client = _open_client(pipe.path)
    try:
        with pipe._condition:
            assert pipe._condition.wait_for(
                lambda: bool(pipe._connections),
                timeout=2.0,
            )
        assert pipe.stop_and_join(
            timeout_seconds=2.0,
            listener_thread=listener,
        ) is True
    finally:
        _close_client(kernel32, client)
    listener.join(timeout=1.0)
    assert listener.is_alive() is False
    assert errors == []


def test_pending_overlapped_write_is_cancelled_by_stop():
    name = f"RemoteAgent.Test.PendingWrite.{uuid4().hex}"
    write_entered = threading.Event()

    class WriteProbePipe(ConfirmableNamedPipe):
        def _write_message(self, handle, data):
            write_entered.set()
            return super()._write_message(handle, data)

    pipe = WriteProbePipe(name)
    listener, errors = _start_server(
        pipe,
        handler=lambda _payload, _pid: {"data": "x" * 200_000},
    )
    kernel32, client = _open_client(pipe.path)
    try:
        data = b"{}"
        written = wintypes.DWORD()
        kernel32.WriteFile.argtypes = [
            wintypes.HANDLE,
            ctypes.c_void_p,
            wintypes.DWORD,
            ctypes.POINTER(wintypes.DWORD),
            ctypes.c_void_p,
        ]
        kernel32.WriteFile.restype = wintypes.BOOL
        assert kernel32.WriteFile(
            client,
            data,
            len(data),
            ctypes.byref(written),
            None,
        )
        assert write_entered.wait(timeout=2.0)
        assert pipe.stop_and_join(
            timeout_seconds=2.0,
            listener_thread=listener,
        ) is True
    finally:
        _close_client(kernel32, client)
    listener.join(timeout=1.0)
    assert listener.is_alive() is False
    assert errors == []


def test_overlapped_pipe_roundtrip_and_repeated_close():
    name = f"RemoteAgent.Test.Roundtrip.{uuid4().hex}"
    pipe = ConfirmableNamedPipe(name)
    listener, errors = _start_server(
        pipe,
        handler=lambda payload, _pid: {"echo": payload["value"]},
    )
    from backend.process.ipc import named_pipe_request

    response = named_pipe_request(name, {"value": "ok"})
    assert response == {"ok": True, "result": {"echo": "ok"}}
    assert pipe.stop_and_join(
        timeout_seconds=2.0,
        listener_thread=listener,
    ) is True
    assert pipe.stop_and_join(
        timeout_seconds=2.0,
        listener_thread=listener,
    ) is True
    listener.join(timeout=1.0)
    assert errors == []
