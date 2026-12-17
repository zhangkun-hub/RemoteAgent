import ctypes

from backend.process.ipc import _open_named_pipe


INVALID_HANDLE = ctypes.c_void_p(-1).value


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


def test_exhausts_retries_with_file_not_found():
    kernel32 = FakeKernel32(wait_results=[False] * 4, create_results=[], errors=[2, 2, 2, 2])
    handle, error = _open_named_pipe(kernel32, r"\\.\pipe\test", retries=3, backoff=0)
    assert handle is None and error == 2
    assert kernel32.wait_calls == 4


def test_does_not_retry_non_transient_error():
    # A Supervisor that has actually died/misbehaved must not be masked.
    kernel32 = FakeKernel32(wait_results=[False], create_results=[], errors=[5])
    handle, error = _open_named_pipe(kernel32, r"\\.\pipe\test", retries=3, backoff=0)
    assert handle is None and error == 5
    assert kernel32.wait_calls == 1
