from __future__ import annotations

import os
from pathlib import Path
import subprocess
import sys
import threading
import time
from uuid import uuid4

import pytest

import backend.process.windows_mutex as lease_module
from backend.process.windows_mutex import (
    PARENT_LEASE_NAME,
    LeaseErrorCode,
    LeaseScope,
    LeaseState,
    WindowsNamedLeaseError,
    _CtypesKernel32Backend,
    acquire_parent_lease,
    acquire_worker_lease,
    worker_lease_name,
)


class FakeKernel32Function:
    def __init__(self, callback):
        self.callback = callback
        self.argtypes = None
        self.restype = None

    def __call__(self, *args):
        return self.callback(*args)


class FakeBackend:
    def __init__(self, create_results=None, close_results=None):
        self.create_results = list(
            create_results or [(101, 0)]
        )
        self.close_results = list(close_results or [True])
        self.create_calls = []
        self.close_calls = []

    def create_mutex(self, name, *, pending_owner):
        self.create_calls.append(name)
        handle, error = self.create_results.pop(0)
        if handle is not None:
            try:
                pending_owner._adopt_handle(handle)
            except BaseException as adoption_error:
                closed = False
                try:
                    closed = self.close_handle(handle)
                except BaseException:
                    closed = False
                if closed:
                    pending_owner._mark_closed()
                else:
                    pending_owner._mark_close_failed(
                        handle=handle,
                        error_code=(
                            LeaseErrorCode
                            .LEASE_CONFLICT_HANDLE_CLOSE_FAILED
                        ),
                    )
                    setattr(
                        adoption_error,
                        "uncertain_lease",
                        pending_owner,
                    )
                raise
        return error

    def close_handle(self, handle):
        self.close_calls.append(handle)
        result = self.close_results.pop(0)
        if isinstance(result, BaseException):
            raise result
        return result


class ObservableLock:
    def __init__(self):
        self._lock = threading.Lock()
        self.waiting = threading.Event()

    def __enter__(self):
        if not self._lock.acquire(blocking=False):
            self.waiting.set()
            self._lock.acquire()
        return self

    def __exit__(self, exc_type, exc, traceback):
        self._lock.release()
        return False


def test_parent_and_worker_names_are_local_and_generation_independent():
    connector_id = uuid4()
    generation = uuid4()
    first = worker_lease_name(connector_id)
    second = worker_lease_name(connector_id)

    assert PARENT_LEASE_NAME == (
        "Local\\RemoteAgent.ConnectorSupervisor.Singleton"
    )
    assert first == second
    assert first.startswith(
        "Local\\RemoteAgent.ConnectorWorker."
    )
    assert str(connector_id) in first
    assert str(generation) not in first
    assert PARENT_LEASE_NAME != first
    assert not first.startswith("Global\\")


def test_global_and_invalid_names_are_rejected_before_win32():
    backend = FakeBackend()
    with pytest.raises(WindowsNamedLeaseError) as raised:
        lease_module._acquire_lease(
            name="Global\\RemoteAgent.Test",
            scope=LeaseScope.PARENT,
            backend=backend,
        )
    assert raised.value.error_code is LeaseErrorCode.LEASE_INVALID_NAME
    assert raised.value.cleanup_confirmed is True
    assert backend.create_calls == []


@pytest.mark.parametrize(
    "name",
    [
        "Local\\RemoteAgent.Bad\x00Name",
        "Local\\RemoteAgent.TooLong" + "x" * 190,
        "Local\\RemoteAgent.Bad\\Nested",
        "Local\\RemoteAgent.Bad/Name",
    ],
)
def test_nul_overlong_and_illegal_names_are_rejected(name):
    backend = FakeBackend()
    with pytest.raises(WindowsNamedLeaseError) as raised:
        lease_module._acquire_lease(
            name=name,
            scope=LeaseScope.PARENT,
            backend=backend,
        )
    assert raised.value.error_code is LeaseErrorCode.LEASE_INVALID_NAME
    assert backend.create_calls == []


def test_worker_name_rejects_non_uuid_connector():
    with pytest.raises(WindowsNamedLeaseError) as raised:
        worker_lease_name("not-a-uuid")
    assert raised.value.error_code is LeaseErrorCode.LEASE_INVALID_NAME


def test_new_lease_succeeds_and_records_worker_metadata():
    connector_id = uuid4()
    generation = uuid4()
    backend = FakeBackend(create_results=[(0x1234, 0)])
    lease = acquire_worker_lease(
        connector_id=connector_id,
        worker_generation=generation,
        backend=backend,
    )

    assert lease.state is LeaseState.OPEN
    assert lease.is_open is True
    assert lease.handle == 0x1234
    assert lease.scope is LeaseScope.WORKER
    assert lease.connector_id == connector_id
    assert lease.generation == generation
    assert backend.create_calls == [worker_lease_name(connector_id)]


def test_ctypes_backend_clears_last_error_before_create():
    events = []

    def set_last_error(value):
        events.append(("set", value))

    def get_last_error():
        events.append(("get", None))
        return 0

    def create_mutex(*_args):
        events.append(("create", None))
        return 202

    class Kernel32:
        CreateMutexW = FakeKernel32Function(create_mutex)
        CloseHandle = FakeKernel32Function(lambda *_args: True)

    backend = _CtypesKernel32Backend(
        Kernel32(),
        set_last_error=set_last_error,
        get_last_error=get_last_error,
    )
    lease = acquire_parent_lease(backend=backend)
    assert lease.is_open
    assert events == [
        ("set", 0),
        ("create", None),
        ("get", None),
    ]


def _post_create_failure_backend(error, *, close_success):
    closed = []

    class Kernel32:
        CreateMutexW = FakeKernel32Function(
            lambda *_args: 777
        )
        CloseHandle = FakeKernel32Function(
            lambda handle: closed.append(int(handle.value)) or close_success
        )

    def fail_get():
        raise error

    backend = _CtypesKernel32Backend(
        Kernel32(),
        set_last_error=lambda _value: None,
        get_last_error=fail_get,
    )
    return backend, closed


def test_native_create_then_runtime_error_closes_handle_once():
    backend, closed = _post_create_failure_backend(
        RuntimeError("post-create failure"),
        close_success=True,
    )
    with pytest.raises(RuntimeError, match="post-create failure"):
        acquire_parent_lease(backend=backend)
    assert closed == [777]


def test_native_create_then_runtime_error_close_failure_is_not_confirmed():
    backend, closed = _post_create_failure_backend(
        RuntimeError("post-create failure"),
        close_success=False,
    )
    with pytest.raises(WindowsNamedLeaseError) as raised:
        acquire_parent_lease(backend=backend)
    assert raised.value.error_code is (
        LeaseErrorCode.LEASE_CONFLICT_HANDLE_CLOSE_FAILED
    )
    assert raised.value.cleanup_confirmed is False
    assert raised.value.uncertain_lease is not None
    assert raised.value.uncertain_lease.handle == 777
    assert closed == [777]


def test_native_create_then_keyboard_interrupt_propagates_after_close_once():
    backend, closed = _post_create_failure_backend(
        KeyboardInterrupt(),
        close_success=True,
    )
    with pytest.raises(KeyboardInterrupt):
        acquire_parent_lease(backend=backend)
    assert closed == [777]


def test_native_create_then_keyboard_interrupt_close_failure_keeps_owner():
    backend, closed = _post_create_failure_backend(
        KeyboardInterrupt(),
        close_success=False,
    )
    with pytest.raises(KeyboardInterrupt) as raised:
        acquire_parent_lease(backend=backend)
    uncertain = getattr(raised.value, "uncertain_lease", None)
    assert uncertain is not None
    assert uncertain.handle == 777
    assert uncertain.state is LeaseState.CLOSE_FAILED
    assert closed == [777]


def test_existing_mutex_conflict_closes_duplicate_handle():
    backend = FakeBackend(
        create_results=[(505, 183)],
        close_results=[True],
    )
    with pytest.raises(WindowsNamedLeaseError) as raised:
        acquire_parent_lease(backend=backend)

    assert raised.value.error_code is LeaseErrorCode.LEASE_ALREADY_EXISTS
    assert raised.value.cleanup_confirmed is True
    assert raised.value.uncertain_lease is None
    assert backend.close_calls == [505]


def test_existing_conflict_handle_close_failure_transfers_ownership():
    backend = FakeBackend(
        create_results=[(505, 183)],
        close_results=[False],
    )
    with pytest.raises(WindowsNamedLeaseError) as raised:
        acquire_parent_lease(backend=backend)

    error = raised.value
    assert error.error_code is (
        LeaseErrorCode.LEASE_CONFLICT_HANDLE_CLOSE_FAILED
    )
    assert error.cleanup_confirmed is False
    uncertain = error.uncertain_lease
    assert uncertain is not None
    assert uncertain.handle == 505
    assert uncertain.state is LeaseState.CLOSE_FAILED
    assert uncertain.last_error_code is (
        LeaseErrorCode.LEASE_CONFLICT_HANDLE_CLOSE_FAILED
    )
    assert uncertain.close_checked() is False
    assert backend.close_calls == [505]


def test_owner_initialization_failure_happens_before_create_mutex(
    monkeypatch,
):
    backend = FakeBackend(create_results=[(505, 0)])

    def fail_owner(**_kwargs):
        raise RuntimeError("owner initialization failed")

    monkeypatch.setattr(
        lease_module,
        "WindowsNamedLease",
        fail_owner,
    )
    with pytest.raises(RuntimeError, match="owner initialization failed"):
        acquire_parent_lease(backend=backend)
    assert backend.create_calls == []
    assert backend.close_calls == []


def test_post_create_handle_adoption_failure_closes_once_and_preserves_error(
    monkeypatch,
):
    class AdoptionError(RuntimeError):
        pass

    backend = FakeBackend(
        create_results=[(909, 0)],
        close_results=[True],
    )
    def fail_adopt(self, handle):
        raise AdoptionError("adoption failed")

    monkeypatch.setattr(
        lease_module.WindowsNamedLease,
        "_adopt_handle",
        fail_adopt,
    )
    with pytest.raises(AdoptionError, match="adoption failed"):
        acquire_parent_lease(backend=backend)
    assert backend.close_calls == [909]


def test_post_create_adoption_failure_close_failure_transfers_uncertain_owner(
    monkeypatch,
):
    backend = FakeBackend(
        create_results=[(909, 0)],
        close_results=[False],
    )

    def fail_adopt(self, handle):
        raise RuntimeError("adoption failed")

    monkeypatch.setattr(
        lease_module.WindowsNamedLease,
        "_adopt_handle",
        fail_adopt,
    )
    with pytest.raises(WindowsNamedLeaseError) as raised:
        acquire_parent_lease(backend=backend)

    assert raised.value.error_code is (
        LeaseErrorCode.LEASE_CONFLICT_HANDLE_CLOSE_FAILED
    )
    assert raised.value.cleanup_confirmed is False
    assert raised.value.uncertain_lease is not None
    assert raised.value.uncertain_lease.handle == 909
    assert raised.value.uncertain_lease.state is LeaseState.CLOSE_FAILED
    assert backend.close_calls == [909]
    assert raised.value.uncertain_lease.close_checked() is False
    assert backend.close_calls == [909]


def test_post_create_base_exception_close_failure_propagates_with_owner(
    monkeypatch,
):
    class AdoptionAbort(KeyboardInterrupt):
        pass

    backend = FakeBackend(
        create_results=[(909, 0)],
        close_results=[False],
    )

    def fail_adopt(self, handle):
        raise AdoptionAbort()

    monkeypatch.setattr(
        lease_module.WindowsNamedLease,
        "_adopt_handle",
        fail_adopt,
    )
    with pytest.raises(AdoptionAbort) as raised:
        acquire_parent_lease(backend=backend)

    uncertain = getattr(raised.value, "uncertain_lease", None)
    assert uncertain is not None
    assert uncertain.handle == 909
    assert uncertain.state is LeaseState.CLOSE_FAILED
    assert backend.close_calls == [909]


def test_create_mutex_base_exception_is_not_converted(monkeypatch):
    class CreateAbort(KeyboardInterrupt):
        pass

    backend = FakeBackend()

    def abort_create(_name, *, pending_owner):
        raise CreateAbort()

    backend.create_mutex = abort_create
    with pytest.raises(CreateAbort):
        acquire_parent_lease(backend=backend)
    assert backend.close_calls == []


def test_duplicate_handle_failure_reuses_preallocated_uncertain_owner(
    monkeypatch,
):
    created = []
    original_lease = lease_module.WindowsNamedLease

    def tracking_lease(**kwargs):
        owner = original_lease(**kwargs)
        created.append(owner)
        return owner

    monkeypatch.setattr(
        lease_module,
        "WindowsNamedLease",
        tracking_lease,
    )
    backend = FakeBackend(
        create_results=[(505, 183)],
        close_results=[False],
    )
    with pytest.raises(WindowsNamedLeaseError) as raised:
        acquire_parent_lease(backend=backend)

    assert len(created) == 1
    assert raised.value.uncertain_lease is created[0]
    assert backend.close_calls == [505]


def test_object_type_conflict_and_other_create_failures_are_distinct():
    type_backend = FakeBackend(create_results=[(None, 6)])
    with pytest.raises(WindowsNamedLeaseError) as type_error:
        acquire_parent_lease(backend=type_backend)
    assert type_error.value.error_code is (
        LeaseErrorCode.LEASE_OBJECT_TYPE_CONFLICT
    )
    assert type_error.value.cleanup_confirmed is True

    create_backend = FakeBackend(create_results=[(None, 5)])
    with pytest.raises(WindowsNamedLeaseError) as create_error:
        acquire_parent_lease(backend=create_backend)
    assert create_error.value.error_code is (
        LeaseErrorCode.LEASE_CREATE_FAILED
    )
    assert create_error.value.cleanup_confirmed is True


def test_lease_close_success_is_idempotent():
    backend = FakeBackend(
        create_results=[(101, 0)],
        close_results=[True],
    )
    lease = acquire_parent_lease(backend=backend)
    assert lease.close_checked() is True
    assert lease.state is LeaseState.CLOSED
    assert lease.handle is None
    assert lease.last_error_code is None
    assert lease.close_checked() is True
    assert backend.close_calls == [101]


def test_lease_close_failure_retains_handle_and_never_retries():
    backend = FakeBackend(
        create_results=[(101, 0)],
        close_results=[False],
    )
    lease = acquire_parent_lease(backend=backend)

    assert lease.close_checked() is False
    assert lease.state is LeaseState.CLOSE_FAILED
    assert lease.handle == 101
    assert lease.last_error_code is LeaseErrorCode.LEASE_CLOSE_FAILED
    assert lease.close_checked() is False
    assert backend.close_calls == [101]


def test_close_base_exception_marks_failed_and_propagates_without_retry():
    class CloseAbort(KeyboardInterrupt):
        pass

    backend = FakeBackend(
        create_results=[(101, 0)],
        close_results=[CloseAbort()],
    )
    lease = acquire_parent_lease(backend=backend)
    with pytest.raises(CloseAbort) as raised:
        lease.close_checked()

    assert raised.value.uncertain_lease is lease
    assert lease.state is LeaseState.CLOSE_FAILED
    assert lease.handle == 101
    assert lease.close_checked() is False
    assert backend.close_calls == [101]


def _assert_concurrent_close_once(*, close_result):
    backend = FakeBackend(
        create_results=[(101, 0)],
        close_results=[close_result],
    )
    lease = acquire_parent_lease(backend=backend)
    observable_lock = ObservableLock()
    lease._lock = observable_lock
    entered = threading.Event()
    release = threading.Event()

    def close_handle(handle):
        backend.close_calls.append(handle)
        entered.set()
        assert release.wait(timeout=2.0)
        return close_result

    backend.close_handle = close_handle
    first_result = []
    second_result = []
    first = threading.Thread(
        target=lambda: first_result.append(lease.close_checked())
    )
    second = threading.Thread(
        target=lambda: second_result.append(lease.close_checked())
    )
    first.start()
    assert entered.wait(timeout=2.0)
    second.start()
    assert observable_lock.waiting.wait(timeout=2.0)
    release.set()
    first.join(timeout=2.0)
    second.join(timeout=2.0)

    assert first.is_alive() is False
    assert second.is_alive() is False
    assert backend.close_calls == [101]
    return first_result, second_result, lease


def test_concurrent_close_success_calls_win32_once():
    first, second, lease = _assert_concurrent_close_once(
        close_result=True
    )
    assert first == [True]
    assert second == [True]
    assert lease.state is LeaseState.CLOSED
    assert lease.handle is None


def test_concurrent_close_failure_does_not_retry():
    first, second, lease = _assert_concurrent_close_once(
        close_result=False
    )
    assert first == [False]
    assert second == [False]
    assert lease.state is LeaseState.CLOSE_FAILED
    assert lease.handle == 101


def test_non_windows_default_backend_fails_and_injected_mock_works(
    monkeypatch,
):
    monkeypatch.setattr(lease_module.os, "name", "posix")
    with pytest.raises(WindowsNamedLeaseError) as raised:
        acquire_parent_lease()
    assert raised.value.error_code is (
        LeaseErrorCode.WINDOWS_API_UNSUPPORTED
    )

    backend = FakeBackend(create_results=[(7, 0)])
    lease = acquire_parent_lease(backend=backend)
    assert lease.is_open
    assert lease.handle == 7


def _wait_for(path: Path, timeout: float = 5.0) -> str:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists():
            return path.read_text(encoding="ascii")
        time.sleep(0.01)
    raise AssertionError(f"timed out waiting for {path.name}")


def _python(args, **kwargs):
    return subprocess.Popen(
        [sys.executable, "-c", *args],
        cwd=str(Path(__file__).resolve().parents[1]),
        **kwargs,
    )


@pytest.mark.skipif(
    os.name != "nt",
    reason="real Windows named lease verification requires Windows",
)
def test_windows_cross_process_conflict_normal_release_and_force_kill(
    tmp_path,
):
    connector_id = uuid4()
    generation = uuid4()
    ready = tmp_path / "ready"
    holder_code = (
        "import sys,time,uuid;"
        "from backend.process.windows_mutex import acquire_worker_lease;"
        "lease=acquire_worker_lease("
        "connector_id=uuid.UUID(sys.argv[1]),"
        "worker_generation=uuid.uuid4());"
        "open(sys.argv[2],'w').write('ready');"
        "time.sleep(30)"
    )
    holder = _python(
        [holder_code, str(connector_id), str(ready)]
    )
    try:
        assert _wait_for(ready) == "ready"
        with pytest.raises(WindowsNamedLeaseError) as conflict:
            acquire_worker_lease(
                connector_id=connector_id,
                worker_generation=generation,
            )
        assert conflict.value.error_code is (
            LeaseErrorCode.LEASE_ALREADY_EXISTS
        )
        assert conflict.value.cleanup_confirmed is True

        holder.kill()
        holder.wait(timeout=5.0)
        lease = acquire_worker_lease(
            connector_id=connector_id,
            worker_generation=uuid4(),
        )
    finally:
        if holder.poll() is None:
            holder.kill()
            holder.wait(timeout=5.0)

    assert lease.close_checked() is True

    released = tmp_path / "released"
    release_code = (
        "import sys,uuid;"
        "from backend.process.windows_mutex import acquire_worker_lease;"
        "lease=acquire_worker_lease("
        "connector_id=uuid.UUID(sys.argv[1]),"
        "worker_generation=uuid.uuid4());"
        "open(sys.argv[2],'w').write("
        "str(lease.close_checked()).lower());"
    )
    child = _python([release_code, str(connector_id), str(released)])
    assert child.wait(timeout=5.0) == 0
    assert _wait_for(released) == "true"
    lease = acquire_worker_lease(
        connector_id=connector_id,
        worker_generation=uuid4(),
    )
    assert lease.close_checked() is True


@pytest.mark.skipif(
    os.name != "nt",
    reason="real Windows named lease verification requires Windows",
)
def test_windows_cross_process_competition_has_one_winner(tmp_path):
    connector_id = uuid4()
    go_file = tmp_path / "go"
    processes = []
    results = []
    count = 4
    code = (
        "import sys,time,uuid;"
        "from backend.process.windows_mutex import "
        "acquire_worker_lease,WindowsNamedLeaseError;"
        "open(sys.argv[2],'w').write('ready');"
        "\nwhile True:"
        "\n import os"
        "\n if os.path.exists(sys.argv[3]): break"
        "\n time.sleep(0.005)"
        "\ntry:"
        "\n lease=acquire_worker_lease("
        "connector_id=uuid.UUID(sys.argv[1]),"
        "worker_generation=uuid.uuid4())"
        "\n open(sys.argv[4],'w').write('winner')"
        "\n time.sleep(30)"
        "\nexcept WindowsNamedLeaseError as error:"
        "\n open(sys.argv[4],'w').write(error.error_code.value)"
    )
    try:
        for index in range(count):
            ready = tmp_path / f"ready-{index}"
            result = tmp_path / f"result-{index}"
            results.append(result)
            processes.append(
                _python(
                    [
                        code,
                        str(connector_id),
                        str(ready),
                        str(go_file),
                        str(result),
                    ]
                )
            )
        for index in range(count):
            assert _wait_for(
                tmp_path / f"ready-{index}"
            ) == "ready"
        go_file.write_text("go", encoding="ascii")
        outcomes = [_wait_for(path) for path in results]
    finally:
        for process in processes:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=5.0)

    assert outcomes.count("winner") == 1
    assert outcomes.count("lease_already_exists") == count - 1


@pytest.mark.skipif(
    os.name != "nt",
    reason="real Windows named lease verification requires Windows",
)
def test_windows_same_name_event_reports_object_type_conflict(tmp_path):
    import ctypes
    from ctypes import wintypes

    connector_id = uuid4()
    name = worker_lease_name(connector_id)
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.CreateEventW.argtypes = [
        ctypes.c_void_p,
        wintypes.BOOL,
        wintypes.BOOL,
        wintypes.LPCWSTR,
    ]
    kernel32.CreateEventW.restype = wintypes.HANDLE
    kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
    event_handle = kernel32.CreateEventW(None, False, False, name)
    assert event_handle
    try:
        with pytest.raises(WindowsNamedLeaseError) as raised:
            acquire_worker_lease(
                connector_id=connector_id,
                worker_generation=uuid4(),
            )
        assert raised.value.error_code is (
            LeaseErrorCode.LEASE_OBJECT_TYPE_CONFLICT
        )
        assert raised.value.cleanup_confirmed is True
    finally:
        kernel32.CloseHandle(event_handle)


@pytest.mark.skipif(
    os.name != "nt",
    reason="real Windows named lease verification requires Windows",
)
def test_windows_different_connectors_can_hold_leases_concurrently():
    first = acquire_worker_lease(
        connector_id=uuid4(),
        worker_generation=uuid4(),
    )
    second = acquire_worker_lease(
        connector_id=uuid4(),
        worker_generation=uuid4(),
    )
    try:
        assert first.is_open
        assert second.is_open
        assert first.name != second.name
    finally:
        assert first.close_checked() is True
        assert second.close_checked() is True
