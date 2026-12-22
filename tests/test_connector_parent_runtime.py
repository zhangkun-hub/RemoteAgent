from __future__ import annotations

from pathlib import Path
import threading
from uuid import UUID, uuid4

import pytest
from sqlalchemy.dialects import sqlite

import backend.channels.parent_runtime as parent_runtime_module
from backend.channels.connector_supervisor import (
    ConnectorSupervisorSnapshot,
    ConnectorSupervisorState,
)
from backend.channels.parent_runtime import (
    ConnectorParentRuntime,
    ConnectorParentRuntimeError,
    ConnectorParentRuntimeState,
)
from backend.process.windows_mutex import (
    LeaseErrorCode,
    WindowsNamedLeaseError,
)
from backend.settings import Settings


class StartAbort(BaseException):
    pass


class StopAbort(BaseException):
    pass


class LeaseCloseAbort(BaseException):
    pass


class CleanupAbort(BaseException):
    pass


class FakeLease:
    def __init__(
        self,
        *,
        close_result=True,
        close_error=None,
        log=None,
    ):
        self.close_result = close_result
        self.close_error = close_error
        self.log = log if log is not None else []
        self.close_calls = 0

    def close_checked(self):
        self.close_calls += 1
        self.log.append("lease_close")
        if self.close_error is not None:
            raise self.close_error
        return self.close_result


class FakeScalarResult:
    def __init__(self, rows):
        self._rows = list(rows)

    def all(self):
        return list(self._rows)


class FakeSession:
    def __init__(self, owner):
        self.owner = owner

    def __enter__(self):
        self.owner.entered += 1
        self.owner.log.append("db_enter")
        return self

    def __exit__(self, exc_type, exc, traceback):
        self.owner.exited += 1
        self.owner.log.append("db_exit")
        return False

    def scalars(self, statement):
        self.owner.statements.append(statement)
        if self.owner.query_error is not None:
            raise self.owner.query_error
        return FakeScalarResult(self.owner.rows)


class FakeSessionFactory:
    def __init__(self, rows=(), *, log=None, query_error=None):
        self.rows = list(rows)
        self.log = log if log is not None else []
        self.query_error = query_error
        self.created = 0
        self.entered = 0
        self.exited = 0
        self.statements = []

    def __call__(self):
        self.created += 1
        return FakeSession(self)


def _supervisor_snapshot(
    connector_id,
    state,
    *,
    cleanup_confirmed,
    failure_code=None,
):
    return ConnectorSupervisorSnapshot(
        connector_id=connector_id,
        generation=uuid4(),
        state=state,
        failure_code=failure_code,
        cleanup_confirmed=cleanup_confirmed,
        state_history=(state,),
    )


class FakeSupervisor:
    def __init__(self, *, log=None):
        self.log = log if log is not None else []
        self.started = []
        self.stopped = []
        self.polled = []
        self.start_errors = {}
        self.start_states = {}
        self.stop_errors = {}
        self.stop_states = {}
        self.cleanup_unconfirmed = set()
        self.snapshot_errors = {}
        self.global_snapshot_error = None
        self.poll_error = None
        self.poll_event = None
        self.poll_event_at = 1
        self.stop_hooks = {}
        self._snapshots = {}

    def _record(
        self,
        connector_id,
        state,
        *,
        cleanup_confirmed,
        failure_code=None,
    ):
        self._snapshots[connector_id] = _supervisor_snapshot(
            connector_id,
            state,
            cleanup_confirmed=cleanup_confirmed,
            failure_code=failure_code,
        )

    def start_worker(self, connector_id):
        self.started.append(connector_id)
        self.log.append(f"start:{connector_id}")
        error = self.start_errors.get(connector_id)
        if error is not None:
            if not isinstance(error, Exception):
                raise error
            raise error
        state = self.start_states.get(
            connector_id,
            ConnectorSupervisorState.RUNNING,
        )
        cleanup = (
            state is ConnectorSupervisorState.STOPPED
            and connector_id not in self.cleanup_unconfirmed
        )
        self._record(
            connector_id,
            state,
            cleanup_confirmed=cleanup,
        )
        return state

    def stop_worker(self, connector_id):
        self.stopped.append(connector_id)
        self.log.append(f"stop:{connector_id}")
        hook = self.stop_hooks.get(connector_id)
        if hook is not None:
            hook()
        error = self.stop_errors.get(connector_id)
        if error is not None:
            raise error
        current = self._snapshots.get(connector_id)
        if (
            current is not None
            and current.state is ConnectorSupervisorState.QUARANTINED
        ):
            return current.state
        state = self.stop_states.get(
            connector_id,
            ConnectorSupervisorState.STOPPED,
        )
        cleanup = (
            state is ConnectorSupervisorState.STOPPED
            and connector_id not in self.cleanup_unconfirmed
        )
        self._record(
            connector_id,
            state,
            cleanup_confirmed=cleanup,
        )
        return state

    def poll_worker(self, connector_id):
        self.polled.append(connector_id)
        self.log.append(f"poll:{connector_id}")
        if (
            self.poll_event is not None
            and len(self.polled) >= self.poll_event_at
        ):
            self.poll_event.set()
        if self.poll_error is not None:
            raise self.poll_error
        snapshot = self._snapshots.get(connector_id)
        return (
            snapshot.state
            if snapshot is not None
            else ConnectorSupervisorState.STOPPED
        )

    def snapshot(self, connector_id):
        error = self.global_snapshot_error
        if error is None:
            error = self.snapshot_errors.get(connector_id)
        if error is not None:
            raise error
        snapshot = self._snapshots.get(connector_id)
        if snapshot is None:
            return _supervisor_snapshot(
                connector_id,
                ConnectorSupervisorState.STOPPED,
                cleanup_confirmed=True,
            )
        return snapshot


class FakeMonitorThread:
    def __init__(
        self,
        *,
        target=None,
        name=None,
        daemon=None,
        alive_after_join=False,
        join_error=None,
        is_alive_error=None,
        start_error=None,
        start_error_after_start=False,
        start_failed_before_native_thread=False,
    ):
        self.target = target
        self.name = name
        self.daemon = daemon
        self.ident = None
        self._alive = False
        self.alive_after_join = alive_after_join
        self.join_error = join_error
        self.is_alive_error = is_alive_error
        self.start_error = start_error
        self.start_error_after_start = start_error_after_start
        self.start_failed_before_native_thread = (
            start_failed_before_native_thread
        )
        self.join_calls = []

    def start(self):
        if self.start_error is not None:
            if self.start_error_after_start:
                self.ident = 1
                self._alive = True
            if self.start_failed_before_native_thread:
                self.start_failed_before_native_thread = True
            raise self.start_error
        self.ident = 1
        self._alive = True

    def join(self, timeout=None):
        self.join_calls.append(timeout)
        if self.join_error is not None:
            if not self.alive_after_join:
                self._alive = False
            raise self.join_error
        if not self.alive_after_join:
            self._alive = False

    def is_alive(self):
        if self.is_alive_error is not None:
            raise self.is_alive_error
        return self._alive


def _settings(*, enabled=True, poll_interval=60.0):
    database_path = Path.cwd() / "data" / "parent-runtime-test.sqlite"
    return Settings(
        _env_file=None,
        connector_runtime_enabled=enabled,
        connector_runtime_poll_interval_seconds=poll_interval,
        database_url=f"sqlite:///{database_path.as_posix()}",
        app_env="test",
        worker_adapter="mock",
        codex_sandbox="read-only",
    )


def _runtime(
    *,
    settings=None,
    lease=None,
    session=None,
    supervisor=None,
    controller=None,
    controller_factory=None,
    supervisor_factory=None,
    monitor_wait=None,
    thread_factory=None,
    monitor_join_timeout_seconds=5.0,
    log=None,
):
    log = log if log is not None else []
    lease = lease if lease is not None else FakeLease(log=log)
    session = (
        session
        if session is not None
        else FakeSessionFactory(log=log)
    )
    supervisor = (
        supervisor
        if supervisor is not None
        else FakeSupervisor(log=log)
    )
    controller = controller if controller is not None else object()

    def default_controller_factory(_settings):
        log.append("controller")
        return controller

    def default_supervisor_factory(_controller):
        log.append("supervisor")
        return supervisor

    runtime = ConnectorParentRuntime(
        settings or _settings(),
        session_factory=session,
        lease_factory=lambda: (log.append("lease"), lease)[1],
        controller_factory=(
            controller_factory or default_controller_factory
        ),
        supervisor_factory=(
            supervisor_factory or default_supervisor_factory
        ),
        monitor_wait=monitor_wait,
        thread_factory=thread_factory,
        monitor_join_timeout_seconds=monitor_join_timeout_seconds,
    )
    return runtime, lease, session, supervisor, log


class PollSchedule:
    def __init__(self, immediate_polls):
        self.remaining = immediate_polls
        self.calls = 0

    def __call__(self, stop_event, timeout):
        self.calls += 1
        if self.remaining > 0:
            self.remaining -= 1
            return False
        return stop_event.wait(timeout)


def _runtime_with_monitor_thread(
    monitor_thread,
    *,
    connector_ids=(),
    supervisor=None,
    lease=None,
    join_timeout=0.02,
    monitor_wait=None,
):
    supervisor = supervisor if supervisor is not None else FakeSupervisor()
    lease = lease if lease is not None else FakeLease()
    runtime, _lease, _session, _supervisor, _log = _runtime(
        session=FakeSessionFactory(connector_ids),
        supervisor=supervisor,
        lease=lease,
        monitor_wait=monitor_wait,
        thread_factory=lambda **_kwargs: monitor_thread,
        monitor_join_timeout_seconds=join_timeout,
    )
    return runtime, lease, supervisor


def test_disabled_runtime_does_not_acquire_query_or_construct():
    def unexpected():
        raise AssertionError("factory must not be called")

    runtime = ConnectorParentRuntime(
        Settings(_env_file=None, connector_runtime_enabled=False),
        session_factory=unexpected,
        lease_factory=unexpected,
        controller_factory=unexpected,
        supervisor_factory=unexpected,
    )
    snapshot = runtime.start()
    assert snapshot.state is ConnectorParentRuntimeState.STOPPED
    assert snapshot.cleanup_confirmed is True
    assert snapshot.connectors == ()
    assert runtime.snapshot() == snapshot
    assert runtime.stop() == snapshot


def test_start_order_filters_and_sorts_connectors_with_short_session():
    first = UUID("00000000-0000-0000-0000-000000000001")
    second = UUID("00000000-0000-0000-0000-000000000002")
    log = []
    session = FakeSessionFactory([second, first], log=log)
    supervisor = FakeSupervisor(log=log)
    controller_seen = []

    def controller_factory(_settings):
        log.append("controller")
        assert session.entered == session.exited == 1
        controller_seen.append(True)
        return object()

    runtime, lease, _session, _supervisor, _log = _runtime(
        session=session,
        supervisor=supervisor,
        controller_factory=controller_factory,
        log=log,
    )
    snapshot = runtime.start()

    assert snapshot.state is ConnectorParentRuntimeState.RUNNING
    assert lease.close_calls == 0
    assert controller_seen == [True]
    assert supervisor.started == [first, second]
    assert log[:4] == ["lease", "db_enter", "db_exit", "controller"]
    assert "supervisor" in log
    assert log.index("supervisor") < log.index(f"start:{first}")
    statement = session.statements[0]
    compiled = str(
        statement.compile(
            dialect=sqlite.dialect(),
            compile_kwargs={"literal_binds": True},
        )
    )
    assert "SELECT channel_connectors.id" in compiled
    assert "channel_connectors.channel_type = 'wecom'" in compiled
    assert "channel_connectors.enabled IS 1" in compiled
    assert "ORDER BY channel_connectors.id ASC" in compiled
    assert "secret_target" not in compiled
    assert "bot_id" not in compiled

    stopped = runtime.stop()
    assert stopped.state is ConnectorParentRuntimeState.STOPPED
    assert lease.close_calls == 1


def test_lease_conflict_does_not_query_database_or_construct_components():
    log = []
    error = WindowsNamedLeaseError(
        LeaseErrorCode.LEASE_ALREADY_EXISTS,
        cleanup_confirmed=True,
    )

    def lease_factory():
        log.append("lease")
        raise error

    def forbidden(*_args, **_kwargs):
        raise AssertionError("must not be called after lease conflict")

    runtime = ConnectorParentRuntime(
        _settings(),
        session_factory=forbidden,
        lease_factory=lease_factory,
        controller_factory=forbidden,
        supervisor_factory=forbidden,
    )
    with pytest.raises(ConnectorParentRuntimeError) as raised:
        runtime.start()

    snapshot = runtime.snapshot()
    assert raised.value.error_code == "parent_lease_conflict"
    assert raised.value.cleanup_confirmed is True
    assert snapshot.state is ConnectorParentRuntimeState.FAILED
    assert snapshot.cleanup_confirmed is True
    assert snapshot.failure_code == "parent_lease_conflict"
    assert snapshot.connectors == ()
    assert log == ["lease"]
    assert runtime.stop() == snapshot


def test_uncertain_parent_lease_is_retained_and_does_not_start_connectors():
    log = []
    uncertain = FakeLease(log=log)
    error = WindowsNamedLeaseError(
        LeaseErrorCode.LEASE_CONFLICT_HANDLE_CLOSE_FAILED,
        cleanup_confirmed=False,
        uncertain_lease=uncertain,
    )

    def forbidden(*_args, **_kwargs):
        raise AssertionError("must not be called with uncertain lease")

    runtime = ConnectorParentRuntime(
        _settings(),
        session_factory=forbidden,
        lease_factory=lambda: (_ for _ in ()).throw(error),
        controller_factory=forbidden,
        supervisor_factory=forbidden,
    )
    with pytest.raises(ConnectorParentRuntimeError) as raised:
        runtime.start()

    snapshot = runtime.snapshot()
    assert raised.value.error_code == (
        "parent_lease_acquisition_unconfirmed"
    )
    assert raised.value.cleanup_confirmed is False
    assert snapshot.state is (
        ConnectorParentRuntimeState.SHUTDOWN_UNCONFIRMED
    )
    assert snapshot.cleanup_confirmed is False
    assert runtime._parent_lease is uncertain
    assert uncertain.close_calls == 0
    assert runtime.stop() == snapshot
    assert uncertain.close_calls == 0


def test_database_query_failure_closes_lease_and_rolls_back():
    log = []
    error = RuntimeError("database unavailable")
    session = FakeSessionFactory(
        log=log,
        query_error=error,
    )
    supervisor = FakeSupervisor(log=log)
    runtime, lease, _session, _supervisor, _log = _runtime(
        session=session,
        supervisor=supervisor,
        log=log,
    )
    controller_called = []

    def controller_factory(_settings):
        controller_called.append(True)
        return object()

    runtime._controller_factory = controller_factory
    with pytest.raises(ConnectorParentRuntimeError) as raised:
        runtime.start()

    snapshot = runtime.snapshot()
    assert raised.value.error_code == "connector_query_failed"
    assert raised.value.cleanup_confirmed is True
    assert snapshot.state is ConnectorParentRuntimeState.FAILED
    assert lease.close_calls == 1
    assert controller_called == []
    assert supervisor.started == []


def test_database_query_failure_with_unconfirmed_lease_close_retains_lease():
    lease = FakeLease(close_result=False)
    session = FakeSessionFactory(query_error=RuntimeError("db error"))
    runtime, _lease, _session, supervisor, _log = _runtime(
        lease=lease,
        session=session,
    )
    with pytest.raises(ConnectorParentRuntimeError) as raised:
        runtime.start()
    snapshot = runtime.snapshot()

    assert raised.value.error_code == "connector_query_failed"
    assert raised.value.cleanup_confirmed is False
    assert snapshot.state is (
        ConnectorParentRuntimeState.SHUTDOWN_UNCONFIRMED
    )
    assert snapshot.cleanup_confirmed is False
    assert runtime._parent_lease is lease
    assert runtime._supervisor is None
    assert lease.close_calls == 1


def test_controller_initialization_failure_closes_lease():
    lease = FakeLease()
    supervisor_called = []

    def controller_factory(_settings):
        raise RuntimeError("controller init failed")

    runtime, _lease, _session, _supervisor, _log = _runtime(
        lease=lease,
        controller_factory=controller_factory,
        supervisor_factory=lambda _controller: supervisor_called.append(True),
    )
    with pytest.raises(ConnectorParentRuntimeError) as raised:
        runtime.start()

    snapshot = runtime.snapshot()
    assert raised.value.error_code == "controller_initialization_failed"
    assert raised.value.cleanup_confirmed is True
    assert snapshot.state is ConnectorParentRuntimeState.FAILED
    assert lease.close_calls == 1
    assert supervisor_called == []


def test_supervisor_initialization_failure_closes_lease():
    lease = FakeLease()

    def supervisor_factory(_controller):
        raise RuntimeError("supervisor init failed")

    runtime, _lease, _session, _supervisor, _log = _runtime(
        lease=lease,
        supervisor_factory=supervisor_factory,
    )
    with pytest.raises(ConnectorParentRuntimeError) as raised:
        runtime.start()

    snapshot = runtime.snapshot()
    assert raised.value.error_code == "supervisor_initialization_failed"
    assert raised.value.cleanup_confirmed is True
    assert snapshot.state is ConnectorParentRuntimeState.FAILED
    assert lease.close_calls == 1


def test_single_connector_start_failure_is_isolated_and_not_retried():
    connector_ids = [uuid4(), uuid4(), uuid4()]
    session = FakeSessionFactory(connector_ids)
    supervisor = FakeSupervisor()
    supervisor.start_errors[connector_ids[1]] = RuntimeError("start failed")
    supervisor.poll_event = threading.Event()
    supervisor.poll_event_at = len(connector_ids)
    runtime, lease, _session, _supervisor, _log = _runtime(
        session=session,
        supervisor=supervisor,
        monitor_wait=PollSchedule(1),
    )
    snapshot = runtime.start()
    try:
        assert snapshot.state is ConnectorParentRuntimeState.RUNNING
        assert supervisor.started == sorted(connector_ids)
        failed = next(
            item
            for item in snapshot.connectors
            if item.connector_id == connector_ids[1]
        )
        assert failed.error_code == "connector_start_failed"
        assert supervisor.poll_event.wait(timeout=2.0)
        assert supervisor.started.count(connector_ids[1]) == 1
    finally:
        stopped = runtime.stop()
    assert stopped.state is ConnectorParentRuntimeState.STOPPED
    assert lease.close_calls == 1


def test_quarantined_connector_is_not_retried_and_blocks_lease_release():
    connector_id = uuid4()
    session = FakeSessionFactory([connector_id])
    supervisor = FakeSupervisor()
    supervisor.start_states[connector_id] = (
        ConnectorSupervisorState.QUARANTINED
    )
    supervisor.poll_event = threading.Event()
    runtime, lease, _session, _supervisor, _log = _runtime(
        session=session,
        supervisor=supervisor,
        monitor_wait=PollSchedule(1),
    )
    snapshot = runtime.start()
    try:
        assert snapshot.state is ConnectorParentRuntimeState.RUNNING
        assert supervisor.poll_event.wait(timeout=2.0)
        assert supervisor.started == [connector_id]
    finally:
        stopped = runtime.stop()

    assert stopped.state is (
        ConnectorParentRuntimeState.SHUTDOWN_UNCONFIRMED
    )
    assert stopped.cleanup_confirmed is False
    assert stopped.failure_code == "connector_cleanup_unconfirmed"
    assert stopped.connectors[0].supervisor_snapshot.state is (
        ConnectorSupervisorState.QUARANTINED
    )
    assert lease.close_calls == 0
    assert runtime._parent_lease is lease
    assert runtime._supervisor is supervisor


def test_repeated_start_is_rejected():
    runtime, lease, _session, _supervisor, _log = _runtime()
    runtime.start()
    try:
        with pytest.raises(ConnectorParentRuntimeError) as raised:
            runtime.start()
        assert raised.value.error_code == (
            "connector_parent_runtime_already_started"
        )
    finally:
        runtime.stop()
    assert lease.close_calls == 1


def test_stop_before_start_is_rejected():
    runtime, lease, _session, _supervisor, _log = _runtime()
    with pytest.raises(ConnectorParentRuntimeError) as raised:
        runtime.stop()
    assert raised.value.error_code == "connector_parent_runtime_not_started"
    assert lease.close_calls == 0


def test_normal_stop_releases_lease_after_all_connectors_clean():
    connector_ids = [uuid4(), uuid4()]
    log = []
    session = FakeSessionFactory(connector_ids, log=log)
    supervisor = FakeSupervisor(log=log)
    lease = FakeLease(log=log)
    runtime, _lease, _session, _supervisor, _log = _runtime(
        session=session,
        supervisor=supervisor,
        lease=lease,
        log=log,
    )
    runtime.start()
    stopped = runtime.stop()

    assert stopped.state is ConnectorParentRuntimeState.STOPPED
    assert stopped.cleanup_confirmed is True
    assert lease.close_calls == 1
    assert log.index(f"stop:{connector_ids[0]}") < log.index("lease_close")
    assert log.index(f"stop:{connector_ids[1]}") < log.index("lease_close")
    assert all(
        item.supervisor_snapshot.state is ConnectorSupervisorState.STOPPED
        and item.supervisor_snapshot.cleanup_confirmed is True
        for item in stopped.connectors
    )


def test_repeated_stop_is_idempotent_and_does_not_repeat_apis():
    connector_id = uuid4()
    supervisor = FakeSupervisor()
    lease = FakeLease()
    runtime, _lease, _session, _supervisor, _log = _runtime(
        session=FakeSessionFactory([connector_id]),
        supervisor=supervisor,
        lease=lease,
    )
    runtime.start()
    first = runtime.stop()
    second = runtime.stop()

    assert first == second
    assert first.state is ConnectorParentRuntimeState.STOPPED
    assert supervisor.stopped == [connector_id]
    assert lease.close_calls == 1


@pytest.mark.parametrize("mode", ["quarantined", "cleanup-false"])
def test_unconfirmed_connector_cleanup_blocks_lease_release(mode):
    connector_id = uuid4()
    supervisor = FakeSupervisor()
    lease = FakeLease()
    if mode == "quarantined":
        supervisor.stop_states[connector_id] = (
            ConnectorSupervisorState.QUARANTINED
        )
    else:
        supervisor.cleanup_unconfirmed.add(connector_id)
    controller = object()
    runtime, _lease, _session, _supervisor, _log = _runtime(
        session=FakeSessionFactory([connector_id]),
        controller=controller,
        supervisor=supervisor,
        lease=lease,
    )
    runtime.start()
    stopped = runtime.stop()

    assert stopped.state is (
        ConnectorParentRuntimeState.SHUTDOWN_UNCONFIRMED
    )
    assert stopped.cleanup_confirmed is False
    assert lease.close_calls == 0
    assert runtime._parent_lease is lease
    assert runtime._controller is controller
    assert runtime._supervisor is supervisor


def test_stop_worker_exception_still_attempts_other_connectors():
    connector_ids = [uuid4(), uuid4()]
    supervisor = FakeSupervisor()
    supervisor.stop_errors[connector_ids[0]] = RuntimeError("stop failed")
    lease = FakeLease()
    runtime, _lease, _session, _supervisor, _log = _runtime(
        session=FakeSessionFactory(connector_ids),
        supervisor=supervisor,
        lease=lease,
    )
    runtime.start()
    stopped = runtime.stop()

    assert supervisor.stopped == sorted(connector_ids)
    assert stopped.state is (
        ConnectorParentRuntimeState.SHUTDOWN_UNCONFIRMED
    )
    assert lease.close_calls == 0
    failed = next(
        item
        for item in stopped.connectors
        if item.connector_id == connector_ids[0]
    )
    clean = next(
        item
        for item in stopped.connectors
        if item.connector_id == connector_ids[1]
    )
    assert failed.error_code == "connector_stop_failed"
    assert clean.error_code is None
    assert clean.supervisor_snapshot.cleanup_confirmed is True


def test_snapshot_exception_during_shutdown_blocks_lease_release():
    connector_id = uuid4()
    supervisor = FakeSupervisor()
    lease = FakeLease()
    runtime, _lease, _session, _supervisor, _log = _runtime(
        session=FakeSessionFactory([connector_id]),
        supervisor=supervisor,
        lease=lease,
    )
    runtime.start()
    supervisor.global_snapshot_error = RuntimeError("snapshot failed")
    stopped = runtime.stop()

    assert stopped.state is (
        ConnectorParentRuntimeState.SHUTDOWN_UNCONFIRMED
    )
    assert lease.close_calls == 0
    assert stopped.connectors[0].error_code == "connector_snapshot_failed"
    assert runtime._parent_lease is lease


@pytest.mark.parametrize(
    ("close_result", "close_error"),
    [
        pytest.param(False, None, id="returns-false"),
        pytest.param(None, None, id="returns-none"),
        pytest.param(1, None, id="returns-truthy-non-bool"),
        pytest.param(True, RuntimeError("lease close failed"), id="raises"),
        pytest.param(True, LeaseCloseAbort(), id="base-exception"),
    ],
)
def test_parent_lease_close_failure_is_unconfirmed(
    close_result,
    close_error,
):
    connector_id = uuid4()
    lease = FakeLease(
        close_result=close_result,
        close_error=close_error,
    )
    runtime, _lease, _session, _supervisor, _log = _runtime(
        session=FakeSessionFactory([connector_id]),
        lease=lease,
    )
    runtime.start()
    if isinstance(close_error, BaseException) and not isinstance(
        close_error,
        Exception,
    ):
        with pytest.raises(type(close_error)):
            runtime.stop()
        stopped = runtime.snapshot()
    else:
        stopped = runtime.stop()

    assert stopped.state is (
        ConnectorParentRuntimeState.SHUTDOWN_UNCONFIRMED
    )
    assert stopped.cleanup_confirmed is False
    assert stopped.failure_code == "parent_lease_close_failed"
    assert lease.close_calls == 1
    assert runtime._parent_lease is lease
    assert runtime.stop() == stopped
    assert lease.close_calls == 1


def test_stop_worker_base_exception_continues_cleanup_and_propagates():
    connector_ids = [uuid4(), uuid4()]
    supervisor = FakeSupervisor()
    supervisor.stop_errors[connector_ids[0]] = StopAbort()
    lease = FakeLease()
    runtime, _lease, _session, _supervisor, _log = _runtime(
        session=FakeSessionFactory(connector_ids),
        supervisor=supervisor,
        lease=lease,
    )
    runtime.start()
    with pytest.raises(StopAbort):
        runtime.stop()

    snapshot = runtime.snapshot()
    assert supervisor.stopped == sorted(connector_ids)
    assert lease.close_calls == 0
    assert snapshot.state is (
        ConnectorParentRuntimeState.SHUTDOWN_UNCONFIRMED
    )
    assert snapshot.cleanup_confirmed is False
    assert runtime._parent_lease is lease
    assert runtime._supervisor is supervisor


def test_start_base_exception_rolls_back_and_preserves_original():
    first = UUID("00000000-0000-0000-0000-000000000001")
    second = UUID("00000000-0000-0000-0000-000000000002")
    connector_ids = [second, first]
    session = FakeSessionFactory(connector_ids)
    supervisor = FakeSupervisor()
    supervisor.start_errors[second] = StartAbort()
    lease = FakeLease()
    runtime, _lease, _session, _supervisor, _log = _runtime(
        session=session,
        supervisor=supervisor,
        lease=lease,
    )
    with pytest.raises(StartAbort):
        runtime.start()

    snapshot = runtime.snapshot()
    assert supervisor.started == [first, second]
    assert supervisor.stopped == [first, second]
    assert lease.close_calls == 1
    assert snapshot.state is ConnectorParentRuntimeState.FAILED
    assert snapshot.cleanup_confirmed is True


def test_database_query_base_exception_closes_lease_and_propagates():
    class QueryAbort(BaseException):
        pass

    lease = FakeLease()
    session = FakeSessionFactory(query_error=QueryAbort())
    runtime, _lease, _session, _supervisor, _log = _runtime(
        session=session,
        lease=lease,
    )
    with pytest.raises(QueryAbort):
        runtime.start()

    snapshot = runtime.snapshot()
    assert lease.close_calls == 1
    assert snapshot.state is ConnectorParentRuntimeState.FAILED
    assert snapshot.cleanup_confirmed is True


def test_start_during_closing_is_rejected_without_new_worker():
    connector_id = uuid4()
    stop_entered = threading.Event()
    release_stop = threading.Event()
    supervisor = FakeSupervisor()

    def block_stop():
        stop_entered.set()
        assert release_stop.wait(timeout=2.0)

    supervisor.stop_hooks[connector_id] = block_stop
    runtime, lease, _session, _supervisor, _log = _runtime(
        session=FakeSessionFactory([connector_id]),
        supervisor=supervisor,
    )
    runtime.start()
    result = []
    stop_thread = threading.Thread(
        target=lambda: result.append(runtime.stop())
    )
    stop_thread.start()
    try:
        assert stop_entered.wait(timeout=2.0)
        assert runtime.state is ConnectorParentRuntimeState.CLOSING
        with pytest.raises(ConnectorParentRuntimeError) as raised:
            runtime.start()
        assert raised.value.error_code == (
            "connector_parent_runtime_already_started"
        )
    finally:
        release_stop.set()
        stop_thread.join(timeout=2.0)

    assert stop_thread.is_alive() is False
    assert result[0].state is ConnectorParentRuntimeState.STOPPED
    assert supervisor.started == [connector_id]
    assert lease.close_calls == 1


def test_monitor_polls_periodically_and_stops_cleanly():
    connector_id = uuid4()
    supervisor = FakeSupervisor()
    supervisor.poll_event = threading.Event()
    supervisor.poll_event_at = 2
    runtime, lease, _session, _supervisor, _log = _runtime(
        session=FakeSessionFactory([connector_id]),
        supervisor=supervisor,
        monitor_wait=PollSchedule(2),
    )
    runtime.start()
    assert supervisor.poll_event.wait(timeout=2.0)
    monitor = runtime._monitor_thread
    assert monitor is not None
    running = runtime.snapshot()
    assert running.state is ConnectorParentRuntimeState.RUNNING
    assert running.monitor_alive is True
    assert running.monitor_degraded is False
    stopped = runtime.stop()
    assert monitor.is_alive() is False
    assert stopped.state is ConnectorParentRuntimeState.STOPPED
    assert len(supervisor.polled) >= 2
    polled_after_stop = len(supervisor.polled)
    assert lease.close_calls == 1
    assert len(supervisor.polled) == polled_after_stop


def test_stop_wakes_monitor_wait_event():
    connector_id = uuid4()
    supervisor = FakeSupervisor()
    runtime, lease, _session, _supervisor, _log = _runtime(
        settings=_settings(poll_interval=60.0),
        session=FakeSessionFactory([connector_id]),
        supervisor=supervisor,
    )
    runtime.start()
    monitor = runtime._monitor_thread
    assert monitor is not None
    assert monitor.is_alive() is True
    stopped = runtime.stop()
    assert monitor.is_alive() is False
    assert stopped.state is ConnectorParentRuntimeState.STOPPED
    assert lease.close_calls == 1


def test_monitor_exception_is_recorded_without_restarting_worker():
    connector_id = uuid4()
    supervisor = FakeSupervisor()
    supervisor.poll_error = RuntimeError("poll failed")
    supervisor.poll_event = threading.Event()
    supervisor.poll_event_at = 2
    runtime, lease, _session, _supervisor, _log = _runtime(
        session=FakeSessionFactory([connector_id]),
        supervisor=supervisor,
        monitor_wait=PollSchedule(2),
    )
    runtime.start()
    assert supervisor.poll_event.wait(timeout=2.0)
    with runtime._condition:
        assert runtime._condition.wait_for(
            lambda: runtime._monitor_failure_count > 0,
            timeout=2.0,
        )
    snapshot = runtime.snapshot()
    assert snapshot.state is ConnectorParentRuntimeState.RUNNING
    assert snapshot.monitor_alive is True
    assert snapshot.monitor_degraded is True
    assert snapshot.monitor_failure_count >= 1
    assert snapshot.monitor_failure_code == "connector_poll_failed"
    assert supervisor.started == [connector_id]
    stopped = runtime.stop()
    assert stopped.state is ConnectorParentRuntimeState.STOPPED
    assert lease.close_calls == 1


def test_monitor_base_exception_is_recorded_and_shutdown_still_cleans():
    connector_id = uuid4()
    supervisor = FakeSupervisor()
    supervisor.poll_error = StopAbort()
    supervisor.poll_event = threading.Event()
    runtime, lease, _session, _supervisor, _log = _runtime(
        session=FakeSessionFactory([connector_id]),
        supervisor=supervisor,
        monitor_wait=PollSchedule(1),
    )
    runtime.start()
    assert supervisor.poll_event.wait(timeout=2.0)
    with runtime._condition:
        assert runtime._condition.wait_for(
            lambda: runtime._monitor_failure_count > 0,
            timeout=2.0,
        )
    monitor = runtime._monitor_thread
    assert monitor is not None
    monitor.join(timeout=2.0)
    snapshot = runtime.snapshot()
    assert snapshot.state is ConnectorParentRuntimeState.RUNNING
    assert snapshot.monitor_alive is False
    assert snapshot.monitor_degraded is True
    assert snapshot.monitor_failure_code == "connector_poll_interrupted"
    assert supervisor.started == [connector_id]
    stopped = runtime.stop()
    assert stopped.state is ConnectorParentRuntimeState.STOPPED
    assert lease.close_calls == 1


def test_monitor_join_timeout_alive_keeps_resources_unconfirmed():
    connector_id = uuid4()
    monitor = FakeMonitorThread(alive_after_join=True)
    runtime, lease, supervisor = _runtime_with_monitor_thread(
        monitor,
        connector_ids=[connector_id],
        join_timeout=0.02,
    )
    running = runtime.start()
    assert running.state is ConnectorParentRuntimeState.RUNNING
    assert running.monitor_alive is True
    assert running.monitor_degraded is False

    stopped = runtime.stop()
    assert monitor.join_calls == [0.02]
    assert stopped.state is (
        ConnectorParentRuntimeState.SHUTDOWN_UNCONFIRMED
    )
    assert stopped.cleanup_confirmed is False
    assert stopped.failure_code == "connector_monitor_stop_unconfirmed"
    assert stopped.monitor_alive is True
    assert supervisor.stopped == []
    assert lease.close_calls == 0
    assert runtime._parent_lease is lease
    assert runtime._supervisor is supervisor
    assert runtime._monitor_thread is monitor

    assert runtime.stop() == stopped
    assert monitor.join_calls == [0.02]
    assert lease.close_calls == 0


@pytest.mark.parametrize(
    "error_factory",
    [KeyboardInterrupt, SystemExit],
    ids=["keyboard-interrupt", "system-exit"],
)
def test_monitor_join_base_exception_alive_keeps_resources(
    error_factory,
):
    connector_id = uuid4()
    error = error_factory()
    monitor = FakeMonitorThread(
        alive_after_join=True,
        join_error=error,
    )
    runtime, lease, supervisor = _runtime_with_monitor_thread(
        monitor,
        connector_ids=[connector_id],
        join_timeout=0.03,
    )
    runtime.start()

    with pytest.raises(error_factory):
        runtime.stop()

    snapshot = runtime.snapshot()
    assert monitor.join_calls == [0.03]
    assert snapshot.state is (
        ConnectorParentRuntimeState.SHUTDOWN_UNCONFIRMED
    )
    assert snapshot.failure_code == "connector_monitor_stop_unconfirmed"
    assert snapshot.cleanup_confirmed is False
    assert supervisor.stopped == []
    assert lease.close_calls == 0
    assert runtime._parent_lease is lease
    assert runtime._supervisor is supervisor
    assert runtime._controller is not None
    assert runtime._monitor_thread is monitor
    assert runtime.stop() == snapshot
    assert monitor.join_calls == [0.03]


@pytest.mark.parametrize(
    "error_factory",
    [KeyboardInterrupt, SystemExit],
    ids=["keyboard-interrupt", "system-exit"],
)
def test_monitor_join_base_exception_dead_still_cleans_then_raises(
    error_factory,
):
    connector_id = uuid4()
    monitor = FakeMonitorThread(
        alive_after_join=False,
        join_error=error_factory(),
    )
    runtime, lease, supervisor = _runtime_with_monitor_thread(
        monitor,
        connector_ids=[connector_id],
        join_timeout=0.03,
    )
    runtime.start()

    with pytest.raises(error_factory):
        runtime.stop()

    snapshot = runtime.snapshot()
    assert supervisor.stopped == [connector_id]
    assert lease.close_calls == 1
    assert snapshot.state is ConnectorParentRuntimeState.STOPPED
    assert snapshot.cleanup_confirmed is True
    assert snapshot.monitor_alive is False
    assert runtime.stop() == snapshot
    assert lease.close_calls == 1


def test_monitor_is_alive_exception_is_treated_as_unconfirmed():
    connector_id = uuid4()
    monitor = FakeMonitorThread(
        alive_after_join=True,
        is_alive_error=StopAbort(),
    )
    runtime, lease, supervisor = _runtime_with_monitor_thread(
        monitor,
        connector_ids=[connector_id],
    )
    runtime.start()

    with pytest.raises(StopAbort):
        runtime.stop()

    snapshot = runtime.snapshot()
    assert snapshot.state is (
        ConnectorParentRuntimeState.SHUTDOWN_UNCONFIRMED
    )
    assert snapshot.failure_code == "connector_monitor_stop_unconfirmed"
    assert snapshot.cleanup_confirmed is False
    assert supervisor.stopped == []
    assert lease.close_calls == 0
    assert runtime._parent_lease is lease
    assert runtime.stop() == snapshot
    assert lease.close_calls == 0


def test_monitor_thread_start_failure_rolls_back_workers_and_lease():
    connector_id = uuid4()
    monitor = FakeMonitorThread(
        start_error=RuntimeError("monitor start failed"),
        start_failed_before_native_thread=True,
    )
    runtime, lease, supervisor = _runtime_with_monitor_thread(
        monitor,
        connector_ids=[connector_id],
    )
    with pytest.raises(ConnectorParentRuntimeError) as raised:
        runtime.start()

    snapshot = runtime.snapshot()
    assert raised.value.error_code == "connector_monitor_start_failed"
    assert raised.value.cleanup_confirmed is True
    assert snapshot.state is ConnectorParentRuntimeState.FAILED
    assert snapshot.cleanup_confirmed is True
    assert snapshot.monitor_alive is False
    assert supervisor.started == [connector_id]
    assert supervisor.stopped == [connector_id]
    assert lease.close_calls == 1
    assert runtime._monitor_thread is None


def test_default_monitor_thread_marks_native_start_failure(monkeypatch):
    def fail_native_start(*_args, **_kwargs):
        raise RuntimeError("native thread creation failed")

    monkeypatch.setattr(
        threading,
        "_start_new_thread",
        fail_native_start,
    )
    thread = parent_runtime_module._MonitorThread(
        target=lambda: None,
        daemon=True,
    )

    with pytest.raises(RuntimeError, match="native thread creation failed"):
        thread.start()

    assert thread.ident is None
    assert thread.start_failed_before_native_thread is True


@pytest.mark.parametrize(
    "error_factory",
    [KeyboardInterrupt, SystemExit],
    ids=["keyboard-interrupt", "system-exit"],
)
def test_monitor_start_base_exception_after_launch_keeps_resources(
    error_factory,
):
    connector_id = uuid4()
    monitor = FakeMonitorThread(
        start_error=error_factory(),
        start_error_after_start=True,
        alive_after_join=True,
    )
    runtime, lease, supervisor = _runtime_with_monitor_thread(
        monitor,
        connector_ids=[connector_id],
        join_timeout=0.03,
    )
    with pytest.raises(error_factory):
        runtime.start()

    snapshot = runtime.snapshot()
    assert snapshot.state is (
        ConnectorParentRuntimeState.SHUTDOWN_UNCONFIRMED
    )
    assert snapshot.failure_code == "connector_monitor_start_unconfirmed"
    assert snapshot.cleanup_confirmed is False
    assert snapshot.monitor_alive is True
    assert snapshot.monitor_degraded is True
    assert monitor.join_calls == [0.03]
    assert supervisor.stopped == []
    assert lease.close_calls == 0
    assert runtime._parent_lease is lease
    assert runtime._supervisor is supervisor
    assert runtime._controller is not None
    assert runtime._monitor_thread is monitor
    assert runtime._monitor_start_unconfirmed is True

    assert runtime.stop() == snapshot
    assert monitor.join_calls == [0.03]
    assert lease.close_calls == 0


def test_monitor_start_base_exception_with_none_ident_is_unconfirmed():
    connector_id = uuid4()
    monitor = FakeMonitorThread(
        start_error=KeyboardInterrupt(),
        start_error_after_start=False,
    )
    runtime, lease, supervisor = _runtime_with_monitor_thread(
        monitor,
        connector_ids=[connector_id],
    )
    with pytest.raises(KeyboardInterrupt):
        runtime.start()

    snapshot = runtime.snapshot()
    assert snapshot.state is (
        ConnectorParentRuntimeState.SHUTDOWN_UNCONFIRMED
    )
    assert snapshot.failure_code == "connector_monitor_start_unconfirmed"
    assert snapshot.cleanup_confirmed is False
    assert snapshot.monitor_alive is False
    assert snapshot.monitor_degraded is True
    assert monitor.join_calls == []
    assert supervisor.stopped == []
    assert lease.close_calls == 0
    assert runtime._monitor_thread is monitor
    assert runtime._parent_lease is lease
    assert runtime._supervisor is supervisor
    assert runtime._controller is not None
    assert runtime.stop() == snapshot


def test_monitor_start_runtime_error_after_launch_is_not_assumed_prestart():
    connector_id = uuid4()
    monitor = FakeMonitorThread(
        start_error=RuntimeError("thread failed after launch"),
        start_error_after_start=True,
        alive_after_join=True,
    )
    runtime, lease, supervisor = _runtime_with_monitor_thread(
        monitor,
        connector_ids=[connector_id],
    )
    with pytest.raises(ConnectorParentRuntimeError) as raised:
        runtime.start()

    snapshot = runtime.snapshot()
    assert raised.value.error_code == "connector_monitor_start_failed"
    assert raised.value.cleanup_confirmed is False
    assert snapshot.state is (
        ConnectorParentRuntimeState.SHUTDOWN_UNCONFIRMED
    )
    assert snapshot.failure_code == "connector_monitor_start_unconfirmed"
    assert snapshot.cleanup_confirmed is False
    assert supervisor.stopped == []
    assert lease.close_calls == 0
    assert runtime._monitor_thread is monitor
    assert runtime._monitor_start_unconfirmed is True


def test_monitor_start_runtime_error_with_none_ident_is_unconfirmed():
    connector_id = uuid4()
    monitor = FakeMonitorThread(
        start_error=RuntimeError("thread start outcome unknown"),
    )
    runtime, lease, supervisor = _runtime_with_monitor_thread(
        monitor,
        connector_ids=[connector_id],
    )
    with pytest.raises(ConnectorParentRuntimeError) as raised:
        runtime.start()

    snapshot = runtime.snapshot()
    assert raised.value.error_code == "connector_monitor_start_failed"
    assert raised.value.cleanup_confirmed is False
    assert snapshot.state is (
        ConnectorParentRuntimeState.SHUTDOWN_UNCONFIRMED
    )
    assert snapshot.failure_code == "connector_monitor_start_unconfirmed"
    assert snapshot.cleanup_confirmed is False
    assert supervisor.stopped == []
    assert lease.close_calls == 0
    assert runtime._monitor_thread is monitor
    assert runtime._monitor_start_unconfirmed is True


@pytest.mark.parametrize(
    "error_factory",
    [KeyboardInterrupt, SystemExit],
    ids=["keyboard-interrupt", "system-exit"],
)
def test_monitor_start_base_exception_then_thread_dead_still_cleans(
    error_factory,
):
    connector_id = uuid4()
    monitor = FakeMonitorThread(
        start_error=error_factory(),
        start_error_after_start=True,
        alive_after_join=False,
    )
    runtime, lease, supervisor = _runtime_with_monitor_thread(
        monitor,
        connector_ids=[connector_id],
        join_timeout=0.03,
    )
    with pytest.raises(error_factory):
        runtime.start()

    snapshot = runtime.snapshot()
    assert monitor.join_calls == [0.03]
    assert supervisor.stopped == [connector_id]
    assert lease.close_calls == 1
    assert snapshot.state is ConnectorParentRuntimeState.FAILED
    assert snapshot.cleanup_confirmed is True
    assert snapshot.monitor_alive is False
    assert snapshot.monitor_degraded is False
    assert runtime._monitor_start_unconfirmed is False
    assert runtime._monitor_thread is monitor


def test_monitor_start_original_base_exception_beats_join_exception():
    connector_id = uuid4()
    monitor = FakeMonitorThread(
        start_error=KeyboardInterrupt(),
        start_error_after_start=True,
        join_error=StopAbort(),
        alive_after_join=True,
    )
    runtime, lease, supervisor = _runtime_with_monitor_thread(
        monitor,
        connector_ids=[connector_id],
    )
    with pytest.raises(KeyboardInterrupt):
        runtime.start()

    snapshot = runtime.snapshot()
    assert snapshot.state is (
        ConnectorParentRuntimeState.SHUTDOWN_UNCONFIRMED
    )
    assert snapshot.failure_code == "connector_monitor_start_unconfirmed"
    assert supervisor.stopped == []
    assert lease.close_calls == 0
    assert runtime._monitor_thread is monitor


def test_startup_rollback_monitor_timeout_stays_unconfirmed():
    connector_id = uuid4()
    monitor = FakeMonitorThread(alive_after_join=True)
    runtime, lease, supervisor = _runtime_with_monitor_thread(
        monitor,
        connector_ids=[connector_id],
        join_timeout=0.02,
    )
    original_start_monitor = runtime._start_monitor_thread

    def start_then_fail():
        original_start_monitor()
        raise RuntimeError("post-monitor startup failure")

    runtime._start_monitor_thread = start_then_fail
    with pytest.raises(ConnectorParentRuntimeError) as raised:
        runtime.start()

    snapshot = runtime.snapshot()
    assert raised.value.error_code == "connector_monitor_start_failed"
    assert raised.value.cleanup_confirmed is False
    assert snapshot.state is (
        ConnectorParentRuntimeState.SHUTDOWN_UNCONFIRMED
    )
    assert snapshot.failure_code == "connector_monitor_stop_unconfirmed"
    assert snapshot.cleanup_confirmed is False
    assert monitor.join_calls == [0.02]
    assert supervisor.stopped == []
    assert lease.close_calls == 0
    assert runtime._parent_lease is lease
    assert runtime._monitor_thread is monitor


@pytest.mark.parametrize(
    "error_factory",
    [KeyboardInterrupt, SystemExit],
    ids=["keyboard-interrupt", "system-exit"],
)
def test_startup_rollback_monitor_join_base_exception_alive(
    error_factory,
):
    connector_id = uuid4()
    monitor = FakeMonitorThread(
        alive_after_join=True,
        join_error=error_factory(),
    )
    runtime, lease, supervisor = _runtime_with_monitor_thread(
        monitor,
        connector_ids=[connector_id],
    )
    original_start_monitor = runtime._start_monitor_thread

    def start_then_fail():
        original_start_monitor()
        raise RuntimeError("post-monitor startup failure")

    runtime._start_monitor_thread = start_then_fail
    with pytest.raises(error_factory):
        runtime.start()

    snapshot = runtime.snapshot()
    assert snapshot.state is (
        ConnectorParentRuntimeState.SHUTDOWN_UNCONFIRMED
    )
    assert snapshot.failure_code == "connector_monitor_stop_unconfirmed"
    assert snapshot.cleanup_confirmed is False
    assert supervisor.stopped == []
    assert lease.close_calls == 0
    assert runtime._parent_lease is lease
    assert runtime._monitor_thread is monitor


def test_startup_rollback_monitor_join_base_exception_dead_cleans():
    connector_id = uuid4()
    monitor = FakeMonitorThread(
        alive_after_join=False,
        join_error=KeyboardInterrupt(),
    )
    runtime, lease, supervisor = _runtime_with_monitor_thread(
        monitor,
        connector_ids=[connector_id],
    )
    original_start_monitor = runtime._start_monitor_thread

    def start_then_fail():
        original_start_monitor()
        raise RuntimeError("post-monitor startup failure")

    runtime._start_monitor_thread = start_then_fail
    with pytest.raises(KeyboardInterrupt):
        runtime.start()

    snapshot = runtime.snapshot()
    assert snapshot.state is ConnectorParentRuntimeState.FAILED
    assert snapshot.cleanup_confirmed is True
    assert supervisor.stopped == [connector_id]
    assert lease.close_calls == 1


def test_startup_original_base_exception_beats_rollback_base_exceptions():
    connector_id = uuid4()
    monitor = FakeMonitorThread(
        alive_after_join=False,
        join_error=StopAbort(),
    )
    supervisor = FakeSupervisor()
    supervisor.stop_errors[connector_id] = CleanupAbort()
    runtime, lease, _supervisor = _runtime_with_monitor_thread(
        monitor,
        connector_ids=[connector_id],
        supervisor=supervisor,
    )
    original_start_monitor = runtime._start_monitor_thread

    def start_then_abort():
        original_start_monitor()
        raise StartAbort()

    runtime._start_monitor_thread = start_then_abort
    with pytest.raises(StartAbort):
        runtime.start()

    snapshot = runtime.snapshot()
    assert supervisor.stopped == [connector_id]
    assert lease.close_calls == 0
    assert snapshot.state is (
        ConnectorParentRuntimeState.SHUTDOWN_UNCONFIRMED
    )
    assert snapshot.cleanup_confirmed is False
    assert runtime._parent_lease is lease


def test_rollback_lease_close_base_exception_supersedes_ordinary_start_error():
    connector_id = uuid4()
    lease = FakeLease(close_error=LeaseCloseAbort())
    runtime, _lease, _session, _supervisor, _log = _runtime(
        session=FakeSessionFactory(
            [connector_id],
            query_error=RuntimeError("database query failed"),
        ),
        lease=lease,
    )
    with pytest.raises(LeaseCloseAbort):
        runtime.start()

    snapshot = runtime.snapshot()
    assert snapshot.state is (
        ConnectorParentRuntimeState.SHUTDOWN_UNCONFIRMED
    )
    assert snapshot.cleanup_confirmed is False
    assert lease.close_calls == 1
    assert runtime._parent_lease is lease


def test_stop_join_base_exception_precedes_connector_cleanup_base_exception():
    connector_id = uuid4()
    monitor = FakeMonitorThread(
        alive_after_join=False,
        join_error=KeyboardInterrupt(),
    )
    supervisor = FakeSupervisor()
    supervisor.stop_errors[connector_id] = StopAbort()
    runtime, lease, _supervisor = _runtime_with_monitor_thread(
        monitor,
        connector_ids=[connector_id],
        supervisor=supervisor,
    )
    runtime.start()
    with pytest.raises(KeyboardInterrupt):
        runtime.stop()

    snapshot = runtime.snapshot()
    assert supervisor.stopped == [connector_id]
    assert lease.close_calls == 0
    assert snapshot.state is (
        ConnectorParentRuntimeState.SHUTDOWN_UNCONFIRMED
    )
    assert snapshot.cleanup_confirmed is False
    assert runtime._parent_lease is lease


@pytest.mark.parametrize(
    "value",
    [0, -1, True, float("nan"), float("inf"), 301],
)
def test_monitor_join_timeout_must_be_finite_positive_bounded(value):
    with pytest.raises(ValueError):
        ConnectorParentRuntime(
            _settings(),
            session_factory=FakeSessionFactory(),
            monitor_join_timeout_seconds=value,
        )


def test_default_controller_uses_phase1_environment_contract(monkeypatch):
    captured = {}

    class SpyController:
        def __init__(self, *, environment_factory):
            captured["environment_factory"] = environment_factory

    monkeypatch.setattr(
        parent_runtime_module,
        "WindowsConnectorProcessController",
        SpyController,
    )
    settings = _settings()
    supervisor = FakeSupervisor()
    runtime = ConnectorParentRuntime(
        settings,
        session_factory=FakeSessionFactory(),
        lease_factory=lambda: FakeLease(),
        supervisor_factory=lambda controller: supervisor,
    )
    runtime.start()
    try:
        environment = captured["environment_factory"]()
        assert environment["REMOTE_AGENT_DATABASE_URL"] == (
            settings.database_url
        )
        assert environment["REMOTE_AGENT_APP_ENV"] == settings.app_env
        assert environment["REMOTE_AGENT_WORKER_ADAPTER"] == (
            settings.worker_adapter
        )
        assert environment["REMOTE_AGENT_CODEX_SANDBOX"] == (
            settings.codex_sandbox
        )
        assert "OPENAI_API_KEY" not in environment
        assert "WECOM_SECRET" not in environment
    finally:
        runtime.stop()
