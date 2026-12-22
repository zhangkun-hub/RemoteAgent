from __future__ import annotations

import asyncio
from pathlib import Path
import traceback

import pytest
from fastapi import FastAPI

from backend.channels.parent_runtime import (
    ConnectorParentRuntime,
    ConnectorParentRuntimeError,
    ConnectorParentRuntimeSnapshot,
    ConnectorParentRuntimeState,
)
from backend.main import (
    _create_connector_parent_runtime,
    create_connector_runtime_lifespan,
)
from backend.process.windows_mutex import (
    LeaseErrorCode,
    WindowsNamedLeaseError,
)
from backend.settings import Settings


def _settings(
    tmp_path: Path,
    *,
    enabled: bool,
) -> Settings:
    database_path = tmp_path / "connector-runtime.sqlite"
    return Settings(
        _env_file=None,
        connector_runtime_enabled=enabled,
        database_url=f"sqlite:///{database_path.as_posix()}",
        app_env="test",
        worker_adapter="mock",
        codex_sandbox="read-only",
    )


def _snapshot(
    state: ConnectorParentRuntimeState,
    *,
    cleanup_confirmed: bool,
    failure_code: str | None = None,
) -> ConnectorParentRuntimeSnapshot:
    return ConnectorParentRuntimeSnapshot(
        state=state,
        cleanup_confirmed=cleanup_confirmed,
        failure_code=failure_code,
        connectors=(),
        monitor_failure_count=0,
        monitor_failure_code=None,
        monitor_alive=state is ConnectorParentRuntimeState.RUNNING,
        monitor_degraded=state
        is ConnectorParentRuntimeState.SHUTDOWN_UNCONFIRMED,
    )


class FakeRuntime:
    def __init__(
        self,
        *,
        start_snapshot=None,
        stop_snapshot=None,
        start_error=None,
        stop_error=None,
    ):
        self.start_snapshot = start_snapshot or _snapshot(
            ConnectorParentRuntimeState.RUNNING,
            cleanup_confirmed=False,
        )
        self.stop_snapshot = stop_snapshot or _snapshot(
            ConnectorParentRuntimeState.STOPPED,
            cleanup_confirmed=True,
        )
        self.start_error = start_error
        self.stop_error = stop_error
        self.start_calls = 0
        self.stop_calls = 0

    def start(self):
        self.start_calls += 1
        if self.start_error is not None:
            raise self.start_error
        return self.start_snapshot

    def stop(self):
        self.stop_calls += 1
        if self.stop_error is not None:
            raise self.stop_error
        return self.stop_snapshot


def _app(
    settings: Settings,
    runtime_factory,
) -> FastAPI:
    return FastAPI(
        lifespan=create_connector_runtime_lifespan(
            settings,
            runtime_factory=runtime_factory,
        )
    )


def _enter_lifespan(app: FastAPI) -> None:
    async def run() -> None:
        async with app.router.lifespan_context(app):
            pass

    asyncio.run(run())


def _raise_in_lifespan(app: FastAPI, error: BaseException) -> None:
    async def run() -> None:
        async with app.router.lifespan_context(app):
            raise error

    asyncio.run(run())


def test_disabled_runtime_lifespan_has_no_runtime_side_effects(tmp_path):
    calls = []

    def runtime_factory(_settings):
        calls.append("runtime")
        raise AssertionError("disabled runtime must not be constructed")

    app = _app(_settings(tmp_path, enabled=False), runtime_factory)
    _enter_lifespan(app)

    assert calls == []
    assert app.state.connector_runtime_enabled is False
    assert app.state.connector_parent_runtime is None
    assert app.state.connector_parent_runtime_snapshot is None
    assert (
        app.state.connector_parent_runtime_shutdown_confirmed
        is None
    )


def test_enabled_runtime_uses_same_instance_for_start_and_shutdown(tmp_path):
    settings = _settings(tmp_path, enabled=True)
    runtimes = []

    def runtime_factory(received_settings):
        assert received_settings is settings
        runtime = FakeRuntime()
        runtimes.append(runtime)
        return runtime

    app = _app(settings, runtime_factory)
    _enter_lifespan(app)

    assert len(runtimes) == 1
    runtime = runtimes[0]
    assert runtime.start_calls == 1
    assert runtime.stop_calls == 1
    assert app.state.connector_runtime_enabled is True
    assert app.state.connector_parent_runtime is runtime
    assert (
        app.state.connector_parent_runtime_snapshot
        is runtime.stop_snapshot
    )
    assert (
        app.state.connector_parent_runtime_shutdown_confirmed
        is True
    )
    assert (
        app.state.connector_parent_runtime_shutdown_error
        is None
    )


def test_parent_lease_conflict_blocks_lifespan_startup(tmp_path):
    settings = _settings(tmp_path, enabled=True)
    lifecycle = []
    session_calls = 0

    def session_factory():
        nonlocal session_calls
        session_calls += 1
        raise AssertionError("session query must not run after lease conflict")

    def lease_factory():
        lifecycle.append("lease")
        raise WindowsNamedLeaseError(
            LeaseErrorCode.LEASE_ALREADY_EXISTS,
            cleanup_confirmed=True,
        )

    def runtime_factory(received_settings):
        return ConnectorParentRuntime(
            received_settings,
            session_factory=session_factory,
            lease_factory=lease_factory,
        )

    app = _app(settings, runtime_factory)
    reached_body = False

    async def run():
        nonlocal reached_body
        async with app.router.lifespan_context(app):
            reached_body = True

    with pytest.raises(ConnectorParentRuntimeError) as raised:
        asyncio.run(run())

    runtime = app.state.connector_parent_runtime
    assert isinstance(runtime, ConnectorParentRuntime)
    assert raised.value.error_code == "parent_lease_conflict"
    assert raised.value.cleanup_confirmed is True
    assert runtime.snapshot().state is ConnectorParentRuntimeState.FAILED
    assert reached_body is False
    assert lifecycle == ["lease"]
    assert session_calls == 0
    assert (
        app.state.connector_parent_runtime_shutdown_confirmed
        is False
    )


class _TrackingLease:
    def __init__(self):
        self.close_calls = 0

    def close_checked(self):
        self.close_calls += 1
        return True


def test_uncertain_parent_lease_keeps_runtime_resources(tmp_path):
    settings = _settings(tmp_path, enabled=True)
    uncertain_lease = _TrackingLease()
    session_calls = 0

    def session_factory():
        nonlocal session_calls
        session_calls += 1
        raise AssertionError("session query must not run")

    def lease_factory():
        raise WindowsNamedLeaseError(
            LeaseErrorCode.LEASE_CREATE_FAILED,
            cleanup_confirmed=False,
            uncertain_lease=uncertain_lease,
        )

    runtime_factory = lambda received_settings: ConnectorParentRuntime(
        received_settings,
        session_factory=session_factory,
        lease_factory=lease_factory,
    )
    app = _app(settings, runtime_factory)

    with pytest.raises(ConnectorParentRuntimeError) as raised:
        _enter_lifespan(app)

    runtime = app.state.connector_parent_runtime
    assert isinstance(runtime, ConnectorParentRuntime)
    assert raised.value.error_code == "parent_lease_acquisition_unconfirmed"
    assert raised.value.cleanup_confirmed is False
    assert runtime._parent_lease is uncertain_lease
    assert runtime.snapshot().state is (
        ConnectorParentRuntimeState.SHUTDOWN_UNCONFIRMED
    )
    assert uncertain_lease.close_calls == 0
    assert session_calls == 0
    assert (
        app.state.connector_parent_runtime_shutdown_confirmed
        is False
    )


class _FailingQuerySession:
    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback):
        return False

    def scalars(self, _statement):
        raise RuntimeError("connector query failed")


def test_runtime_start_rolls_back_lease_once_on_query_failure(tmp_path):
    lease = _TrackingLease()
    session_calls = 0

    def session_factory():
        nonlocal session_calls
        session_calls += 1
        return _FailingQuerySession()

    runtime_factory = lambda received_settings: ConnectorParentRuntime(
        received_settings,
        session_factory=session_factory,
        lease_factory=lambda: lease,
    )
    app = _app(
        _settings(tmp_path, enabled=True),
        runtime_factory,
    )

    with pytest.raises(ConnectorParentRuntimeError) as raised:
        _enter_lifespan(app)

    runtime = app.state.connector_parent_runtime
    assert isinstance(runtime, ConnectorParentRuntime)
    assert raised.value.error_code == "connector_query_failed"
    assert raised.value.cleanup_confirmed is True
    assert session_calls == 1
    assert lease.close_calls == 1
    assert runtime.snapshot().state is ConnectorParentRuntimeState.FAILED
    assert app.state.connector_parent_runtime is runtime
    assert (
        app.state.connector_parent_runtime_shutdown_confirmed
        is False
    )


@pytest.mark.parametrize(
    "error",
    [RuntimeError("runtime startup failed")],
    ids=["ordinary-exception"],
)
def test_runtime_start_exception_propagates_without_extra_stop(
    tmp_path,
    error,
):
    runtime = FakeRuntime(start_error=error)
    app = _app(
        _settings(tmp_path, enabled=True),
        lambda _settings: runtime,
    )

    with pytest.raises(type(error), match="runtime startup failed"):
        _enter_lifespan(app)

    assert runtime.start_calls == 1
    assert runtime.stop_calls == 0
    assert app.state.connector_parent_runtime is runtime
    assert (
        app.state.connector_parent_runtime_shutdown_confirmed
        is False
    )


@pytest.mark.parametrize(
    "error_factory",
    [KeyboardInterrupt, SystemExit],
    ids=["keyboard-interrupt", "system-exit"],
)
def test_runtime_start_base_exception_propagates_without_cleanup_bypass(
    tmp_path,
    error_factory,
):
    runtime = FakeRuntime(start_error=error_factory())
    app = _app(
        _settings(tmp_path, enabled=True),
        lambda _settings: runtime,
    )

    with pytest.raises(error_factory):
        _enter_lifespan(app)

    assert runtime.start_calls == 1
    assert runtime.stop_calls == 0
    assert app.state.connector_parent_runtime is runtime
    assert (
        app.state.connector_parent_runtime_shutdown_confirmed
        is False
    )


def test_normal_lifespan_shutdown_calls_stop_once(tmp_path):
    runtime = FakeRuntime()
    app = _app(
        _settings(tmp_path, enabled=True),
        lambda _settings: runtime,
    )

    _enter_lifespan(app)

    assert runtime.start_calls == 1
    assert runtime.stop_calls == 1
    assert app.state.connector_parent_runtime is runtime
    assert (
        app.state.connector_parent_runtime_snapshot
        is runtime.stop_snapshot
    )
    assert (
        app.state.connector_parent_runtime_shutdown_confirmed
        is True
    )


@pytest.mark.parametrize(
    "body_error",
    [
        ValueError("application failed"),
        KeyboardInterrupt("application interrupted"),
        SystemExit(23),
    ],
    ids=["ordinary", "keyboard-interrupt", "system-exit"],
)
def test_body_exception_wins_when_shutdown_raises(
    tmp_path,
    body_error,
):
    stop_error = RuntimeError("shutdown failed")
    runtime = FakeRuntime(stop_error=stop_error)
    app = _app(
        _settings(tmp_path, enabled=True),
        lambda _settings: runtime,
    )

    with pytest.raises(type(body_error)) as raised:
        _raise_in_lifespan(app, body_error)

    assert raised.value is body_error
    assert body_error.__cause__ is None
    assert body_error.__context__ is None
    assert body_error.__traceback__ is not None
    assert stop_error.__traceback__ is not None
    assert stop_error.__context__ is body_error
    assert (
        app.state.connector_parent_runtime_shutdown_error
        is stop_error
    )
    assert runtime.start_calls == 1
    assert runtime.stop_calls == 1
    assert app.state.connector_parent_runtime is runtime
    assert app.state.connector_parent_runtime_snapshot is None
    assert (
        app.state.connector_parent_runtime_shutdown_confirmed
        is False
    )


def test_cause_rejecting_body_error_is_not_modified(tmp_path):
    class CauseRejectingError(Exception):
        def __setattr__(self, name, value):
            if name == "__cause__":
                raise RuntimeError("cause assignment rejected")
            return super().__setattr__(name, value)

    body_error = CauseRejectingError("application failed")
    stop_error = RuntimeError("shutdown failed")
    runtime = FakeRuntime(stop_error=stop_error)
    app = _app(
        _settings(tmp_path, enabled=True),
        lambda _settings: runtime,
    )

    with pytest.raises(CauseRejectingError) as raised:
        _raise_in_lifespan(app, body_error)

    assert raised.value is body_error
    assert str(raised.value) == "application failed"
    assert body_error.__cause__ is None
    assert body_error.__context__ is None
    assert stop_error.__context__ is body_error
    assert (
        app.state.connector_parent_runtime_shutdown_error
        is stop_error
    )
    assert runtime.stop_calls == 1
    assert app.state.connector_parent_runtime is runtime
    assert (
        app.state.connector_parent_runtime_shutdown_confirmed
        is False
    )


def test_existing_body_error_cause_and_context_are_preserved(tmp_path):
    original_cause = LookupError("original cause")
    original_context = OSError("original context")
    body_error = ValueError("application failed")
    body_error.__cause__ = original_cause
    body_error.__context__ = original_context
    stop_error = RuntimeError("shutdown failed")
    runtime = FakeRuntime(stop_error=stop_error)
    app = _app(
        _settings(tmp_path, enabled=True),
        lambda _settings: runtime,
    )

    with pytest.raises(ValueError) as raised:
        _raise_in_lifespan(app, body_error)

    assert raised.value is body_error
    assert body_error.__cause__ is original_cause
    assert body_error.__context__ is original_context
    assert (
        app.state.connector_parent_runtime_shutdown_error
        is stop_error
    )
    assert stop_error.__context__ is body_error
    assert traceback.format_exception(body_error)


@pytest.mark.parametrize(
    ("body_factory", "stop_factory"),
    [
        (lambda: ValueError("body"), KeyboardInterrupt),
        (lambda: ValueError("body"), lambda: SystemExit(31)),
        (lambda: KeyboardInterrupt("body"), lambda: SystemExit(32)),
        (lambda: SystemExit(33), KeyboardInterrupt),
    ],
    ids=[
        "value-keyboard-interrupt",
        "value-system-exit",
        "keyboard-interrupt-system-exit",
        "system-exit-keyboard-interrupt",
    ],
)
def test_base_exception_shutdown_does_not_modify_body_chain(
    tmp_path,
    body_factory,
    stop_factory,
):
    body_error = body_factory()
    stop_error = stop_factory()
    body_code = getattr(body_error, "code", None)
    runtime = FakeRuntime(stop_error=stop_error)
    app = _app(
        _settings(tmp_path, enabled=True),
        lambda _settings: runtime,
    )

    with pytest.raises(type(body_error)) as raised:
        _raise_in_lifespan(app, body_error)

    assert raised.value is body_error
    assert getattr(body_error, "code", None) == body_code
    assert body_error.__cause__ is None
    assert body_error.__context__ is None
    assert stop_error.__cause__ is None
    assert stop_error.__context__ is body_error
    assert stop_error.__traceback__ is not None
    assert (
        app.state.connector_parent_runtime_shutdown_error
        is stop_error
    )
    assert not isinstance(raised.value, BaseExceptionGroup)
    assert traceback.format_exception(body_error)
    assert runtime.stop_calls == 1
    assert app.state.connector_parent_runtime is runtime
    assert app.state.connector_parent_runtime_snapshot is None
    assert (
        app.state.connector_parent_runtime_shutdown_confirmed
        is False
    )


class _RejectingShutdownErrorState:
    def __init__(self, inner):
        object.__setattr__(self, "_inner", inner)

    def __getattr__(self, name):
        return getattr(self._inner, name)

    def __setattr__(self, name, value):
        if (
            name == "connector_parent_runtime_shutdown_error"
            and value is not None
        ):
            raise RuntimeError("shutdown diagnostic store failed")
        setattr(self._inner, name, value)


def test_shutdown_diagnostic_store_failure_preserves_body_error(
    tmp_path,
    monkeypatch,
):
    import backend.main as main_module

    body_error = ValueError("application failed")
    stop_error = RuntimeError("shutdown failed")
    runtime = FakeRuntime(stop_error=stop_error)
    app = _app(
        _settings(tmp_path, enabled=True),
        lambda _settings: runtime,
    )
    original_state = app.state
    app.state = _RejectingShutdownErrorState(original_state)
    logged = []

    def fail_log(message):
        logged.append(message)
        raise RuntimeError("logging failed")

    monkeypatch.setattr(main_module.logger, "error", fail_log)

    with pytest.raises(ValueError) as raised:
        _raise_in_lifespan(app, body_error)

    assert raised.value is body_error
    assert body_error.__cause__ is None
    assert body_error.__context__ is None
    assert (
        original_state.connector_parent_runtime_shutdown_error
        is None
    )
    assert logged == [
        "connector_parent_runtime_shutdown_error_store_failed"
    ]
    assert runtime.stop_calls == 1
    assert app.state.connector_parent_runtime is runtime
    assert (
        app.state.connector_parent_runtime_shutdown_confirmed
        is False
    )


@pytest.mark.parametrize(
    "body_error",
    [
        ValueError("application failed"),
        KeyboardInterrupt("application interrupted"),
        SystemExit(17),
    ],
    ids=["ordinary", "keyboard-interrupt", "system-exit"],
)
def test_body_exception_wins_when_shutdown_is_unconfirmed(
    tmp_path,
    body_error,
    monkeypatch,
):
    import backend.main as main_module

    unconfirmed = _snapshot(
        ConnectorParentRuntimeState.SHUTDOWN_UNCONFIRMED,
        cleanup_confirmed=False,
        failure_code="connector_monitor_stop_unconfirmed",
    )
    runtime = FakeRuntime(stop_snapshot=unconfirmed)
    app = _app(
        _settings(tmp_path, enabled=True),
        lambda _settings: runtime,
    )
    logged = []

    def fail_log(message):
        logged.append(message)
        raise RuntimeError("logging failed")

    monkeypatch.setattr(
        main_module.logger,
        "error",
        fail_log,
    )

    with pytest.raises(type(body_error)) as raised:
        _raise_in_lifespan(app, body_error)

    assert raised.value is body_error
    shutdown_error = (
        app.state.connector_parent_runtime_shutdown_error
    )
    assert type(shutdown_error) is RuntimeError
    assert (
        str(shutdown_error)
        == "connector_parent_runtime_shutdown_unconfirmed"
    )
    assert not isinstance(shutdown_error, BaseExceptionGroup)
    assert body_error.__cause__ is None
    assert body_error.__context__ is None
    assert runtime.start_calls == 1
    assert runtime.stop_calls == 1
    assert app.state.connector_parent_runtime is runtime
    assert (
        app.state.connector_parent_runtime_snapshot
        is unconfirmed
    )
    assert (
        app.state.connector_parent_runtime_shutdown_confirmed
        is False
    )
    assert logged == ["connector_parent_runtime_shutdown_unconfirmed"]


@pytest.mark.parametrize(
    "body_error",
    [
        ValueError("application failed"),
        KeyboardInterrupt("application interrupted"),
        SystemExit(9),
    ],
    ids=["ordinary", "keyboard-interrupt", "system-exit"],
)
def test_body_exception_wins_after_confirmed_shutdown(
    tmp_path,
    body_error,
):
    runtime = FakeRuntime()
    app = _app(
        _settings(tmp_path, enabled=True),
        lambda _settings: runtime,
    )

    with pytest.raises(type(body_error)) as raised:
        _raise_in_lifespan(app, body_error)

    assert raised.value is body_error
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    assert body_error.__traceback__ is not None
    assert runtime.start_calls == 1
    assert runtime.stop_calls == 1
    assert app.state.connector_parent_runtime is runtime
    assert (
        app.state.connector_parent_runtime_snapshot
        is runtime.stop_snapshot
    )
    assert (
        app.state.connector_parent_runtime_shutdown_confirmed
        is True
    )
    assert (
        app.state.connector_parent_runtime_shutdown_error
        is None
    )


def test_unconfirmed_shutdown_is_logged_and_not_reported_as_normal(
    tmp_path,
    monkeypatch,
):
    import backend.main as main_module

    unconfirmed = _snapshot(
        ConnectorParentRuntimeState.SHUTDOWN_UNCONFIRMED,
        cleanup_confirmed=False,
        failure_code="connector_monitor_stop_unconfirmed",
    )
    runtime = FakeRuntime(stop_snapshot=unconfirmed)
    app = _app(
        _settings(tmp_path, enabled=True),
        lambda _settings: runtime,
    )
    logged = []
    monkeypatch.setattr(
        main_module.logger,
        "error",
        logged.append,
    )

    with pytest.raises(
        RuntimeError,
        match="connector_parent_runtime_shutdown_unconfirmed",
    ) as raised:
        _enter_lifespan(app)

    assert type(raised.value) is RuntimeError
    assert not isinstance(raised.value, BaseExceptionGroup)
    assert runtime.stop_calls == 1
    assert app.state.connector_parent_runtime is runtime
    assert (
        app.state.connector_parent_runtime_snapshot
        is unconfirmed
    )
    assert (
        app.state.connector_parent_runtime_shutdown_confirmed
        is False
    )
    assert (
        app.state.connector_parent_runtime_shutdown_error
        is None
    )
    assert logged == ["connector_parent_runtime_shutdown_unconfirmed"]


def test_shutdown_exception_propagates_without_repeat_stop(
    tmp_path,
):
    error = RuntimeError("shutdown failed")
    runtime = FakeRuntime(stop_error=error)
    app = _app(
        _settings(tmp_path, enabled=True),
        lambda _settings: runtime,
    )

    with pytest.raises(type(error), match="shutdown failed") as raised:
        _enter_lifespan(app)

    assert raised.value is error
    assert error.__traceback__ is not None
    assert runtime.stop_calls == 1
    assert app.state.connector_parent_runtime is runtime
    assert app.state.connector_parent_runtime_snapshot is None
    assert (
        app.state.connector_parent_runtime_shutdown_confirmed
        is False
    )
    assert (
        app.state.connector_parent_runtime_shutdown_error
        is None
    )

    with pytest.raises(
        RuntimeError,
        match="connector_parent_runtime_lifecycle_conflict",
    ):
        _enter_lifespan(app)
    assert runtime.stop_calls == 1


@pytest.mark.parametrize(
    "error_factory",
    [KeyboardInterrupt, SystemExit],
    ids=["keyboard-interrupt", "system-exit"],
)
def test_shutdown_base_exception_propagates_without_repeat_stop(
    tmp_path,
    error_factory,
):
    error = error_factory()
    runtime = FakeRuntime(stop_error=error)
    app = _app(
        _settings(tmp_path, enabled=True),
        lambda _settings: runtime,
    )

    with pytest.raises(error_factory) as raised:
        _enter_lifespan(app)

    assert raised.value is error
    assert error.__traceback__ is not None
    assert runtime.stop_calls == 1
    assert app.state.connector_parent_runtime is runtime
    assert app.state.connector_parent_runtime_snapshot is None
    assert (
        app.state.connector_parent_runtime_shutdown_confirmed
        is False
    )
    assert (
        app.state.connector_parent_runtime_shutdown_error
        is None
    )


def test_repeated_lifespan_uses_new_runtime_after_confirmed_shutdown(
    tmp_path,
):
    runtimes = []

    def runtime_factory(_settings):
        runtime = FakeRuntime()
        runtimes.append(runtime)
        return runtime

    app = _app(
        _settings(tmp_path, enabled=True),
        runtime_factory,
    )

    _enter_lifespan(app)
    first_runtime = app.state.connector_parent_runtime
    app.state.connector_parent_runtime_shutdown_error = ValueError(
        "stale diagnostic"
    )
    _enter_lifespan(app)
    second_runtime = app.state.connector_parent_runtime

    assert len(runtimes) == 2
    assert first_runtime is runtimes[0]
    assert second_runtime is runtimes[1]
    assert first_runtime is not second_runtime
    assert all(runtime.start_calls == 1 for runtime in runtimes)
    assert all(runtime.stop_calls == 1 for runtime in runtimes)
    assert (
        app.state.connector_parent_runtime_shutdown_confirmed
        is True
    )
    assert (
        app.state.connector_parent_runtime_shutdown_error
        is None
    )


def test_default_runtime_factory_passes_settings_and_session_local(
    tmp_path,
    monkeypatch,
):
    import backend.main as main_module

    captured = {}
    session_factory = object()

    class SpyRuntime:
        def __init__(self, runtime_settings, *, session_factory):
            captured["settings"] = runtime_settings
            captured["session_factory"] = session_factory

    monkeypatch.setattr(
        main_module,
        "ConnectorParentRuntime",
        SpyRuntime,
    )
    monkeypatch.setattr(
        main_module,
        "SessionLocal",
        session_factory,
    )
    runtime_settings = _settings(tmp_path, enabled=True)

    result = _create_connector_parent_runtime(runtime_settings)

    assert isinstance(result, SpyRuntime)
    assert captured["settings"] is runtime_settings
    assert captured["session_factory"] is session_factory
