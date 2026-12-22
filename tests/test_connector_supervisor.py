from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta
import logging
import threading
from uuid import UUID, uuid4

import pytest

from backend.channels.connector_control import (
    ConnectorControlClient,
    ConnectorControlRejected,
    ConnectorControlServer,
    ConnectorControlState,
    ConnectorControlUnavailable,
    ConnectorExpectedIdentity,
)
from backend.channels.connector_supervisor import (
    ConnectorSupervisorError,
    ConnectorSupervisorService,
    ConnectorSupervisorState,
    InvalidSupervisorTransition,
    ManagedWorkerProcess,
    SupervisorOperationTimeout,
    WorkerProcessStartError,
    WorkerProcessStatus,
)


@pytest.fixture(autouse=True)
def _enable_connector_supervisor_logger(monkeypatch):
    logger = logging.getLogger("backend.channels.connector_supervisor")
    monkeypatch.setattr(logger, "disabled", False)
    monkeypatch.setattr(logger, "propagate", True)


class InMemoryControlTransport:
    def __init__(self, state, *, client_pid):
        self.state = state
        self.client_pid = client_pid
        self.requests = []

    def request(self, message):
        self.requests.append(dict(message))
        return self.state.handle_message(message, self.client_pid)


class FakeProcessController:
    def __init__(
        self,
        *,
        auto_exit_on_stop=False,
        force_mode="success",
    ):
        self.auto_exit_on_stop = auto_exit_on_stop
        self.force_mode = force_mode
        self.on_created = None
        self.after_created_wait = None
        self.create_gate = None
        self.force_gate = None
        self.create_error = None
        self.confirm_error = None
        self.active_error = None
        self.release_error = None
        self._lock = threading.RLock()
        self._next_pid = 5000
        self._processes = []
        self._status = {}
        self._exit_events = {}
        self._stop_events = {}
        self.create_calls = 0
        self.stop_calls = 0
        self.force_calls = 0
        self.inspect_calls = 0
        self.release_calls = 0
        self.created = threading.Event()
        self.create_entered = threading.Event()
        self.force_entered = threading.Event()

    @property
    def processes(self):
        with self._lock:
            return list(self._processes)

    def stop_event(self, process):
        return self._stop_events[process.process_id]

    def exit_event(self, process):
        return self._exit_events[process.process_id]

    def create_worker(
        self,
        *,
        connector_id,
        worker_generation,
        control_pipe_name,
    ):
        self.create_calls += 1
        self.create_entered.set()
        if self.create_gate is not None:
            assert self.create_gate.wait(timeout=2.0)
        if self.create_error is not None:
            raise self.create_error
        with self._lock:
            process_id = self._next_pid
            self._next_pid += 1
            started = datetime(2026, 12, 21, 12, 0, tzinfo=UTC) + timedelta(
                seconds=process_id - 5000
            )
            process = ManagedWorkerProcess(
                handle=object(),
                process_id=process_id,
                process_started_at=started,
            )
            self._processes.append(process)
            self._status[process_id] = [
                False,
                1,
                None,
            ]
            self._exit_events[process_id] = threading.Event()
            self._stop_events[process_id] = threading.Event()
        self.created.set()
        if self.on_created is not None:
            self.on_created(process)
        if self.after_created_wait is not None:
            assert self.after_created_wait.wait(timeout=2.0)
        return process

    def request_stop(self, process):
        with self._lock:
            self.stop_calls += 1
            self._stop_events[process.process_id].set()
        if self.auto_exit_on_stop:
            self.complete_exit(process)

    def wait_for_exit(self, process, *, timeout_seconds):
        return self._exit_events[process.process_id].wait(
            timeout=timeout_seconds
        )

    def force_terminate(self, process):
        with self._lock:
            self.force_calls += 1
        self.force_entered.set()
        if self.force_gate is not None:
            assert self.force_gate.wait(timeout=2.0)
        if self.force_mode == "raise":
            raise RuntimeError("force termination failed")
        if self.force_mode == "unconfirmed":
            self.complete_exit(process, active_processes=1)
            return
        self.complete_exit(process)

    def complete_exit(
        self,
        process,
        *,
        active_processes=0,
        exit_code=0,
    ):
        with self._lock:
            self._status[process.process_id] = [
                True,
                active_processes,
                exit_code,
            ]
            self._exit_events[process.process_id].set()

    def inspect(self, process):
        if self.confirm_error is not None:
            raise self.confirm_error
        if self.active_error is not None:
            raise self.active_error
        with self._lock:
            root_exited, active, exit_code = self._status[process.process_id]
            self.inspect_calls += 1
        return WorkerProcessStatus(
            root_exited=root_exited,
            active_processes=active,
            exit_code=exit_code,
        )

    def release_worker(self, process):
        with self._lock:
            self.release_calls += 1
        if self.release_error is not None:
            raise self.release_error


class InterceptingControl:
    def __init__(self, inner, *, on_state=None):
        self.inner = inner
        self._on_state = on_state

    @property
    def state(self):
        snapshot = self.inner.state
        if self._on_state is not None:
            self._on_state(snapshot)
        return snapshot

    def start(self):
        return self.inner.start()

    def wait_ready(self, timeout=5.0):
        return self.inner.wait_ready(timeout)

    def request_stop(self):
        return self.inner.request_stop()

    def bind_identity(self, expected):
        return self.inner.bind_identity(expected)

    def close(self, *, timeout_seconds=2.0):
        return self.inner.close(timeout_seconds=timeout_seconds)


class ConfigurableCloseControl:
    def __init__(
        self,
        inner,
        *,
        result=None,
        error=None,
        ready_entered=None,
        allow_ready=None,
        stop_requested=None,
    ):
        self.inner = inner
        self.result = result
        self.error = error
        self.ready_entered = ready_entered
        self.allow_ready = allow_ready
        self.stop_requested = stop_requested
        self.close_timeouts = []

    @property
    def state(self):
        return self.inner.state

    def start(self):
        return self.inner.start()

    def wait_ready(self, timeout=5.0):
        if self.ready_entered is not None:
            self.ready_entered.set()
        if (
            self.allow_ready is not None
            and not self.allow_ready.wait(timeout=2.0)
        ):
            return False
        return self.inner.wait_ready(timeout)

    def request_stop(self):
        if self.stop_requested is not None:
            self.stop_requested.set()
        return self.inner.request_stop()

    def bind_identity(self, expected):
        return self.inner.bind_identity(expected)

    def close(self, *, timeout_seconds=2.0):
        self.close_timeouts.append(timeout_seconds)
        self.inner.state.close()
        if self.error is not None:
            raise self.error
        return self.result


EXACT_TRUE_CLOSE_CASES = [
    pytest.param(True, ConnectorSupervisorState.STOPPED, id="true"),
    pytest.param(False, ConnectorSupervisorState.QUARANTINED, id="false"),
    pytest.param(None, ConnectorSupervisorState.QUARANTINED, id="none"),
    pytest.param(1, ConnectorSupervisorState.QUARANTINED, id="int-one"),
    pytest.param(
        "closed",
        ConnectorSupervisorState.QUARANTINED,
        id="nonempty-string",
    ),
    pytest.param(
        object(),
        ConnectorSupervisorState.QUARANTINED,
        id="object",
    ),
]


class FakePipe:
    def __init__(self, name):
        self.name = name
        self.ready = threading.Event()
        self._stop = threading.Event()
        self.stopped = False

    def serve_forever(self, _handler):
        self.ready.set()
        self._stop.wait(timeout=5.0)

    def stop(self):
        self.stopped = True
        self._stop.set()


class SupervisorHarness:
    def __init__(
        self,
        controller,
        *,
        generations=None,
        control_wrapper=None,
        **service_options,
    ):
        self.controller = controller
        self.servers = []
        self.pipes = []
        self.worker_threads = []
        self._generations = list(generations or [])
        self._generation_fallback = 0
        self._current_connector_id = None
        self._current_generation = None

        def pipe_factory(name):
            pipe = FakePipe(name)
            self.pipes.append(pipe)
            return pipe

        def control_factory(
            pipe_name,
            connector_id,
            worker_generation,
            registration_timeout,
        ):
            self._current_connector_id = connector_id
            self._current_generation = worker_generation
            server = ConnectorControlServer.pending(
                pipe_name,
                connector_id,
                worker_generation,
                registration_timeout_seconds=registration_timeout,
                identity_matcher=lambda _pid, _started: True,
                pipe_factory=pipe_factory,
            )
            self.servers.append(server)
            if control_wrapper is not None:
                return control_wrapper(server)
            return server

        def generation_factory():
            if self._generations:
                return self._generations.pop(0)
            self._generation_fallback += 1
            return uuid4()

        self.service = ConnectorSupervisorService(
            controller,
            control_factory=control_factory,
            generation_factory=generation_factory,
            pipe_name_factory=lambda cid, generation: (
                f"connector-test-{generation.hex}"
            ),
            startup_timeout_seconds=service_options.pop(
                "startup_timeout_seconds",
                0.5,
            ),
            registration_timeout_seconds=service_options.pop(
                "registration_timeout_seconds",
                0.2,
            ),
            stop_timeout_seconds=service_options.pop(
                "stop_timeout_seconds",
                0.5,
            ),
            force_timeout_seconds=service_options.pop(
                "force_timeout_seconds",
                0.2,
            ),
            monitor_interval_seconds=service_options.pop(
                "monitor_interval_seconds",
                0.01,
            ),
            **service_options,
        )

    def install_worker(
        self,
        *,
        mode="normal",
        allow_register=None,
        allow_running=None,
        failure_code="credential_unavailable",
    ):
        events = {
            "initializing": threading.Event(),
            "running": threading.Event(),
            "registration_rejected": threading.Event(),
        }

        def on_created(process):
            server = self.servers[-1]
            actual = ConnectorExpectedIdentity(
                connector_id=self._current_connector_id,
                worker_generation=self._current_generation,
                process_id=process.process_id,
                process_started_at=process.process_started_at,
            )
            if mode == "wrong_generation":
                client_identity = replace(
                    actual,
                    worker_generation=uuid4(),
                )
            elif mode == "wrong_identity":
                client_identity = replace(
                    actual,
                    process_id=process.process_id + 100,
                )
            else:
                client_identity = actual
            transport = InMemoryControlTransport(
                server.state,
                client_pid=process.process_id,
            )
            client = ConnectorControlClient(
                "in-memory",
                client_identity,
                transport=transport,
            )

            def run_worker_control():
                try:
                    if allow_register is not None:
                        assert allow_register.wait(timeout=2.0)
                    client.register()
                    client.report_state("INITIALIZING")
                    events["initializing"].set()
                    if mode == "init_failure":
                        client.report_failure(failure_code)
                        self.controller.complete_exit(process)
                        return
                    if mode == "registration_timeout":
                        return
                    if allow_running is not None:
                        assert allow_running.wait(timeout=2.0)
                    client.report_state("RUNNING")
                    events["running"].set()
                except ConnectorControlRejected:
                    events["registration_rejected"].set()
                    if mode in {
                        "wrong_generation",
                        "wrong_identity",
                    }:
                        self.controller.complete_exit(process)
                except ConnectorControlUnavailable:
                    events["registration_rejected"].set()

            thread = threading.Thread(
                target=run_worker_control,
                daemon=True,
            )
            self.worker_threads.append(thread)
            thread.start()

        self.controller.on_created = on_created
        return events

    def cleanup(self):
        for thread in self.worker_threads:
            thread.join(timeout=1.0)
        for server in self.servers:
            server.close()


def test_normal_start_running_and_normal_stop_with_confirmed_cleanup(caplog):
    caplog.set_level(
        "INFO",
        logger="backend.channels.connector_supervisor",
    )
    connector_id = uuid4()
    generation = uuid4()
    controller = FakeProcessController(auto_exit_on_stop=True)
    harness = SupervisorHarness(
        controller,
        generations=[generation],
    )
    harness.install_worker()
    try:
        state = harness.service.start_worker(connector_id)
        assert state is ConnectorSupervisorState.RUNNING
        snapshot = harness.service.snapshot(connector_id)
        assert snapshot.generation == generation
        assert snapshot.state_history == (
            ConnectorSupervisorState.STOPPED,
            ConnectorSupervisorState.STARTING,
            ConnectorSupervisorState.INITIALIZING,
            ConnectorSupervisorState.RUNNING,
        )
        assert controller.create_calls == 1
        assert harness.servers[0].state.registered is True
        assert harness.servers[0].state.reported_state == "RUNNING"
        stopped = harness.service.stop_worker(connector_id)
        assert stopped is ConnectorSupervisorState.STOPPED
        snapshot = harness.service.snapshot(connector_id)
        assert snapshot.cleanup_confirmed is True
        assert snapshot.state_history == (
            ConnectorSupervisorState.STOPPED,
            ConnectorSupervisorState.STARTING,
            ConnectorSupervisorState.INITIALIZING,
            ConnectorSupervisorState.RUNNING,
            ConnectorSupervisorState.STOPPING,
            ConnectorSupervisorState.STOPPED,
        )
        assert controller.stop_calls == 1
        assert controller.force_calls == 0
        assert controller.release_calls == 1
        assert harness.servers[0].state.closed is True
        assert f"connector_id={connector_id}" in caplog.text
        assert "pid=5000" in caplog.text
        assert "state=RUNNING" in caplog.text
        assert "state=STOPPED" in caplog.text
        assert "cleanup_confirmed=True" in caplog.text
    finally:
        harness.cleanup()


@pytest.mark.parametrize("mode", ["false", "raise"])
def test_unconfirmed_control_close_quarantines_without_releasing_worker(
    mode,
):
    connector_id = uuid4()
    controller = FakeProcessController(auto_exit_on_stop=True)
    controls = []

    def wrap(inner):
        control = ConfigurableCloseControl(
            inner,
            result=False if mode == "false" else None,
            error=RuntimeError("secret raw detail") if mode == "raise" else None,
        )
        controls.append(control)
        return control

    harness = SupervisorHarness(
        controller,
        control_wrapper=wrap,
        control_close_timeout_seconds=0.05,
    )
    harness.install_worker()
    try:
        assert harness.service.start_worker(connector_id) is (
            ConnectorSupervisorState.RUNNING
        )
        state = harness.service.stop_worker(connector_id)
        snapshot = harness.service.snapshot(connector_id)
        record = harness.service._records[connector_id]
        with pytest.raises(InvalidSupervisorTransition):
            harness.service.start_worker(connector_id)
    finally:
        harness.cleanup()

    assert state is ConnectorSupervisorState.QUARANTINED
    assert snapshot.cleanup_confirmed is False
    assert snapshot.state_history[-2:] == (
        ConnectorSupervisorState.TERMINATING,
        ConnectorSupervisorState.QUARANTINED,
    )
    assert record.process is not None
    assert record.control is controls[0]
    assert record.process_released is False
    assert controller.release_calls == 0
    assert controls[0].close_timeouts == [0.05]


@pytest.mark.parametrize(
    ("close_result", "expected_state"),
    EXACT_TRUE_CLOSE_CASES,
)
def test_control_close_requires_exact_true_on_graceful_cleanup(
    close_result,
    expected_state,
):
    connector_id = uuid4()
    controller = FakeProcessController(auto_exit_on_stop=True)
    controls = []

    def wrap(inner):
        control = ConfigurableCloseControl(inner, result=close_result)
        controls.append(control)
        return control

    harness = SupervisorHarness(
        controller,
        control_wrapper=wrap,
        control_close_timeout_seconds=0.05,
    )
    harness.install_worker()
    try:
        assert harness.service.start_worker(connector_id) is (
            ConnectorSupervisorState.RUNNING
        )
        state = harness.service.stop_worker(connector_id)
        snapshot = harness.service.snapshot(connector_id)
        record = harness.service._records[connector_id]
    finally:
        harness.cleanup()

    assert state is expected_state
    assert record.control is controls[0]
    assert controls[0].close_timeouts == [0.05]
    if expected_state is ConnectorSupervisorState.STOPPED:
        assert snapshot.cleanup_confirmed is True
        assert record.process is not None
        assert record.process_released is True
        assert controller.release_calls == 1
    else:
        assert snapshot.cleanup_confirmed is False
        assert record.process is not None
        assert record.process_released is False
        assert controller.release_calls == 0
        with pytest.raises(InvalidSupervisorTransition):
            harness.service.start_worker(connector_id)


@pytest.mark.parametrize(
    ("close_result", "expected_state"),
    EXACT_TRUE_CLOSE_CASES,
)
def test_control_close_requires_exact_true_on_abnormal_cleanup(
    close_result,
    expected_state,
):
    connector_id = uuid4()
    controller = FakeProcessController(auto_exit_on_stop=True)
    controls = []

    def wrap(inner):
        control = ConfigurableCloseControl(inner, result=close_result)
        controls.append(control)
        return control

    harness = SupervisorHarness(
        controller,
        control_wrapper=wrap,
        control_close_timeout_seconds=0.05,
    )
    harness.install_worker(mode="init_failure")
    try:
        state = harness.service.start_worker(connector_id)
        snapshot = harness.service.snapshot(connector_id)
        record = harness.service._records[connector_id]
    finally:
        harness.cleanup()

    assert state is expected_state
    assert record.control is controls[0]
    if expected_state is ConnectorSupervisorState.STOPPED:
        assert snapshot.cleanup_confirmed is True
        assert record.process is not None
        assert record.process_released is True
        assert controller.release_calls == 1
    else:
        assert snapshot.cleanup_confirmed is False
        assert record.process is not None
        assert record.process_released is False
        assert controller.release_calls == 0
        with pytest.raises(InvalidSupervisorTransition):
            harness.service.start_worker(connector_id)


@pytest.mark.parametrize(
    ("close_result", "expected_state"),
    EXACT_TRUE_CLOSE_CASES,
)
def test_control_close_requires_exact_true_on_before_launch_cleanup(
    close_result,
    expected_state,
):
    connector_id = uuid4()
    controller = FakeProcessController(auto_exit_on_stop=True)
    ready_entered = threading.Event()
    allow_ready = threading.Event()
    stop_requested = threading.Event()
    controls = []

    def wrap(inner):
        control = ConfigurableCloseControl(
            inner,
            result=close_result,
            ready_entered=ready_entered,
            allow_ready=allow_ready,
            stop_requested=stop_requested,
        )
        controls.append(control)
        return control

    harness = SupervisorHarness(
        controller,
        control_wrapper=wrap,
        control_close_timeout_seconds=0.05,
    )
    start_results = []
    stop_results = []
    errors = []

    def start():
        try:
            start_results.append(harness.service.start_worker(connector_id))
        except BaseException as error:
            errors.append(error)

    def stop():
        try:
            stop_results.append(harness.service.stop_worker(connector_id))
        except BaseException as error:
            errors.append(error)

    start_thread = threading.Thread(target=start)
    stop_thread = threading.Thread(target=stop)
    start_thread.start()
    try:
        assert ready_entered.wait(timeout=2.0)
        stop_thread.start()
        assert stop_requested.wait(timeout=2.0)
        allow_ready.set()
        start_thread.join(timeout=2.0)
        stop_thread.join(timeout=2.0)
        snapshot = harness.service.snapshot(connector_id)
        record = harness.service._records[connector_id]
    finally:
        allow_ready.set()
        start_thread.join(timeout=1.0)
        stop_thread.join(timeout=1.0)
        harness.cleanup()

    assert start_thread.is_alive() is False
    assert stop_thread.is_alive() is False
    assert errors == []
    assert start_results == [expected_state]
    assert stop_results == [expected_state]
    assert record.generation is not None
    assert record.control is controls[0]
    assert record.process is None
    assert controller.release_calls == 0
    if expected_state is ConnectorSupervisorState.STOPPED:
        assert snapshot.cleanup_confirmed is True
    else:
        assert snapshot.cleanup_confirmed is False
        with pytest.raises(InvalidSupervisorTransition):
            harness.service.start_worker(connector_id)


class ControlCloseAbort(BaseException):
    pass


def test_control_close_base_exception_on_graceful_cleanup_quarantines():
    connector_id = uuid4()
    controller = FakeProcessController(auto_exit_on_stop=True)
    controls = []

    def wrap(inner):
        control = ConfigurableCloseControl(
            inner,
            error=ControlCloseAbort(),
        )
        controls.append(control)
        return control

    harness = SupervisorHarness(controller, control_wrapper=wrap)
    harness.install_worker()
    try:
        assert harness.service.start_worker(connector_id) is (
            ConnectorSupervisorState.RUNNING
        )
        with pytest.raises(ControlCloseAbort):
            harness.service.stop_worker(connector_id)
        snapshot = harness.service.snapshot(connector_id)
        record = harness.service._records[connector_id]
    finally:
        harness.cleanup()

    assert snapshot.state is ConnectorSupervisorState.QUARANTINED
    assert snapshot.cleanup_confirmed is False
    assert record.process is not None
    assert record.control is controls[0]
    assert record.process_released is False
    assert controller.release_calls == 0


def test_control_close_base_exception_on_abnormal_cleanup_quarantines():
    connector_id = uuid4()
    controller = FakeProcessController(auto_exit_on_stop=True)
    controls = []

    def wrap(inner):
        control = ConfigurableCloseControl(
            inner,
            error=ControlCloseAbort(),
        )
        controls.append(control)
        return control

    harness = SupervisorHarness(controller, control_wrapper=wrap)
    harness.install_worker(mode="init_failure")
    try:
        with pytest.raises(ControlCloseAbort):
            harness.service.start_worker(connector_id)
        snapshot = harness.service.snapshot(connector_id)
        record = harness.service._records[connector_id]
    finally:
        harness.cleanup()

    assert snapshot.state is ConnectorSupervisorState.QUARANTINED
    assert snapshot.cleanup_confirmed is False
    assert record.process is not None
    assert record.control is controls[0]
    assert record.process_released is False
    assert controller.release_calls == 0


def test_control_close_base_exception_before_launch_quarantines():
    connector_id = uuid4()
    controller = FakeProcessController(auto_exit_on_stop=True)
    ready_entered = threading.Event()
    allow_ready = threading.Event()
    stop_requested = threading.Event()
    controls = []

    def wrap(inner):
        control = ConfigurableCloseControl(
            inner,
            error=ControlCloseAbort(),
            ready_entered=ready_entered,
            allow_ready=allow_ready,
            stop_requested=stop_requested,
        )
        controls.append(control)
        return control

    harness = SupervisorHarness(controller, control_wrapper=wrap)
    start_errors = []
    stop_results = []

    def start():
        try:
            harness.service.start_worker(connector_id)
        except BaseException as error:
            start_errors.append(error)

    def stop():
        stop_results.append(harness.service.stop_worker(connector_id))

    start_thread = threading.Thread(target=start)
    stop_thread = threading.Thread(target=stop)
    start_thread.start()
    try:
        assert ready_entered.wait(timeout=2.0)
        stop_thread.start()
        assert stop_requested.wait(timeout=2.0)
        allow_ready.set()
        start_thread.join(timeout=2.0)
        stop_thread.join(timeout=2.0)
        snapshot = harness.service.snapshot(connector_id)
        record = harness.service._records[connector_id]
    finally:
        allow_ready.set()
        start_thread.join(timeout=1.0)
        stop_thread.join(timeout=1.0)
        harness.cleanup()

    assert start_thread.is_alive() is False
    assert stop_thread.is_alive() is False
    assert len(start_errors) == 1
    assert isinstance(start_errors[0], ControlCloseAbort)
    assert stop_results == [ConnectorSupervisorState.QUARANTINED]
    assert snapshot.state is ConnectorSupervisorState.QUARANTINED
    assert snapshot.cleanup_confirmed is False
    assert record.generation is not None
    assert record.control is controls[0]
    assert record.process is None
    assert controller.release_calls == 0


@pytest.mark.parametrize("mode", ["wrong_generation", "wrong_identity"])
def test_registration_rejection_never_reaches_running(mode):
    connector_id = uuid4()
    controller = FakeProcessController(auto_exit_on_stop=True)
    harness = SupervisorHarness(controller)
    events = harness.install_worker(mode=mode)
    try:
        state = harness.service.start_worker(connector_id)
        snapshot = harness.service.snapshot(connector_id)
    finally:
        harness.cleanup()

    assert state is ConnectorSupervisorState.STOPPED
    assert snapshot.failure_code is not None
    assert ConnectorSupervisorState.INITIALIZING not in snapshot.state_history
    assert ConnectorSupervisorState.RUNNING not in snapshot.state_history
    assert snapshot.cleanup_confirmed is True
    assert harness.servers[0].state.registered is False
    assert events["registration_rejected"].is_set()


def test_registration_timeout_fails_and_forces_cleanup():
    connector_id = uuid4()
    controller = FakeProcessController(auto_exit_on_stop=True)
    harness = SupervisorHarness(
        controller,
        registration_timeout_seconds=0.02,
        startup_timeout_seconds=0.05,
        monitor_interval_seconds=0.005,
    )
    events = harness.install_worker(mode="registration_timeout")
    controller.after_created_wait = events["registration_rejected"]
    try:
        state = harness.service.start_worker(connector_id)
        snapshot = harness.service.snapshot(connector_id)
    finally:
        harness.cleanup()

    assert state is ConnectorSupervisorState.STOPPED
    assert snapshot.failure_code == "registration_timeout"
    assert ConnectorSupervisorState.RUNNING not in snapshot.state_history
    assert harness.servers[0].state.registered is False
    assert controller.force_calls == 1
    assert snapshot.cleanup_confirmed is True


def test_initializing_failure_reports_fixed_code_and_cleans_process(caplog):
    caplog.set_level(
        "INFO",
        logger="backend.channels.connector_supervisor",
    )
    connector_id = uuid4()
    controller = FakeProcessController(auto_exit_on_stop=True)
    harness = SupervisorHarness(controller)
    harness.install_worker(
        mode="init_failure",
        failure_code="credential_unavailable",
    )
    try:
        state = harness.service.start_worker(connector_id)
        snapshot = harness.service.snapshot(connector_id)
    finally:
        harness.cleanup()

    assert state is ConnectorSupervisorState.STOPPED
    assert snapshot.failure_code == "credential_unavailable"
    assert snapshot.state_history == (
        ConnectorSupervisorState.STOPPED,
        ConnectorSupervisorState.STARTING,
        ConnectorSupervisorState.INITIALIZING,
        ConnectorSupervisorState.FAILED,
        ConnectorSupervisorState.TERMINATING,
        ConnectorSupervisorState.STOPPED,
    )
    assert snapshot.cleanup_confirmed is True
    assert controller.force_calls == 0
    assert f"connector_id={connector_id}" in caplog.text
    assert "pid=5000" in caplog.text
    assert "failure_code=credential_unavailable" in caplog.text
    assert "state=FAILED" in caplog.text


def test_running_worker_unexpected_exit_is_detected_by_parent_poll(caplog):
    caplog.set_level(
        "INFO",
        logger="backend.channels.connector_supervisor",
    )
    connector_id = uuid4()
    controller = FakeProcessController(auto_exit_on_stop=True)
    harness = SupervisorHarness(controller)
    harness.install_worker()
    try:
        assert harness.service.start_worker(connector_id) is ConnectorSupervisorState.RUNNING
        process = controller.processes[0]
        controller.complete_exit(process, exit_code=37)

        state = harness.service.poll_worker(connector_id)
        snapshot = harness.service.snapshot(connector_id)
    finally:
        harness.cleanup()

    assert state is ConnectorSupervisorState.STOPPED
    assert snapshot.failure_code == "worker_exited"
    assert snapshot.state_history[-3:] == (
        ConnectorSupervisorState.FAILED,
        ConnectorSupervisorState.TERMINATING,
        ConnectorSupervisorState.STOPPED,
    )
    assert snapshot.cleanup_confirmed is True
    assert harness.servers[0].state.closed is True
    assert "failure_code=worker_exited" in caplog.text
    assert "exit_code=37" in caplog.text
    assert "state=FAILED" in caplog.text


def test_stop_timeout_forces_termination_and_confirms_before_stopped():
    connector_id = uuid4()
    controller = FakeProcessController(
        auto_exit_on_stop=False,
        force_mode="success",
    )
    harness = SupervisorHarness(
        controller,
        stop_timeout_seconds=0.02,
        force_timeout_seconds=0.1,
    )
    harness.install_worker()
    try:
        assert harness.service.start_worker(connector_id) is ConnectorSupervisorState.RUNNING
        state = harness.service.stop_worker(connector_id)
        snapshot = harness.service.snapshot(connector_id)
    finally:
        harness.cleanup()

    assert state is ConnectorSupervisorState.STOPPED
    assert controller.stop_calls == 1
    assert controller.force_calls == 1
    assert snapshot.state_history[-3:] == (
        ConnectorSupervisorState.STOPPING,
        ConnectorSupervisorState.TERMINATING,
        ConnectorSupervisorState.STOPPED,
    )
    assert snapshot.cleanup_confirmed is True


def test_force_termination_failure_quarantines_and_blocks_restart():
    connector_id = uuid4()
    controller = FakeProcessController(
        auto_exit_on_stop=False,
        force_mode="raise",
    )
    harness = SupervisorHarness(
        controller,
        stop_timeout_seconds=0.02,
    )
    harness.install_worker()
    try:
        assert harness.service.start_worker(connector_id) is ConnectorSupervisorState.RUNNING
        state = harness.service.stop_worker(connector_id)
        snapshot = harness.service.snapshot(connector_id)
        with pytest.raises(InvalidSupervisorTransition):
            harness.service.start_worker(connector_id)
        create_calls = controller.create_calls
    finally:
        harness.cleanup()

    assert state is ConnectorSupervisorState.QUARANTINED
    assert snapshot.state_history[-3:] == (
        ConnectorSupervisorState.STOPPING,
        ConnectorSupervisorState.TERMINATING,
        ConnectorSupervisorState.QUARANTINED,
    )
    assert snapshot.cleanup_confirmed is False
    assert controller.create_calls == create_calls == 1
    assert controller.release_calls == 0


def test_root_exit_with_active_descendants_requires_force_confirmation():
    connector_id = uuid4()
    controller = FakeProcessController(
        auto_exit_on_stop=False,
        force_mode="success",
    )
    harness = SupervisorHarness(
        controller,
        stop_timeout_seconds=1.0,
    )
    harness.install_worker()
    try:
        assert harness.service.start_worker(connector_id) is ConnectorSupervisorState.RUNNING
        process = controller.processes[0]
        results = []
        stop_thread = threading.Thread(
            target=lambda: results.append(
                harness.service.stop_worker(connector_id)
            )
        )
        stop_thread.start()
        assert controller.stop_event(process).wait(timeout=1.0)
        assert harness.service.state(connector_id) is ConnectorSupervisorState.STOPPING

        controller.complete_exit(process, active_processes=1)
        stop_thread.join(timeout=1.0)
        snapshot = harness.service.snapshot(connector_id)
    finally:
        harness.cleanup()

    assert stop_thread.is_alive() is False
    assert results == [ConnectorSupervisorState.STOPPED]
    assert controller.force_calls == 1
    assert snapshot.state_history[-3:] == (
        ConnectorSupervisorState.STOPPING,
        ConnectorSupervisorState.TERMINATING,
        ConnectorSupervisorState.STOPPED,
    )
    assert snapshot.cleanup_confirmed is True


def test_old_generation_must_finish_cleanup_before_new_generation():
    connector_id = uuid4()
    first_generation = uuid4()
    second_generation = uuid4()
    controller = FakeProcessController(auto_exit_on_stop=False)
    harness = SupervisorHarness(
        controller,
        generations=[first_generation, second_generation],
        stop_timeout_seconds=1.0,
    )
    harness.install_worker()
    try:
        assert harness.service.start_worker(connector_id) is ConnectorSupervisorState.RUNNING
        first_process = controller.processes[0]
        stop_results = []
        stop_thread = threading.Thread(
            target=lambda: stop_results.append(
                harness.service.stop_worker(connector_id)
            )
        )
        stop_thread.start()
        assert controller.stop_event(first_process).wait(timeout=1.0)
        assert harness.service.state(connector_id) is ConnectorSupervisorState.STOPPING
        with pytest.raises(InvalidSupervisorTransition):
            harness.service.start_worker(connector_id)

        controller.complete_exit(first_process)
        stop_thread.join(timeout=1.0)
        assert stop_results == [ConnectorSupervisorState.STOPPED]
        old_server = harness.servers[0]
        assert old_server.state.closed is True

        controller.auto_exit_on_stop = True
        assert harness.service.start_worker(connector_id) is ConnectorSupervisorState.RUNNING
        snapshot = harness.service.snapshot(connector_id)
        second_process = controller.processes[1]
        stale_message = {
            "connector_id": str(connector_id),
            "worker_generation": str(first_generation),
            "process_id": second_process.process_id,
            "process_started_at": second_process.process_started_at.isoformat(),
            "message_type": "report_state",
            "payload": {"state": "RUNNING"},
        }
        stale_result = harness.servers[1].state.handle_message(
            stale_message,
            second_process.process_id,
        )
        old_result = old_server.state.handle_message(
            {
                **stale_message,
                "worker_generation": str(first_generation),
                "process_id": first_process.process_id,
                "process_started_at": first_process.process_started_at.isoformat(),
            },
            first_process.process_id,
        )
        assert snapshot.generation == second_generation
        assert snapshot.generation != first_generation
        assert stale_result["code"] == "stale_generation"
        assert old_result["code"] == "ipc_unavailable"
        assert harness.service.stop_worker(
            connector_id
        ) is ConnectorSupervisorState.STOPPED
    finally:
        harness.cleanup()


def test_stop_during_startup_converges_to_stopped_without_running():
    connector_id = uuid4()
    allow_running = threading.Event()
    controller = FakeProcessController(auto_exit_on_stop=True)
    harness = SupervisorHarness(controller)
    events = harness.install_worker(allow_running=allow_running)
    start_result = []
    start_thread = threading.Thread(
        target=lambda: start_result.append(
            harness.service.start_worker(connector_id)
        )
    )
    try:
        start_thread.start()
        assert events["initializing"].wait(timeout=1.0)
        stopped = harness.service.stop_worker(connector_id)
        start_thread.join(timeout=1.0)
        snapshot = harness.service.snapshot(connector_id)
    finally:
        allow_running.set()
        start_thread.join(timeout=1.0)
        harness.cleanup()

    assert start_thread.is_alive() is False
    assert start_result == [ConnectorSupervisorState.STOPPED]
    assert stopped is ConnectorSupervisorState.STOPPED
    assert ConnectorSupervisorState.RUNNING not in snapshot.state_history
    assert snapshot.cleanup_confirmed is True


def test_stop_after_starting_snapshot_prevents_initializing_transition():
    connector_id = uuid4()
    allow_register = threading.Event()
    snapshot_entered = threading.Event()
    service_holder = {}
    triggered = False

    def on_state(snapshot):
        nonlocal triggered
        if not snapshot.registered and not triggered:
            triggered = True
            snapshot_entered.set()
            service = service_holder["service"]
            with service._condition:
                record = service._records[connector_id]
                assert service._condition.wait_for(
                    lambda: record.stop_requested,
                    timeout=2.0,
                )

    controller = FakeProcessController(auto_exit_on_stop=True)
    harness = SupervisorHarness(
        controller,
        control_wrapper=lambda control: InterceptingControl(
            control,
            on_state=on_state,
        ),
    )
    service_holder["service"] = harness.service
    harness.install_worker(allow_register=allow_register)
    start_results = []
    stop_results = []
    start_thread = threading.Thread(
        target=lambda: start_results.append(
            harness.service.start_worker(connector_id)
        )
    )
    stop_thread = threading.Thread(
        target=lambda: stop_results.append(
            harness.service.stop_worker(connector_id)
        )
    )
    try:
        start_thread.start()
        assert snapshot_entered.wait(timeout=2.0)
        stop_thread.start()
        start_thread.join(timeout=2.0)
        stop_thread.join(timeout=2.0)
        snapshot = harness.service.snapshot(connector_id)
    finally:
        allow_register.set()
        start_thread.join(timeout=1.0)
        stop_thread.join(timeout=1.0)
        harness.cleanup()

    assert start_thread.is_alive() is False
    assert stop_thread.is_alive() is False
    assert start_results == [ConnectorSupervisorState.STOPPED]
    assert stop_results == [ConnectorSupervisorState.STOPPED]
    assert ConnectorSupervisorState.INITIALIZING not in snapshot.state_history
    assert ConnectorSupervisorState.RUNNING not in snapshot.state_history
    assert controller.stop_calls == 1


def test_stop_during_initializing_prevents_running_transition():
    connector_id = uuid4()
    allow_running = threading.Event()
    controller = FakeProcessController(auto_exit_on_stop=True)
    harness = SupervisorHarness(controller)
    harness.install_worker(allow_running=allow_running)
    start_results = []
    start_thread = threading.Thread(
        target=lambda: start_results.append(
            harness.service.start_worker(connector_id)
        )
    )
    try:
        start_thread.start()
        with harness.service._condition:
            record = harness.service._records[connector_id]
            assert harness.service._condition.wait_for(
                lambda: record.state
                is ConnectorSupervisorState.INITIALIZING,
                timeout=2.0,
            )
        stopped = harness.service.stop_worker(connector_id)
        start_thread.join(timeout=2.0)
        snapshot = harness.service.snapshot(connector_id)
    finally:
        allow_running.set()
        start_thread.join(timeout=1.0)
        harness.cleanup()

    assert start_thread.is_alive() is False
    assert start_results == [ConnectorSupervisorState.STOPPED]
    assert stopped is ConnectorSupervisorState.STOPPED
    assert ConnectorSupervisorState.RUNNING not in snapshot.state_history
    assert controller.stop_calls == 1


def test_stop_after_running_snapshot_prevents_running_transition():
    connector_id = uuid4()
    snapshot_entered = threading.Event()
    service_holder = {}
    triggered = False

    def on_state(snapshot):
        nonlocal triggered
        if (
            snapshot.registered
            and snapshot.reported_state == "RUNNING"
            and not triggered
        ):
            triggered = True
            snapshot_entered.set()
            service = service_holder["service"]
            with service._condition:
                record = service._records[connector_id]
                assert service._condition.wait_for(
                    lambda: record.stop_requested,
                    timeout=2.0,
                )

    controller = FakeProcessController(auto_exit_on_stop=True)
    harness = SupervisorHarness(
        controller,
        control_wrapper=lambda control: InterceptingControl(
            control,
            on_state=on_state,
        ),
    )
    service_holder["service"] = harness.service
    harness.install_worker()
    start_results = []
    stop_results = []
    start_thread = threading.Thread(
        target=lambda: start_results.append(
            harness.service.start_worker(connector_id)
        )
    )
    stop_thread = threading.Thread(
        target=lambda: stop_results.append(
            harness.service.stop_worker(connector_id)
        )
    )
    try:
        start_thread.start()
        assert snapshot_entered.wait(timeout=2.0)
        stop_thread.start()
        start_thread.join(timeout=2.0)
        stop_thread.join(timeout=2.0)
        snapshot = harness.service.snapshot(connector_id)
    finally:
        start_thread.join(timeout=1.0)
        stop_thread.join(timeout=1.0)
        harness.cleanup()

    assert start_thread.is_alive() is False
    assert stop_thread.is_alive() is False
    assert start_results == [ConnectorSupervisorState.STOPPED]
    assert stop_results == [ConnectorSupervisorState.STOPPED]
    assert ConnectorSupervisorState.RUNNING not in snapshot.state_history
    assert controller.stop_calls == 1


def test_unexpected_cleanup_failure_quarantines_and_releases_waiters(
    monkeypatch,
):
    connector_id = uuid4()
    force_gate = threading.Event()
    waiter_entered = threading.Event()
    controller = FakeProcessController(auto_exit_on_stop=False)
    controller.force_gate = force_gate
    harness = SupervisorHarness(
        controller,
        stop_timeout_seconds=0.02,
        force_timeout_seconds=0.5,
    )
    harness.install_worker()
    assert harness.service.start_worker(connector_id) is (
        ConnectorSupervisorState.RUNNING
    )
    record = harness.service._records[connector_id]
    original_process = record.process
    original_control = record.control

    def unexpected_finish_failure(_record, *, confirmed):
        raise RuntimeError("unexpected cleanup failure")

    original_wait = harness.service._wait_for_cleanup

    def observed_wait(_record, timeout_seconds):
        waiter_entered.set()
        return original_wait(_record, timeout_seconds)

    monkeypatch.setattr(
        harness.service,
        "_finish_cleanup_locked",
        unexpected_finish_failure,
    )
    monkeypatch.setattr(
        harness.service,
        "_wait_for_cleanup",
        observed_wait,
    )
    owner_results = []
    waiter_results = []
    owner_thread = threading.Thread(
        target=lambda: owner_results.append(
            harness.service.stop_worker(connector_id)
        )
    )
    waiter_thread = threading.Thread(
        target=lambda: waiter_results.append(
            harness.service.stop_worker(connector_id)
        )
    )
    try:
        owner_thread.start()
        assert controller.force_entered.wait(timeout=2.0)
        waiter_thread.start()
        assert waiter_entered.wait(timeout=2.0)
        force_gate.set()
        owner_thread.join(timeout=2.0)
        waiter_thread.join(timeout=2.0)
        snapshot = harness.service.snapshot(connector_id)
    finally:
        force_gate.set()
        owner_thread.join(timeout=1.0)
        waiter_thread.join(timeout=1.0)
        harness.cleanup()

    assert owner_thread.is_alive() is False
    assert waiter_thread.is_alive() is False
    assert owner_results == [ConnectorSupervisorState.QUARANTINED]
    assert waiter_results == [ConnectorSupervisorState.QUARANTINED]
    assert snapshot.state is ConnectorSupervisorState.QUARANTINED
    assert snapshot.failure_code == "cleanup_internal_error"
    assert snapshot.cleanup_confirmed is False
    assert record.process is original_process
    assert record.control is original_control
    assert record.cleanup_active is False
    assert controller.force_calls == 1


def test_cleanup_method_entry_failure_releases_ownership(monkeypatch):
    connector_id = uuid4()
    controller = FakeProcessController(auto_exit_on_stop=True)
    harness = SupervisorHarness(controller)
    harness.install_worker()
    assert harness.service.start_worker(connector_id) is (
        ConnectorSupervisorState.RUNNING
    )
    record = harness.service._records[connector_id]
    original_process = record.process
    original_control = record.control

    def fail_before_cleanup_body(_record):
        raise RuntimeError("cleanup dispatch failed")

    monkeypatch.setattr(
        harness.service,
        "_execute_graceful_cleanup",
        fail_before_cleanup_body,
    )
    try:
        state = harness.service.stop_worker(connector_id)
        snapshot = harness.service.snapshot(connector_id)
    finally:
        harness.cleanup()

    assert state is ConnectorSupervisorState.QUARANTINED
    assert snapshot.state is ConnectorSupervisorState.QUARANTINED
    assert snapshot.failure_code == "cleanup_internal_error"
    assert record.cleanup_active is False
    assert record.cleanup_token is None
    assert record.process is original_process
    assert record.control is original_control
    assert controller.release_calls == 0


def test_cleanup_base_exception_quarantines_then_propagates(monkeypatch):
    class CleanupAbort(BaseException):
        pass

    connector_id = uuid4()
    controller = FakeProcessController(auto_exit_on_stop=True)
    harness = SupervisorHarness(controller)
    harness.install_worker()
    assert harness.service.start_worker(connector_id) is (
        ConnectorSupervisorState.RUNNING
    )
    record = harness.service._records[connector_id]

    def abort_cleanup(_record):
        raise CleanupAbort()

    monkeypatch.setattr(
        harness.service,
        "_execute_graceful_cleanup",
        abort_cleanup,
    )
    try:
        with pytest.raises(CleanupAbort):
            harness.service.stop_worker(connector_id)
        snapshot = harness.service.snapshot(connector_id)
    finally:
        harness.cleanup()

    assert snapshot.state is ConnectorSupervisorState.QUARANTINED
    assert snapshot.failure_code == "cleanup_internal_error"
    assert record.cleanup_active is False
    assert record.cleanup_token is None
    assert controller.release_calls == 0


def test_startup_monitor_exception_cleans_to_terminal_state():
    connector_id = uuid4()
    observation_failed = False

    def fail_running_observation(snapshot):
        nonlocal observation_failed
        if (
            snapshot.registered
            and snapshot.reported_state == "RUNNING"
            and not observation_failed
        ):
            observation_failed = True
            raise RuntimeError("control snapshot failed")

    controller = FakeProcessController(auto_exit_on_stop=True)
    harness = SupervisorHarness(
        controller,
        control_wrapper=lambda control: InterceptingControl(
            control,
            on_state=fail_running_observation,
        ),
    )
    harness.install_worker()
    try:
        state = harness.service.start_worker(connector_id)
        snapshot = harness.service.snapshot(connector_id)
    finally:
        harness.cleanup()

    record = harness.service._records[connector_id]
    assert observation_failed is True
    assert state is ConnectorSupervisorState.STOPPED
    assert snapshot.failure_code == "startup_failed"
    assert ConnectorSupervisorState.RUNNING not in snapshot.state_history
    assert record.cleanup_active is False
    assert record.cleanup_token is None
    assert record.process_released is True
    assert controller.release_calls == 1


def test_initial_startup_base_exception_quarantines_then_propagates():
    class StartupAbort(BaseException):
        pass

    connector_id = uuid4()
    controller = FakeProcessController(auto_exit_on_stop=True)

    def abort_creation(**_kwargs):
        raise StartupAbort()

    controller.create_worker = abort_creation
    harness = SupervisorHarness(controller)
    try:
        with pytest.raises(StartupAbort):
            harness.service.start_worker(connector_id)
        snapshot = harness.service.snapshot(connector_id)
        record = harness.service._records[connector_id]
    finally:
        harness.cleanup()

    assert snapshot.state is ConnectorSupervisorState.QUARANTINED
    assert snapshot.failure_code == "startup_failed"
    assert record.startup_active is False
    assert record.cleanup_active is False
    assert record.cleanup_token is None
    assert controller.release_calls == 0


def test_process_release_failure_quarantines_without_clearing_references():
    connector_id = uuid4()
    controller = FakeProcessController(auto_exit_on_stop=True)
    controller.release_error = RuntimeError("handle release failed")
    harness = SupervisorHarness(controller)
    harness.install_worker()
    try:
        assert harness.service.start_worker(connector_id) is (
            ConnectorSupervisorState.RUNNING
        )
        state = harness.service.stop_worker(connector_id)
        snapshot = harness.service.snapshot(connector_id)
        record = harness.service._records[connector_id]
    finally:
        harness.cleanup()

    assert state is ConnectorSupervisorState.QUARANTINED
    assert snapshot.cleanup_confirmed is False
    assert record.process is not None
    assert record.control is not None
    assert record.process_released is False
    assert controller.release_calls == 1


def test_generation_uuid_cannot_repeat_after_intervening_generation():
    connector_id = uuid4()
    first_generation = uuid4()
    second_generation = uuid4()
    controller = FakeProcessController(auto_exit_on_stop=True)
    harness = SupervisorHarness(
        controller,
        generations=[
            first_generation,
            second_generation,
            first_generation,
        ],
    )
    harness.install_worker()
    try:
        assert harness.service.start_worker(connector_id) is (
            ConnectorSupervisorState.RUNNING
        )
        assert harness.service.stop_worker(connector_id) is (
            ConnectorSupervisorState.STOPPED
        )
        assert harness.service.start_worker(connector_id) is (
            ConnectorSupervisorState.RUNNING
        )
        assert harness.service.stop_worker(connector_id) is (
            ConnectorSupervisorState.STOPPED
        )
        with pytest.raises(ValueError, match="generation must be unique"):
            harness.service.start_worker(connector_id)
        snapshot = harness.service.snapshot(connector_id)
    finally:
        harness.cleanup()

    assert snapshot.generation == second_generation
    assert snapshot.state is ConnectorSupervisorState.STOPPED
    assert controller.create_calls == 2
    assert len(harness.servers) == 2


def test_generation_uuid_from_failed_start_is_not_reused():
    connector_id = uuid4()
    failed_generation = uuid4()
    controller = FakeProcessController(auto_exit_on_stop=True)
    controller.create_error = WorkerProcessStartError(
        cleanup_confirmed=True
    )
    harness = SupervisorHarness(
        controller,
        generations=[failed_generation, failed_generation],
    )
    try:
        assert harness.service.start_worker(connector_id) is (
            ConnectorSupervisorState.STOPPED
        )
        with pytest.raises(ValueError, match="generation must be unique"):
            harness.service.start_worker(connector_id)
        snapshot = harness.service.snapshot(connector_id)
    finally:
        harness.cleanup()

    assert snapshot.generation == failed_generation
    assert snapshot.state is ConnectorSupervisorState.STOPPED
    assert controller.create_calls == 1
    assert len(harness.servers) == 1


def test_multiple_concurrent_stops_share_one_cleanup_owner():
    connector_id = uuid4()
    controller = FakeProcessController(auto_exit_on_stop=False)
    harness = SupervisorHarness(
        controller,
        stop_timeout_seconds=1.0,
    )
    harness.install_worker()
    try:
        assert harness.service.start_worker(connector_id) is ConnectorSupervisorState.RUNNING
        process = controller.processes[0]
        barrier = threading.Barrier(3)
        results = []

        def stop_worker():
            barrier.wait(timeout=2.0)
            results.append(harness.service.stop_worker(connector_id))

        first = threading.Thread(target=stop_worker)
        second = threading.Thread(target=stop_worker)
        first.start()
        second.start()
        barrier.wait(timeout=2.0)
        assert controller.stop_event(process).wait(timeout=1.0)
        assert controller.stop_calls == 1
        assert first.is_alive()
        assert second.is_alive()

        controller.complete_exit(process)
        first.join(timeout=1.0)
        second.join(timeout=1.0)
        snapshot = harness.service.snapshot(connector_id)
    finally:
        harness.cleanup()

    assert results == [
        ConnectorSupervisorState.STOPPED,
        ConnectorSupervisorState.STOPPED,
    ]
    assert controller.stop_calls == 1
    assert controller.force_calls == 0
    assert snapshot.state_history.count(
        ConnectorSupervisorState.STOPPING
    ) == 1


def test_failed_cleanup_in_progress_blocks_start_and_quarantined_blocks_forever():
    connector_id = uuid4()
    force_gate = threading.Event()
    controller = FakeProcessController(auto_exit_on_stop=False)
    controller.force_gate = force_gate
    harness = SupervisorHarness(controller)
    harness.install_worker()
    try:
        assert harness.service.start_worker(connector_id) is ConnectorSupervisorState.RUNNING
        process = controller.processes[0]
        server = harness.servers[0]
        client = ConnectorControlClient(
            "in-memory",
            ConnectorExpectedIdentity(
                connector_id=connector_id,
                worker_generation=harness.service.snapshot(connector_id).generation,
                process_id=process.process_id,
                process_started_at=process.process_started_at,
            ),
            transport=InMemoryControlTransport(
                server.state,
                client_pid=process.process_id,
            ),
        )
        client.report_failure("runtime_failed")
        poll_results = []
        poll_thread = threading.Thread(
            target=lambda: poll_results.append(
                harness.service.poll_worker(connector_id)
            )
        )
        poll_thread.start()
        assert controller.force_entered.wait(timeout=1.0)
        snapshot = harness.service.snapshot(connector_id)
        with pytest.raises(InvalidSupervisorTransition):
            harness.service.start_worker(connector_id)

        force_gate.set()
        poll_thread.join(timeout=1.0)
        final_snapshot = harness.service.snapshot(connector_id)
    finally:
        force_gate.set()
        harness.cleanup()

    assert poll_thread.is_alive() is False
    assert poll_results == [ConnectorSupervisorState.STOPPED]
    assert ConnectorSupervisorState.FAILED in snapshot.state_history
    assert snapshot.state is ConnectorSupervisorState.TERMINATING
    assert final_snapshot.cleanup_confirmed is True
    assert controller.create_calls == 1


def test_unconfirmed_process_status_enters_quarantined():
    connector_id = uuid4()
    controller = FakeProcessController(auto_exit_on_stop=True)
    harness = SupervisorHarness(controller)
    harness.install_worker()
    try:
        assert harness.service.start_worker(connector_id) is ConnectorSupervisorState.RUNNING
        controller.active_error = RuntimeError("cannot query job")
        state = harness.service.poll_worker(connector_id)
        snapshot = harness.service.snapshot(connector_id)
        with pytest.raises(InvalidSupervisorTransition):
            harness.service.start_worker(connector_id)
    finally:
        harness.cleanup()

    assert state is ConnectorSupervisorState.QUARANTINED
    assert snapshot.cleanup_confirmed is False
    assert snapshot.state_history[-3:] == (
        ConnectorSupervisorState.FAILED,
        ConnectorSupervisorState.TERMINATING,
        ConnectorSupervisorState.QUARANTINED,
    )


def test_worker_start_error_with_confirmed_absent_cleans_to_stopped():
    connector_id = uuid4()
    controller = FakeProcessController(auto_exit_on_stop=True)
    controller.create_error = WorkerProcessStartError(
        cleanup_confirmed=True
    )
    harness = SupervisorHarness(controller)
    harness.install_worker()
    try:
        state = harness.service.start_worker(connector_id)
        snapshot = harness.service.snapshot(connector_id)
    finally:
        harness.cleanup()

    assert state is ConnectorSupervisorState.STOPPED
    assert snapshot.failure_code == "worker_start_failed"
    assert snapshot.cleanup_confirmed is True
    assert snapshot.state_history == (
        ConnectorSupervisorState.STOPPED,
        ConnectorSupervisorState.STARTING,
        ConnectorSupervisorState.FAILED,
        ConnectorSupervisorState.TERMINATING,
        ConnectorSupervisorState.STOPPED,
    )


def test_worker_start_error_without_cleanup_confirmation_quarantines():
    connector_id = uuid4()
    controller = FakeProcessController(auto_exit_on_stop=True)
    controller.create_error = WorkerProcessStartError(
        cleanup_confirmed=False
    )
    harness = SupervisorHarness(controller)
    harness.install_worker()
    try:
        state = harness.service.start_worker(connector_id)
        snapshot = harness.service.snapshot(connector_id)
    finally:
        harness.cleanup()

    assert state is ConnectorSupervisorState.QUARANTINED
    assert snapshot.failure_code == "worker_start_failed"
    assert snapshot.cleanup_confirmed is False

