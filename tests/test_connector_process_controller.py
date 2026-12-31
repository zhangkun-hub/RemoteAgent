from __future__ import annotations

from datetime import UTC, datetime
import logging
import os
from pathlib import Path
import sys
import threading
import time
from uuid import uuid4

import pytest
from pydantic import ValidationError
from sqlalchemy.engine import make_url

import backend.channels.connector_process_controller as controller_module
import backend.process.windows_job as windows_job_module
from backend.channels.connector_process_controller import (
    ConnectorProcessControllerError,
    WindowsConnectorProcessController,
    _CtypesWindowsWorkerBackend,
    _sqlite_database_path_is_absolute,
    _validated_worker_database_url,
    _worker_environment,
    connector_worker_environment,
)
from backend.channels.connector_supervisor import (
    ManagedWorkerProcess,
    WorkerProcessStartError,
    WorkerProcessStatus,
)
from backend.logging_config import resolve_connector_log_path
from backend.process.identity import process_identity_matches, process_started_at
from backend.process.windows_job import WindowsJobInitializationError
from backend.settings import Settings


@pytest.fixture(autouse=True)
def _enable_connector_process_logger(monkeypatch):
    logger = logging.getLogger(
        "backend.channels.connector_process_controller"
    )
    monkeypatch.setattr(logger, "disabled", False)
    monkeypatch.setattr(logger, "propagate", True)


class FakeJob:
    def __init__(self):
        self.process = None
        self.process_in_job = True
        self.terminate_calls = 0
        self.wait_calls = 0
        self.close_calls = 0
        self.terminate_error = None
        self.wait_result = True
        self.close_results = []
        self.active_error = None
        self.active_override = None

    def terminate(self):
        self.terminate_calls += 1
        if self.terminate_error is not None:
            raise self.terminate_error
        if self.process is not None and self.process_in_job:
            self.process.alive = False

    def wait_until_empty(self, timeout_seconds):
        self.wait_calls += 1
        if self.wait_result is True:
            return (
                self.process is None
                or not self.process.alive
                or not self.process_in_job
            )
        return bool(self.wait_result)

    def active_processes(self):
        if self.active_error is not None:
            raise self.active_error
        if self.active_override is not None:
            return self.active_override
        return int(
            self.process is not None
            and self.process.alive
            and self.process_in_job
        )

    def close_checked(self):
        self.close_calls += 1
        if self.close_results:
            return self.close_results.pop(0)
        return True


class FakeProcess:
    def __init__(self, pid=1234, *, alive=True):
        self.pid = pid
        self.alive = alive
        self.close_calls = 0
        self.close_results = []

    def poll(self):
        return None if self.alive else 7

    def terminate(self):
        self.alive = False

    def wait(self, timeout):
        if self.alive:
            raise TimeoutError("process did not exit")
        return 7

    def close_checked(self):
        self.close_calls += 1
        if self.close_results:
            return self.close_results.pop(0)
        return True


class FakeBackend:
    def __init__(self):
        self.job = None
        self.process = FakeProcess()
        self.created = []
        self.closed_handles = []
        self.in_job = True
        self.actual_in_job = True
        self.started = datetime(2026, 12, 21, tzinfo=UTC)
        self.creation_time = self.started
        self.resume_result = 1
        self.raise_after_create = None
        self.raise_before_create = None
        self.close_handle_results = []
        self.create_job_error = None
        self.wait_result = True
        self.terminated_processes = 0
        self.terminate_process_effective = True
        self.wait_process_result = None
        self.wait_process_error = None

    def create_job(self):
        if self.create_job_error is not None:
            raise self.create_job_error
        self.job = FakeJob()
        self.job.wait_result = self.wait_result
        return self.job

    def create_suspended_process(
        self,
        job,
        owned,
        *,
        command,
        cwd,
        env,
    ):
        self.created.append((command, cwd, env))
        if self.raise_before_create is not None:
            error = self.raise_before_create
            self.raise_before_create = None
            raise error
        job.process = self.process
        job.process_in_job = self.actual_in_job
        owned.process = self.process
        owned.thread_handle = 99
        if self.raise_after_create is not None:
            error = self.raise_after_create
            self.raise_after_create = None
            raise error

    def is_process_in_job(self, job, process):
        return self.in_job

    def process_creation_time(self, process):
        return self.creation_time

    def resume_thread(self, thread_handle):
        return self.resume_result

    def terminate_process(self, process):
        self.terminated_processes += 1
        if self.terminate_process_effective:
            process.terminate()

    def wait_process(self, process, timeout):
        if self.wait_process_error is not None:
            raise self.wait_process_error
        if self.wait_process_result is not None:
            return self.wait_process_result
        return process.poll() is not None

    def close_handle(self, handle):
        self.closed_handles.append(handle)
        if self.close_handle_results:
            return self.close_handle_results.pop(0)
        return True


class StartupAbort(BaseException):
    pass


class ObservableRLock:
    def __init__(self):
        self._lock = threading.RLock()
        self.waiting = threading.Event()

    def __enter__(self):
        if not self._lock.acquire(blocking=False):
            self.waiting.set()
            self._lock.acquire()
        return self

    def __exit__(self, exc_type, exc, traceback):
        self._lock.release()
        return False


def _controller(backend=None):
    backend = backend or FakeBackend()
    controller = WindowsConnectorProcessController(
        backend=backend,
        cleanup_timeout_seconds=0.1,
        environment_factory=lambda: {"SYSTEMROOT": "C:/Windows"},
        working_directory="D:/RemoteAgent",
    )
    return controller, backend


def _publish_uncertain_thread(
    controller,
    *,
    thread_handle,
    process_closed=True,
    job_closed=True,
):
    process = FakeProcess(alive=False)
    job = FakeJob()
    owned = controller_module._OwnedWorker(
        uuid4(),
        job,
        process=process,
        thread_handle=thread_handle,
        process_closed=process_closed,
        job_closed=job_closed,
        process_exited_confirmed=process_closed,
        job_empty_confirmed=job_closed,
    )
    with controller._state_lock:
        controller._used_generations.add(owned.generation)
        controller._uncertain[owned.generation] = owned
    return owned


def test_create_worker_binds_identity_after_job_membership_and_resume():
    controller, backend = _controller()
    connector_id = uuid4()
    generation = uuid4()
    process = controller.create_worker(
        connector_id=connector_id,
        worker_generation=generation,
        control_pipe_name="RemoteAgent.Connector.test.1",
    )

    assert process.process_id == backend.process.pid
    assert process.process_started_at == backend.started
    assert process.handle.generation == generation
    assert backend.closed_handles == [99]
    command, cwd, env = backend.created[0]
    assert command[0].endswith("python.exe") or "python" in command[0]
    assert command[1:3] == ["-m", "backend.channels.main"]
    assert command[3:] == [
        "--connector-id",
        str(connector_id),
        "--worker-generation",
        str(generation),
        "--control-pipe",
        "RemoteAgent.Connector.test.1",
    ]
    assert cwd == "D:/RemoteAgent"
    assert env["SYSTEMROOT"] == "C:/Windows"
    assert env["REMOTE_AGENT_LOG_FILE"] == str(
        resolve_connector_log_path(connector_id)
    )
    assert controller._workers[generation].process is backend.process


def test_create_worker_forces_fixed_connector_log_path_and_logs_pid(caplog):
    backend = FakeBackend()
    parent_environment = {
        "SYSTEMROOT": "C:/Windows",
        "REMOTE_AGENT_LOG_FILE": r"C:\untrusted\worker.log",
    }
    controller = WindowsConnectorProcessController(
        backend=backend,
        cleanup_timeout_seconds=0.1,
        environment_factory=lambda: parent_environment,
        working_directory="D:/RemoteAgent",
    )
    connector_id = uuid4()
    generation = uuid4()

    with caplog.at_level(
        "INFO",
        logger="backend.channels.connector_process_controller",
    ):
        process = controller.create_worker(
            connector_id=connector_id,
            worker_generation=generation,
            control_pipe_name="RemoteAgent.Connector.test.log",
        )

    expected_path = str(resolve_connector_log_path(connector_id))
    child_environment = backend.created[0][2]
    assert child_environment["REMOTE_AGENT_LOG_FILE"] == expected_path
    assert parent_environment["REMOTE_AGENT_LOG_FILE"] == (
        r"C:\untrusted\worker.log"
    )
    assert (
        f"connector_id={connector_id}" in caplog.text
        and f"worker_generation={generation}" in caplog.text
        and f"pid={process.process_id}" in caplog.text
        and f"log_file={expected_path}" in caplog.text
    )


@pytest.mark.parametrize(
    "stage",
    ["not_in_job", "missing_identity", "resume", "thread_close"],
)
def test_partial_creation_failure_is_terminated_and_released(stage):
    controller, backend = _controller()
    if stage == "not_in_job":
        backend.in_job = False
        backend.actual_in_job = False
    elif stage == "missing_identity":
        backend.creation_time = None
    elif stage == "resume":
        backend.resume_result = 0xFFFFFFFF
    elif stage == "thread_close":
        backend.close_handle_results = [False, True]
    generation = uuid4()

    with pytest.raises(WorkerProcessStartError) as raised:
        controller.create_worker(
            connector_id=uuid4(),
            worker_generation=generation,
            control_pipe_name="RemoteAgent.Connector.test.2",
        )

    assert raised.value.cleanup_confirmed is True
    assert backend.job.terminate_calls == 1
    assert backend.job.wait_calls == 1
    assert backend.terminated_processes == (
        1 if stage == "not_in_job" else 0
    )
    assert backend.process.close_calls == 1
    assert backend.job.close_calls == 1
    assert controller.uncertain_generations == ()
    with pytest.raises(ValueError, match="generation must be unique"):
        controller.create_worker(
            connector_id=uuid4(),
            worker_generation=generation,
            control_pipe_name="RemoteAgent.Connector.test.2",
        )


def test_base_exception_after_process_creation_cleans_then_propagates():
    backend = FakeBackend()
    backend.raise_after_create = StartupAbort()
    controller, _ = _controller(backend)
    generation = uuid4()

    with pytest.raises(StartupAbort):
        controller.create_worker(
            connector_id=uuid4(),
            worker_generation=generation,
            control_pipe_name="RemoteAgent.Connector.test.3",
        )

    assert backend.job.terminate_calls == 1
    assert backend.job.wait_calls == 1
    assert backend.process.close_calls == 1
    assert backend.job.close_calls == 1
    assert controller.uncertain_generations == ()
    assert generation not in controller._workers


def test_process_creation_failure_closes_empty_job():
    backend = FakeBackend()
    backend.raise_before_create = OSError("process creation failed")
    controller, _ = _controller(backend)

    with pytest.raises(WorkerProcessStartError) as raised:
        controller.create_worker(
            connector_id=uuid4(),
            worker_generation=uuid4(),
            control_pipe_name="RemoteAgent.Connector.test.create-fail",
        )

    assert raised.value.cleanup_confirmed is True
    assert backend.job.terminate_calls == 1
    assert backend.job.wait_calls == 1
    assert backend.process.close_calls == 0
    assert backend.job.close_calls == 1
    assert controller.uncertain_generations == ()


def test_thread_cleanup_failure_does_not_skip_process_and_job_close():
    controller, backend = _controller()
    backend.close_handle_results = [False, False, True]

    with pytest.raises(WorkerProcessStartError) as raised:
        controller.create_worker(
            connector_id=uuid4(),
            worker_generation=uuid4(),
            control_pipe_name="RemoteAgent.Connector.test.thread-close",
        )

    assert raised.value.cleanup_confirmed is False
    assert backend.process.close_calls == 1
    assert backend.job.close_calls == 1
    assert len(controller.uncertain_generations) == 1
    generation = controller.uncertain_generations[0]
    assert controller.retry_uncertain_cleanup(generation) is True
    assert backend.process.close_calls == 1
    assert backend.job.close_calls == 1
    assert controller.uncertain_generations == ()


def test_unconfirmed_start_cleanup_retains_pending_handles():
    controller, backend = _controller()
    backend.in_job = False
    backend.wait_result = False
    generation = uuid4()

    with pytest.raises(WorkerProcessStartError) as raised:
        controller.create_worker(
            connector_id=uuid4(),
            worker_generation=generation,
            control_pipe_name="RemoteAgent.Connector.test.4",
        )

    assert raised.value.cleanup_confirmed is False
    assert backend.job.terminate_calls == 1
    assert backend.job.wait_calls == 1
    assert backend.process.close_calls == 1
    assert backend.job.close_calls == 0
    assert controller.uncertain_generations == (generation,)
    failures = controller.uncertain_cleanup_failures[generation]
    assert "job_wait_not_confirmed" in failures


def test_unconfirmed_root_keeps_process_but_closes_thread_and_empty_job():
    controller, backend = _controller()
    backend.in_job = False
    backend.actual_in_job = False
    backend.terminate_process_effective = False
    backend.wait_process_result = False

    with pytest.raises(WorkerProcessStartError) as raised:
        controller.create_worker(
            connector_id=uuid4(),
            worker_generation=uuid4(),
            control_pipe_name="RemoteAgent.Connector.test.root-pending",
        )

    generation = controller.uncertain_generations[0]
    assert raised.value.cleanup_confirmed is False
    assert backend.closed_handles == [99]
    assert backend.process.close_calls == 0
    assert backend.job.close_calls == 1
    assert "process_wait_not_confirmed" in (
        controller.uncertain_cleanup_failures[generation]
    )


def test_job_accounting_failure_retains_job_after_root_is_released():
    controller, backend = _controller()
    backend.in_job = False
    backend.job = None

    original_create = backend.create_job

    def create_job_with_accounting_failure():
        job = original_create()
        job.active_error = RuntimeError("job accounting failed")
        return job

    backend.create_job = create_job_with_accounting_failure
    with pytest.raises(WorkerProcessStartError) as raised:
        controller.create_worker(
            connector_id=uuid4(),
            worker_generation=uuid4(),
            control_pipe_name="RemoteAgent.Connector.test.accounting",
        )

    generation = controller.uncertain_generations[0]
    assert raised.value.cleanup_confirmed is False
    assert backend.process.close_calls == 1
    assert backend.job.close_calls == 0
    assert "job_accounting_failed" in (
        controller.uncertain_cleanup_failures[generation]
    )


def test_process_close_failure_retries_only_unclosed_handle():
    controller, backend = _controller()
    backend.in_job = False
    backend.process.close_results = [False, True]

    with pytest.raises(WorkerProcessStartError):
        controller.create_worker(
            connector_id=uuid4(),
            worker_generation=uuid4(),
            control_pipe_name="RemoteAgent.Connector.test.close-retry",
        )

    generation = controller.uncertain_generations[0]
    assert backend.process.close_calls == 1
    assert backend.job.close_calls == 1
    assert controller.retry_uncertain_cleanup(generation) is True
    assert backend.process.close_calls == 2
    assert backend.job.close_calls == 1
    assert controller.uncertain_generations == ()


def test_concurrent_retry_closes_one_generation_handle_once():
    controller, backend = _controller()
    owned = _publish_uncertain_thread(controller, thread_handle=99)
    owned.cleanup_lock = ObservableRLock()
    close_entered = threading.Event()
    release_close = threading.Event()
    close_calls = []

    def close_once(handle):
        close_calls.append(handle)
        close_entered.set()
        assert release_close.wait(timeout=2.0)
        return True

    backend.close_handle = close_once
    first_result = []
    second_result = []
    first = threading.Thread(
        target=lambda: first_result.append(
            controller.retry_uncertain_cleanup(owned.generation)
        )
    )
    second = threading.Thread(
        target=lambda: second_result.append(
            controller.retry_uncertain_cleanup(owned.generation)
        )
    )
    first.start()
    assert close_entered.wait(timeout=2.0)
    second.start()
    assert owned.cleanup_lock.waiting.wait(timeout=2.0)
    assert close_calls == [99]
    release_close.set()
    first.join(timeout=2.0)
    second.join(timeout=2.0)

    assert first.is_alive() is False
    assert second.is_alive() is False
    assert first_result == [True]
    assert second_result == [True]
    assert close_calls == [99]
    assert owned.thread_handle is None
    assert controller.uncertain_generations == ()


def test_concurrent_retry_does_not_double_close_multiple_handles():
    controller, backend = _controller()
    job = FakeJob()
    process = FakeProcess(alive=False)
    owned = controller_module._OwnedWorker(
        uuid4(),
        job,
        process=process,
        thread_handle=99,
        process_exited_confirmed=True,
        job_empty_confirmed=True,
    )
    with controller._state_lock:
        controller._used_generations.add(owned.generation)
        controller._uncertain[owned.generation] = owned

    counts = {"thread": 0, "process": 0, "job": 0}
    count_lock = threading.Lock()
    original_job_close = job.close_checked
    original_process_close = process.close_checked

    def close_thread(handle):
        with count_lock:
            counts["thread"] += 1
        return True

    def close_process():
        with count_lock:
            counts["process"] += 1
        return original_process_close()

    def close_job():
        with count_lock:
            counts["job"] += 1
        return original_job_close()

    backend.close_handle = close_thread
    process.close_checked = close_process
    job.close_checked = close_job
    barrier = threading.Barrier(9)
    results = []

    def retry():
        barrier.wait(timeout=2.0)
        results.append(
            controller.retry_uncertain_cleanup(owned.generation)
        )

    threads = [threading.Thread(target=retry) for _ in range(8)]
    for thread in threads:
        thread.start()
    barrier.wait(timeout=2.0)
    for thread in threads:
        thread.join(timeout=2.0)

    assert all(thread.is_alive() is False for thread in threads)
    assert results == [True] * 8
    assert counts == {"thread": 1, "process": 1, "job": 1}
    assert controller.uncertain_generations == ()


def test_different_generations_retry_without_global_cleanup_serialization():
    controller, backend = _controller()
    first = _publish_uncertain_thread(controller, thread_handle=99)
    second = _publish_uncertain_thread(controller, thread_handle=100)
    first_entered = threading.Event()
    release_first = threading.Event()

    def close_by_generation(handle):
        if handle == 99:
            first_entered.set()
            assert release_first.wait(timeout=2.0)
        return True

    backend.close_handle = close_by_generation
    first_result = []
    second_result = []
    first_thread = threading.Thread(
        target=lambda: first_result.append(
            controller.retry_uncertain_cleanup(first.generation)
        )
    )
    second_thread = threading.Thread(
        target=lambda: second_result.append(
            controller.retry_uncertain_cleanup(second.generation)
        )
    )
    first_thread.start()
    assert first_entered.wait(timeout=2.0)
    second_thread.start()
    second_thread.join(timeout=2.0)

    assert second_thread.is_alive() is False
    assert second_result == [True]
    assert second.generation not in controller.uncertain_generations
    assert first_thread.is_alive() is True

    release_first.set()
    first_thread.join(timeout=2.0)
    assert first_result == [True]
    assert controller.uncertain_generations == ()


def test_uncertain_snapshots_are_safe_during_cleanup_removal():
    controller, backend = _controller()
    owned = _publish_uncertain_thread(controller, thread_handle=99)
    close_entered = threading.Event()
    release_close = threading.Event()

    def close_after_readers(_handle):
        close_entered.set()
        assert release_close.wait(timeout=2.0)
        return True

    backend.close_handle = close_after_readers
    stop_reading = threading.Event()
    errors = []
    reader_ready = [threading.Event(), threading.Event()]

    def reader(index):
        try:
            ready = False
            while not stop_reading.is_set():
                generations = controller.uncertain_generations
                failures = controller.uncertain_cleanup_failures
                assert isinstance(generations, tuple)
                assert isinstance(failures, dict)
                generations += ()
                failures[uuid4()] = ("caller-owned",)
                if not ready:
                    ready = True
                    reader_ready[index].set()
        except BaseException as error:
            errors.append(error)
            reader_ready[index].set()

    readers = [
        threading.Thread(target=reader, args=(index,))
        for index in range(2)
    ]
    writer_result = []
    writer = threading.Thread(
        target=lambda: writer_result.append(
            controller.retry_uncertain_cleanup(owned.generation)
        )
    )
    for thread in readers:
        thread.start()
    assert all(event.wait(timeout=2.0) for event in reader_ready)
    writer.start()
    assert close_entered.wait(timeout=2.0)
    release_close.set()
    writer.join(timeout=2.0)
    stop_reading.set()
    for thread in readers:
        thread.join(timeout=2.0)

    assert errors == []
    assert all(thread.is_alive() is False for thread in readers)
    assert writer_result == [True]
    assert controller.uncertain_generations == ()
    assert controller.uncertain_cleanup_failures == {}


def test_inspect_uses_held_handles_and_failure_is_observable():
    controller, backend = _controller()
    process = controller.create_worker(
        connector_id=uuid4(),
        worker_generation=uuid4(),
        control_pipe_name="RemoteAgent.Connector.test.5",
    )

    assert controller.inspect(process) == WorkerProcessStatus(
        root_exited=False,
        active_processes=1,
    )
    backend.process.alive = False
    assert controller.inspect(process) == WorkerProcessStatus(
        root_exited=True,
        active_processes=0,
        exit_code=7,
    )
    backend.job.active_processes = lambda: (_ for _ in ()).throw(
        RuntimeError("job query failed")
    )
    with pytest.raises(RuntimeError, match="job query failed"):
        controller.inspect(process)


def test_release_requires_confirmed_exit_and_retries_partial_close():
    controller, backend = _controller()
    process = controller.create_worker(
        connector_id=uuid4(),
        worker_generation=uuid4(),
        control_pipe_name="RemoteAgent.Connector.test.6",
    )

    with pytest.raises(
        ConnectorProcessControllerError,
        match="worker_not_stopped",
    ):
        controller.release_worker(process)
    assert backend.process.close_calls == 0
    assert backend.job.close_calls == 0

    backend.process.alive = False
    backend.job.close_results = [False]
    with pytest.raises(
        ConnectorProcessControllerError,
        match="worker_release_failed",
    ):
        controller.release_worker(process)
    assert backend.process.close_calls == 1
    assert backend.job.close_calls == 1

    controller.release_worker(process)
    assert backend.process.close_calls == 1
    assert backend.job.close_calls == 2
    controller.release_worker(process)
    assert backend.process.close_calls == 1
    assert backend.job.close_calls == 2


def test_worker_environment_is_allowlisted(monkeypatch):
    monkeypatch.setenv("SYSTEMROOT", "C:/Windows")
    monkeypatch.setenv("OPENAI_API_KEY", "must-not-pass")
    monkeypatch.setenv("WECOM_SECRET", "must-not-pass")
    monkeypatch.setenv(
        "REMOTE_AGENT_DATABASE_URL",
        "sqlite:///D:/RemoteAgent/data/must-not-inherit.db",
    )
    monkeypatch.setenv("REMOTE_AGENT_APP_ENV", "must-not-inherit")
    environment = _worker_environment()
    assert environment["SYSTEMROOT"] == "C:/Windows"
    assert "OPENAI_API_KEY" not in environment
    assert "WECOM_SECRET" not in environment
    assert "REMOTE_AGENT_DATABASE_URL" not in environment
    assert "REMOTE_AGENT_APP_ENV" not in environment


def test_connector_runtime_settings_default_disabled(monkeypatch):
    monkeypatch.delenv("REMOTE_AGENT_CONNECTOR_RUNTIME_ENABLED", raising=False)
    monkeypatch.delenv(
        "REMOTE_AGENT_CONNECTOR_RUNTIME_POLL_INTERVAL_SECONDS",
        raising=False,
    )
    settings = Settings(_env_file=None)
    assert settings.connector_runtime_enabled is False
    assert settings.connector_runtime_poll_interval_seconds == 1.0


@pytest.mark.parametrize("value", [0.01, 1, 60])
def test_connector_runtime_poll_interval_accepts_valid_values(value):
    settings = Settings(
        _env_file=None,
        connector_runtime_poll_interval_seconds=value,
    )
    assert settings.connector_runtime_poll_interval_seconds == float(value)


@pytest.mark.parametrize(
    "value",
    [0, -0.1, 60.1, float("inf"), float("nan"), True],
)
def test_connector_runtime_poll_interval_rejects_invalid_values(value):
    with pytest.raises(ValidationError):
        Settings(
            _env_file=None,
            connector_runtime_poll_interval_seconds=value,
        )


def test_connector_runtime_poll_interval_environment_override(monkeypatch):
    monkeypatch.setenv(
        "REMOTE_AGENT_CONNECTOR_RUNTIME_POLL_INTERVAL_SECONDS",
        "1.5",
    )
    assert (
        Settings(_env_file=None).connector_runtime_poll_interval_seconds
        == 1.5
    )

    monkeypatch.setenv(
        "REMOTE_AGENT_CONNECTOR_RUNTIME_POLL_INTERVAL_SECONDS",
        "true",
    )
    with pytest.raises(ValidationError):
        Settings(_env_file=None)


def test_connector_worker_environment_matches_parent_settings(monkeypatch):
    database_path = Path.cwd() / "data" / "contract test.sqlite"
    database_url = f"sqlite:///{database_path.as_posix()}"
    monkeypatch.setenv("SYSTEMROOT", "C:/Windows")
    monkeypatch.setenv("TEMP", "C:/Temp")
    monkeypatch.setenv("OPENAI_API_KEY", "fake-provider-secret")
    monkeypatch.setenv("DEEPSEEK_API_KEY", "fake-deepseek-secret")
    monkeypatch.setenv("WECOM_SECRET", "fake-wecom-secret")
    monkeypatch.setenv("REMOTE_AGENT_API_TOKEN", "fake-other-secret")
    monkeypatch.setenv(
        "REMOTE_AGENT_DATABASE_URL",
        "sqlite:///D:/RemoteAgent/data/stale-parent-value.db",
    )

    settings = Settings(
        _env_file=None,
        database_url=database_url,
        app_env="production",
        worker_adapter="mock",
        codex_sandbox="workspace-write",
        codex_deepseek_model="deepseek-flash",
        codex_proxy_url="http://127.0.0.1:7897",
        codex_no_proxy="localhost,api.deepseek.com",
        deepseek_task_intent_enabled=True,
        deepseek_task_intent_timeout_seconds=12.5,
        deepseek_task_intent_max_output_tokens=768,
        deepseek_chat_enabled=True,
        deepseek_chat_timeout_seconds=17.5,
        deepseek_chat_max_output_tokens=1024,
    )
    environment = connector_worker_environment(settings)

    assert environment["SYSTEMROOT"] == "C:/Windows"
    assert environment["TEMP"] == "C:/Temp"
    assert environment["REMOTE_AGENT_DATABASE_URL"] == database_url
    assert environment["REMOTE_AGENT_APP_ENV"] == "production"
    assert environment["REMOTE_AGENT_WORKER_ADAPTER"] == "mock"
    assert environment["REMOTE_AGENT_CODEX_SANDBOX"] == "workspace-write"
    assert environment["REMOTE_AGENT_CODEX_DEEPSEEK_MODEL"] == "deepseek-flash"
    assert (
        environment["REMOTE_AGENT_CODEX_PROXY_URL"]
        == "http://127.0.0.1:7897"
    )
    assert (
        environment["REMOTE_AGENT_CODEX_NO_PROXY"]
        == "localhost,api.deepseek.com"
    )
    assert (
        environment["REMOTE_AGENT_DEEPSEEK_TASK_INTENT_ENABLED"] == "true"
    )
    assert (
        environment[
            "REMOTE_AGENT_DEEPSEEK_TASK_INTENT_TIMEOUT_SECONDS"
        ]
        == "12.5"
    )
    assert (
        environment[
            "REMOTE_AGENT_DEEPSEEK_TASK_INTENT_MAX_OUTPUT_TOKENS"
        ]
        == "768"
    )
    assert environment["REMOTE_AGENT_DEEPSEEK_CHAT_ENABLED"] == "true"
    assert (
        environment["REMOTE_AGENT_DEEPSEEK_CHAT_TIMEOUT_SECONDS"]
        == "17.5"
    )
    assert (
        environment[
            "REMOTE_AGENT_DEEPSEEK_CHAT_MAX_OUTPUT_TOKENS"
        ]
        == "1024"
    )
    for forbidden in (
        "DEEPSEEK_API_KEY",
        "OPENAI_API_KEY",
        "WECOM_SECRET",
        "REMOTE_AGENT_API_TOKEN",
        "REMOTE_AGENT_CONNECTOR_RUNTIME_ENABLED",
    ):
        assert forbidden not in environment

    for key in (
        "REMOTE_AGENT_DATABASE_URL",
        "REMOTE_AGENT_APP_ENV",
        "REMOTE_AGENT_WORKER_ADAPTER",
        "REMOTE_AGENT_CODEX_SANDBOX",
        "REMOTE_AGENT_CODEX_DEEPSEEK_MODEL",
        "REMOTE_AGENT_CODEX_PROXY_URL",
        "REMOTE_AGENT_CODEX_NO_PROXY",
        "REMOTE_AGENT_DEEPSEEK_TASK_INTENT_ENABLED",
        "REMOTE_AGENT_DEEPSEEK_TASK_INTENT_TIMEOUT_SECONDS",
        "REMOTE_AGENT_DEEPSEEK_TASK_INTENT_MAX_OUTPUT_TOKENS",
        "REMOTE_AGENT_DEEPSEEK_CHAT_ENABLED",
        "REMOTE_AGENT_DEEPSEEK_CHAT_TIMEOUT_SECONDS",
        "REMOTE_AGENT_DEEPSEEK_CHAT_MAX_OUTPUT_TOKENS",
    ):
        monkeypatch.setenv(key, environment[key])
    child_settings = Settings(_env_file=None)
    assert child_settings.database_url == settings.database_url
    assert child_settings.app_env == settings.app_env
    assert child_settings.worker_adapter == settings.worker_adapter
    assert child_settings.codex_sandbox == settings.codex_sandbox
    assert child_settings.codex_deepseek_model == settings.codex_deepseek_model
    assert child_settings.codex_proxy_url == settings.codex_proxy_url
    assert child_settings.codex_no_proxy == settings.codex_no_proxy
    assert (
        child_settings.deepseek_task_intent_enabled
        is settings.deepseek_task_intent_enabled
    )
    assert (
        child_settings.deepseek_task_intent_timeout_seconds
        == settings.deepseek_task_intent_timeout_seconds
    )
    assert (
        child_settings.deepseek_task_intent_max_output_tokens
        == settings.deepseek_task_intent_max_output_tokens
    )
    assert (
        child_settings.deepseek_chat_enabled
        is settings.deepseek_chat_enabled
    )
    assert (
        child_settings.deepseek_chat_timeout_seconds
        == settings.deepseek_chat_timeout_seconds
    )
    assert (
        child_settings.deepseek_chat_max_output_tokens
        == settings.deepseek_chat_max_output_tokens
    )


def test_connector_worker_environment_omits_unset_proxy_and_preserves_defaults():
    database_path = Path.cwd() / "data" / "contract test.sqlite"
    settings = Settings(
        _env_file=None,
        database_url=f"sqlite:///{database_path.as_posix()}",
    )
    environment = connector_worker_environment(settings)

    assert environment["REMOTE_AGENT_DEEPSEEK_TASK_INTENT_ENABLED"] == "false"
    assert (
        environment[
            "REMOTE_AGENT_DEEPSEEK_TASK_INTENT_TIMEOUT_SECONDS"
        ]
        == "15.0"
    )
    assert (
        environment[
            "REMOTE_AGENT_DEEPSEEK_TASK_INTENT_MAX_OUTPUT_TOKENS"
        ]
        == "1024"
    )
    assert environment["REMOTE_AGENT_DEEPSEEK_CHAT_ENABLED"] == "false"
    assert (
        environment["REMOTE_AGENT_DEEPSEEK_CHAT_TIMEOUT_SECONDS"]
        == "30.0"
    )
    assert (
        environment[
            "REMOTE_AGENT_DEEPSEEK_CHAT_MAX_OUTPUT_TOKENS"
        ]
        == "1024"
    )
    assert "REMOTE_AGENT_CODEX_PROXY_URL" not in environment
    assert (
        environment["REMOTE_AGENT_CODEX_NO_PROXY"]
        == "127.0.0.1,localhost,::1"
    )
    assert "DEEPSEEK_API_KEY" not in environment


@pytest.mark.parametrize(
    "overrides",
    [
        {"deepseek_task_intent_timeout_seconds": True},
        {"deepseek_task_intent_timeout_seconds": 0},
        {"deepseek_task_intent_timeout_seconds": 61},
        {"deepseek_task_intent_max_output_tokens": True},
        {"deepseek_task_intent_max_output_tokens": 127},
        {"deepseek_task_intent_max_output_tokens": 2049},
    ],
)
def test_deepseek_task_intent_settings_are_bounded(overrides):
    with pytest.raises(ValidationError):
        Settings(_env_file=None, **overrides)


@pytest.mark.parametrize(
    "database_url",
    [
        "sqlite:///relative.db",
        "sqlite:///:memory:",
        "sqlite://",
    ],
)
def test_connector_worker_environment_rejects_nonshareable_sqlite_urls(
    database_url,
):
    settings = Settings(_env_file=None, database_url=database_url)
    with pytest.raises(
        ValueError,
        match=(
            "connector worker sqlite database_url must be an absolute "
            "file path"
        ),
    ) as raised:
        connector_worker_environment(settings)
    assert database_url not in str(raised.value)


@pytest.mark.parametrize(
    ("database_url", "accepted"),
    [
        pytest.param("sqlite:////root.db", False, id="root-relative"),
        pytest.param(
            "sqlite:////data/remote_agent.db",
            False,
            id="root-relative-data",
        ),
        pytest.param(
            "sqlite:///D:/RemoteAgent/data/db.sqlite",
            True,
            id="drive-absolute",
        ),
        pytest.param(
            "sqlite:///D:/RemoteAgent/data/contract test.sqlite",
            True,
            id="drive-absolute-with-space",
        ),
        pytest.param(
            "sqlite:///D:relative.db",
            False,
            id="drive-relative",
        ),
        pytest.param(
            r"sqlite:///\\server\share\db.sqlite",
            True,
            id="unc-absolute",
        ),
        pytest.param("sqlite:///:memory:", False, id="memory"),
        pytest.param("sqlite:///relative.db", False, id="relative"),
    ],
)
def test_windows_sqlite_url_path_semantics(database_url, accepted):
    if accepted:
        validated = _validated_worker_database_url(
            database_url,
            platform_name="nt",
        )
        assert validated == database_url
        assert (
            make_url(validated).database
            == make_url(database_url).database
        )
    else:
        with pytest.raises(
            ValueError,
            match=(
                "connector worker sqlite database_url must be an absolute "
                "file path"
            ),
        ) as raised:
            _validated_worker_database_url(
                database_url,
                platform_name="nt",
            )
        assert database_url not in str(raised.value)


@pytest.mark.parametrize(
    ("database_url", "accepted"),
    [
        pytest.param(
            "sqlite:////tmp/remote_agent.db",
            True,
            id="posix-absolute",
        ),
        pytest.param("sqlite:///relative.db", False, id="posix-relative"),
        pytest.param(
            "sqlite:///C:/RemoteAgent/data/db.sqlite",
            False,
            id="windows-path-on-posix",
        ),
        pytest.param("sqlite:///:memory:", False, id="posix-memory"),
    ],
)
def test_posix_sqlite_url_path_semantics(database_url, accepted):
    if accepted:
        assert _validated_worker_database_url(
            database_url,
            platform_name="posix",
        ) == database_url
    else:
        with pytest.raises(ValueError):
            _validated_worker_database_url(
                database_url,
                platform_name="posix",
            )


@pytest.mark.parametrize(
    ("database", "expected"),
    [
        ("/root.db", False),
        ("/data/remote_agent.db", False),
        ("D:/RemoteAgent/data/db.sqlite", True),
        ("D:relative.db", False),
        (r"\\server\share\db.sqlite", True),
    ],
)
def test_windows_sqlite_path_uses_real_windows_path_semantics(
    database,
    expected,
):
    assert (
        _sqlite_database_path_is_absolute(
            database,
            platform_name="nt",
        )
        is expected
    )


def test_connector_worker_environment_handles_sensitive_database_url(
    monkeypatch,
    caplog,
):
    database_url = (
        "postgresql://contract-user:fake-db-password@localhost/contract"
    )
    settings = Settings(
        _env_file=None,
        database_url=database_url,
        app_env="test",
        worker_adapter="mock",
        codex_sandbox="read-only",
    )
    environment = connector_worker_environment(settings)
    command = controller_module._worker_command(
        uuid4(),
        uuid4(),
        "RemoteAgent.Connector.contract",
    )

    assert environment["REMOTE_AGENT_DATABASE_URL"] == database_url
    assert all("fake-db-password" not in argument for argument in command)
    assert "contract-user" not in " ".join(command)
    assert "fake-db-password" not in caplog.text


def test_connector_worker_environment_rejects_invalid_database_url_without_echo():
    fake_value = "not-a-url fake-sensitive-database-value"
    settings = Settings(_env_file=None, database_url=fake_value)
    with pytest.raises(
        ValueError,
        match="invalid connector worker setting: REMOTE_AGENT_DATABASE_URL",
    ) as raised:
        connector_worker_environment(settings)
    assert fake_value not in str(raised.value)
    assert "fake-sensitive-database-value" not in str(raised.value)


def test_process_controller_passes_explicit_worker_environment(
    monkeypatch,
):
    database_path = Path.cwd() / "data" / "controller-contract.sqlite"
    database_url = f"sqlite:///{database_path.as_posix()}"
    monkeypatch.setenv("SYSTEMROOT", "C:/Windows")
    monkeypatch.setenv("OPENAI_API_KEY", "fake-provider-secret")
    settings = Settings(
        _env_file=None,
        database_url=database_url,
        app_env="test",
        worker_adapter="mock",
        codex_sandbox="read-only",
    )
    backend = FakeBackend()
    controller = WindowsConnectorProcessController(
        backend=backend,
        cleanup_timeout_seconds=0.1,
        environment_factory=lambda: connector_worker_environment(settings),
        working_directory="D:/RemoteAgent",
    )
    process = controller.create_worker(
        connector_id=uuid4(),
        worker_generation=uuid4(),
        control_pipe_name="RemoteAgent.Connector.contract",
    )

    _command, cwd, environment = backend.created[0]
    assert cwd == "D:/RemoteAgent"
    assert environment["SYSTEMROOT"] == "C:/Windows"
    assert environment["REMOTE_AGENT_DATABASE_URL"] == database_url
    assert environment["REMOTE_AGENT_APP_ENV"] == "test"
    assert environment["REMOTE_AGENT_WORKER_ADAPTER"] == "mock"
    assert environment["REMOTE_AGENT_CODEX_SANDBOX"] == "read-only"
    assert "OPENAI_API_KEY" not in environment

    backend.process.alive = False
    controller.release_worker(process)


def test_job_creation_failure_is_reported_as_confirmed_absent():
    backend = FakeBackend()
    backend.create_job_error = RuntimeError("create job failed")
    controller, _ = _controller(backend)
    with pytest.raises(WorkerProcessStartError) as raised:
        controller.create_worker(
            connector_id=uuid4(),
            worker_generation=uuid4(),
            control_pipe_name="RemoteAgent.Connector.test.7",
        )
    assert raised.value.cleanup_confirmed is True


def test_job_configuration_failure_is_reported_as_confirmed_absent(
    monkeypatch,
):
    class FailingJob:
        def __init__(self, _name):
            raise OSError("job configuration failed")

    monkeypatch.setattr(controller_module, "WindowsJob", FailingJob)
    controller = WindowsConnectorProcessController(
        cleanup_timeout_seconds=0.1,
        environment_factory=lambda: {"SYSTEMROOT": "C:/Windows"},
        working_directory="D:/RemoteAgent",
    )
    with pytest.raises(WorkerProcessStartError) as raised:
        controller.create_worker(
            connector_id=uuid4(),
            worker_generation=uuid4(),
            control_pipe_name="RemoteAgent.Connector.test.8",
        )
    assert raised.value.cleanup_confirmed is True


class FakeWinFunction:
    def __init__(self, callback):
        self.callback = callback
        self.argtypes = None
        self.restype = None

    def __call__(self, *args):
        return self.callback(*args)


class FakeKernel32:
    def __init__(self, *, close_success):
        self.close_calls = []
        self.CreateJobObjectW = FakeWinFunction(
            lambda *_args: 101
        )
        self.SetInformationJobObject = FakeWinFunction(
            lambda *_args: False
        )
        self.TerminateJobObject = FakeWinFunction(
            lambda *_args: True
        )
        self.QueryInformationJobObject = FakeWinFunction(
            lambda *_args: False
        )
        self.CloseHandle = FakeWinFunction(
            lambda handle: self._close(handle, close_success)
        )

    def _close(self, handle, close_success):
        self.close_calls.append(handle)
        return close_success


@pytest.mark.skipif(
    os.name != "nt",
    reason="Windows ctypes structure verification requires Windows",
)
def test_windows_job_configuration_failure_closes_handle(monkeypatch):
    kernel32 = FakeKernel32(close_success=True)
    monkeypatch.setattr(
        windows_job_module.ctypes,
        "WinDLL",
        lambda *_args, **_kwargs: kernel32,
    )

    with pytest.raises(OSError) as raised:
        windows_job_module.WindowsJob("RemoteAgent.Test.ConfigFailure")

    assert not isinstance(
        raised.value,
        WindowsJobInitializationError,
    )
    assert kernel32.close_calls == [101]


@pytest.mark.skipif(
    os.name != "nt",
    reason="Windows ctypes structure verification requires Windows",
)
def test_windows_job_configuration_failure_preserves_unclosed_handle(
    monkeypatch,
):
    kernel32 = FakeKernel32(close_success=False)
    monkeypatch.setattr(
        windows_job_module.ctypes,
        "WinDLL",
        lambda *_args, **_kwargs: kernel32,
    )

    with pytest.raises(WindowsJobInitializationError) as raised:
        windows_job_module.WindowsJob("RemoteAgent.Test.CloseFailure")

    assert raised.value.job.handle == 101
    assert kernel32.close_calls == [101]


def test_controller_takes_over_unclosed_failed_job_and_retries_close():
    backend = FakeBackend()
    failed_job = FakeJob()
    failed_job.handle = 202
    failed_job.close_results = [False, True]
    backend.create_job_error = WindowsJobInitializationError(
        5,
        failed_job,
    )
    controller, _ = _controller(backend)
    generation = uuid4()

    with pytest.raises(WorkerProcessStartError) as raised:
        controller.create_worker(
            connector_id=uuid4(),
            worker_generation=generation,
            control_pipe_name="RemoteAgent.Connector.test.takeover",
        )

    assert raised.value.cleanup_confirmed is False
    assert controller.uncertain_generations == (generation,)
    assert controller.uncertain_cleanup_failures[generation] == (
        "job_configuration_close_failed",
    )
    assert failed_job.close_calls == 0

    assert controller.retry_uncertain_cleanup(generation) is False
    assert failed_job.close_calls == 1
    assert controller.uncertain_generations == (generation,)
    assert "job_close_failed" in (
        controller.uncertain_cleanup_failures[generation]
    )

    assert controller.retry_uncertain_cleanup(generation) is True
    assert failed_job.close_calls == 2
    assert controller.uncertain_generations == ()
    assert controller.uncertain_cleanup_failures == {}


def test_ctypes_backend_is_constructible_without_creating_windows_objects():
    backend = _CtypesWindowsWorkerBackend()
    assert backend is not None


def _wait_for_file(path: Path, timeout: float = 5.0) -> str:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists():
            return path.read_text(encoding="ascii")
        time.sleep(0.025)
    raise AssertionError("child process did not produce its marker")


@pytest.mark.skipif(
    os.name != "nt",
    reason="Windows Job Object verification requires Windows",
)
def test_real_controller_terminates_process_tree_and_releases_handles(
    tmp_path,
):
    marker = tmp_path / "child.pid"
    script = (
        "import subprocess,sys,time;"
        "p=subprocess.Popen([sys.executable,'-c',"
        "'import time; time.sleep(30)']);"
        "open(sys.argv[1],'w').write(str(p.pid));"
        "time.sleep(30)"
    )
    controller = WindowsConnectorProcessController(
        cleanup_timeout_seconds=5.0,
        command_factory=lambda *_args: [
            sys.executable,
            "-c",
            script,
            str(marker),
        ],
        working_directory=str(Path.cwd()),
    )
    process = controller.create_worker(
        connector_id=uuid4(),
        worker_generation=uuid4(),
        control_pipe_name="RemoteAgent.Connector.real-test.1",
    )
    child_pid = int(_wait_for_file(marker))
    child_started_at = process_started_at(child_pid)

    assert process_identity_matches(
        process.process_id,
        process.process_started_at,
    )
    assert child_started_at is not None
    assert controller.inspect(process).active_processes >= 2

    controller.force_terminate(process)
    assert controller.wait_for_exit(process, timeout_seconds=5.0)
    status = controller.inspect(process)
    assert status.root_exited is True
    assert status.active_processes == 0
    assert process_identity_matches(
        process.process_id,
        process.process_started_at,
    ) is False
    assert process_identity_matches(child_pid, child_started_at) is False
    controller.release_worker(process)


@pytest.mark.skipif(
    os.name != "nt",
    reason="Windows Job Object verification requires Windows",
)
def test_real_controller_base_exception_cleans_suspended_process(tmp_path):
    marker = tmp_path / "never-started.marker"

    class StartupAbort(BaseException):
        pass

    class VerifyAbortBackend(_CtypesWindowsWorkerBackend):
        def is_process_in_job(self, job, process):
            raise StartupAbort()

    controller = WindowsConnectorProcessController(
        backend=VerifyAbortBackend(),
        cleanup_timeout_seconds=5.0,
        command_factory=lambda *_args: [
            sys.executable,
            "-c",
            "import sys; open(sys.argv[1],'w').write('started')",
            str(marker),
        ],
        working_directory=str(Path.cwd()),
    )
    with pytest.raises(StartupAbort):
        controller.create_worker(
            connector_id=uuid4(),
            worker_generation=uuid4(),
            control_pipe_name="RemoteAgent.Connector.real-test.2",
        )

    assert marker.exists() is False
    assert controller.uncertain_generations == ()


@pytest.mark.skipif(
    os.name != "nt",
    reason="Windows Job Object verification requires Windows",
)
def test_real_controller_blocks_child_breakaway(tmp_path):
    marker = tmp_path / "breakaway.result"
    script = (
        "import subprocess,sys,time;"
        "\ntry:"
        "\n p=subprocess.Popen([sys.executable,'-c',"
        "'import time; time.sleep(30)'],creationflags=0x01000000)"
        "\n open(sys.argv[1],'w').write('escaped')"
        "\nexcept OSError:"
        "\n open(sys.argv[1],'w').write('blocked')"
        "\ntime.sleep(30)"
    )
    controller = WindowsConnectorProcessController(
        cleanup_timeout_seconds=5.0,
        command_factory=lambda *_args: [
            sys.executable,
            "-c",
            script,
            str(marker),
        ],
        working_directory=str(Path.cwd()),
    )
    process = controller.create_worker(
        connector_id=uuid4(),
        worker_generation=uuid4(),
        control_pipe_name="RemoteAgent.Connector.real-test.3",
    )
    assert _wait_for_file(marker) == "blocked"
    controller.force_terminate(process)
    assert controller.wait_for_exit(process, timeout_seconds=5.0)
    controller.release_worker(process)
