"""Windows process controller for isolated Connector Worker generations."""

from __future__ import annotations

import ctypes
import logging
import os
import re
import subprocess
import sys
import threading
import time
from collections.abc import Callable
from ctypes import wintypes
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import Any, Protocol
from uuid import UUID

from sqlalchemy.engine import make_url
from sqlalchemy.exc import ArgumentError

from backend.channels.connector_supervisor import (
    ManagedWorkerProcess,
    WorkerProcessStartError,
    WorkerProcessStatus,
)
from backend.logging_config import resolve_connector_log_path
from backend.process.windows_job import (
    _ProcessInformation,
    WindowsJob,
    WindowsJobInitializationError,
    WindowsProcess,
    delete_attribute_list,
    process_creation_time,
    resume_thread,
    startup_info_for_job,
)
from backend.settings import Settings


_PIPE_NAME = re.compile(r"[A-Za-z0-9._-]{1,200}")
_CREATE_SUSPENDED = 0x00000004
_CREATE_NO_WINDOW = 0x08000000
_CREATE_UNICODE_ENVIRONMENT = 0x00000400
_EXTENDED_STARTUPINFO_PRESENT = 0x00080000
_ENVIRONMENT_ALLOWLIST = frozenset(
    {
        "APPDATA",
        "COMSPEC",
        "CONDA_DEFAULT_ENV",
        "CONDA_PREFIX",
        "LANG",
        "LC_ALL",
        "LOCALAPPDATA",
        "PATH",
        "PATHEXT",
        "PROGRAMDATA",
        "PYTHONPATH",
        "SYSTEMROOT",
        "TEMP",
        "TMP",
        "USERPROFILE",
        "VIRTUAL_ENV",
        "WINDIR",
    }
)
logger = logging.getLogger(__name__)


class ConnectorProcessControllerError(RuntimeError):
    pass


@dataclass
class _OwnedWorker:
    generation: UUID
    job: Any
    process: Any | None = None
    thread_handle: Any | None = None
    process_closed: bool = False
    job_closed: bool = False
    process_exited_confirmed: bool = False
    job_empty_confirmed: bool = False
    release_started: bool = False
    cleanup_failures: list[str] = field(default_factory=list)
    cleanup_lock: threading.RLock = field(
        default_factory=threading.RLock,
        repr=False,
        compare=False,
    )


class _WindowsWorkerBackend(Protocol):
    def create_job(self) -> Any: ...

    def create_suspended_process(
        self,
        job: Any,
        owned: _OwnedWorker,
        *,
        command: list[str],
        cwd: str,
        env: dict[str, str],
    ) -> None: ...

    def is_process_in_job(self, job: Any, process: Any) -> bool: ...

    def process_creation_time(self, process: Any) -> datetime | None: ...

    def resume_thread(self, thread_handle: Any) -> int: ...

    def terminate_process(self, process: Any) -> None: ...

    def wait_process(self, process: Any, timeout: float) -> bool: ...

    def close_handle(self, handle: Any) -> bool: ...


class _CtypesWindowsWorkerBackend:
    def create_job(self) -> WindowsJob:
        return WindowsJob(None)

    def create_suspended_process(
        self,
        job: WindowsJob,
        owned: _OwnedWorker,
        *,
        command: list[str],
        cwd: str,
        env: dict[str, str],
    ) -> None:
        kernel32 = job.kernel32
        kernel32.CreateProcessW.argtypes = [
            ctypes.c_void_p,
            ctypes.c_wchar_p,
            ctypes.c_void_p,
            ctypes.c_void_p,
            ctypes.c_int,
            ctypes.c_uint32,
            ctypes.c_void_p,
            ctypes.c_wchar_p,
            ctypes.c_void_p,
            ctypes.POINTER(_ProcessInformation),
        ]
        kernel32.CreateProcessW.restype = ctypes.c_int
        kernel32.CloseHandle.argtypes = [ctypes.c_void_p]
        kernel32.CloseHandle.restype = ctypes.c_int
        process_info = _ProcessInformation()
        attribute_buffer = None
        try:
            _startup, attribute_buffer, _job_handles, _handles = (
                startup_info_for_job(job)
            )
            command_line = ctypes.create_unicode_buffer(
                subprocess.list2cmdline(command)
            )
            env_block = (
                "\0".join(
                    f"{key}={value}"
                    for key, value in sorted(
                        env.items(),
                        key=lambda item: item[0].upper(),
                    )
                )
                + "\0\0"
            )
            environment = ctypes.create_unicode_buffer(env_block)
            creation_flags = (
                _CREATE_SUSPENDED
                | _CREATE_NO_WINDOW
                | _CREATE_UNICODE_ENVIRONMENT
                | _EXTENDED_STARTUPINFO_PRESENT
            )
            created = kernel32.CreateProcessW(
                None,
                command_line,
                None,
                None,
                False,
                creation_flags,
                ctypes.cast(environment, ctypes.c_void_p),
                cwd,
                ctypes.cast(
                    ctypes.byref(_startup),
                    ctypes.c_void_p,
                ),
                ctypes.byref(process_info),
            )
            if not created:
                raise ctypes.WinError(ctypes.get_last_error())
            owned.process = WindowsProcess(
                kernel32,
                process_info.hProcess,
                int(process_info.dwProcessId),
            )
            owned.thread_handle = process_info.hThread
        except BaseException:
            if owned.process is None and process_info.hProcess:
                owned.process = WindowsProcess(
                    kernel32,
                    process_info.hProcess,
                    int(process_info.dwProcessId),
                )
                owned.thread_handle = process_info.hThread
            raise
        finally:
            if attribute_buffer is not None:
                delete_attribute_list(attribute_buffer)

    def is_process_in_job(
        self,
        job: WindowsJob,
        process: WindowsProcess,
    ) -> bool:
        kernel32 = job.kernel32
        kernel32.IsProcessInJob.argtypes = [
            ctypes.c_void_p,
            ctypes.c_void_p,
            ctypes.POINTER(wintypes.BOOL),
        ]
        kernel32.IsProcessInJob.restype = wintypes.BOOL
        in_job = wintypes.BOOL()
        return bool(
            kernel32.IsProcessInJob(
                process.handle,
                job.handle,
                ctypes.byref(in_job),
            )
            and in_job.value
        )

    def process_creation_time(
        self,
        process: WindowsProcess,
    ) -> datetime | None:
        return process_creation_time(process.kernel32, process.handle)

    def resume_thread(self, thread_handle: Any) -> int:
        return resume_thread(thread_handle)

    def terminate_process(self, process: WindowsProcess) -> None:
        process.terminate()

    def wait_process(
        self,
        process: WindowsProcess,
        timeout: float,
    ) -> bool:
        if process.poll() is not None:
            return True
        try:
            process.wait(timeout)
        except subprocess.TimeoutExpired:
            return False
        return True

    def close_handle(self, handle: Any) -> bool:
        if not handle:
            return True
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.CloseHandle.argtypes = [ctypes.c_void_p]
        kernel32.CloseHandle.restype = ctypes.c_int
        return bool(kernel32.CloseHandle(handle))


def _worker_environment() -> dict[str, str]:
    return {
        key: value
        for key, value in os.environ.items()
        if key.upper() in _ENVIRONMENT_ALLOWLIST
    }


def _validated_environment_value(name: str, value: str) -> str:
    if not isinstance(value, str) or "\x00" in value:
        raise ValueError(f"invalid connector worker setting: {name}")
    return value


def _sqlite_database_path_is_absolute(
    database: str,
    *,
    platform_name: str | None = None,
) -> bool:
    platform = os.name if platform_name is None else platform_name
    if platform == "nt":
        return PureWindowsPath(database).is_absolute()
    return PurePosixPath(database).is_absolute()


def _validated_worker_database_url(
    value: str,
    *,
    platform_name: str | None = None,
) -> str:
    database_url = _validated_environment_value(
        "REMOTE_AGENT_DATABASE_URL",
        value,
    )
    try:
        url = make_url(database_url)
    except (ArgumentError, TypeError, ValueError):
        raise ValueError(
            "invalid connector worker setting: REMOTE_AGENT_DATABASE_URL"
        ) from None
    if url.get_backend_name() == "sqlite":
        database = url.database
        if (
            not isinstance(database, str)
            or database == ":memory:"
            or not _sqlite_database_path_is_absolute(
                database,
                platform_name=platform_name,
            )
        ):
            raise ValueError(
                "connector worker sqlite database_url must be an absolute file path"
            )
    return database_url


def connector_worker_environment(settings: Settings) -> dict[str, str]:
    """Build the fixed Worker environment without inheriting Parent secrets."""

    if not isinstance(settings, Settings):
        raise TypeError("settings must be Settings")
    environment = _worker_environment()
    environment.update(
        {
            "REMOTE_AGENT_DATABASE_URL": _validated_worker_database_url(
                settings.database_url
            ),
            "REMOTE_AGENT_APP_ENV": _validated_environment_value(
                "REMOTE_AGENT_APP_ENV",
                settings.app_env,
            ),
            "REMOTE_AGENT_WORKER_ADAPTER": _validated_environment_value(
                "REMOTE_AGENT_WORKER_ADAPTER",
                settings.worker_adapter,
            ),
            "REMOTE_AGENT_CODEX_SANDBOX": _validated_environment_value(
                "REMOTE_AGENT_CODEX_SANDBOX",
                settings.codex_sandbox,
            ),
            "REMOTE_AGENT_DEEPSEEK_TASK_INTENT_ENABLED": (
                "true" if settings.deepseek_task_intent_enabled else "false"
            ),
            "REMOTE_AGENT_DEEPSEEK_TASK_INTENT_TIMEOUT_SECONDS": str(
                settings.deepseek_task_intent_timeout_seconds
            ),
            "REMOTE_AGENT_DEEPSEEK_TASK_INTENT_MAX_OUTPUT_TOKENS": str(
                settings.deepseek_task_intent_max_output_tokens
            ),
            "REMOTE_AGENT_DEEPSEEK_CHAT_ENABLED": (
                "true" if settings.deepseek_chat_enabled else "false"
            ),
            "REMOTE_AGENT_DEEPSEEK_CHAT_TIMEOUT_SECONDS": str(
                settings.deepseek_chat_timeout_seconds
            ),
            "REMOTE_AGENT_DEEPSEEK_CHAT_MAX_OUTPUT_TOKENS": str(
                settings.deepseek_chat_max_output_tokens
            ),
            "REMOTE_AGENT_CODEX_DEEPSEEK_MODEL": (
                _validated_environment_value(
                    "REMOTE_AGENT_CODEX_DEEPSEEK_MODEL",
                    settings.codex_deepseek_model,
                )
            ),
            "REMOTE_AGENT_CODEX_NO_PROXY": _validated_environment_value(
                "REMOTE_AGENT_CODEX_NO_PROXY",
                settings.codex_no_proxy,
            ),
        }
    )
    if (
        isinstance(settings.codex_proxy_url, str)
        and settings.codex_proxy_url.strip()
    ):
        environment["REMOTE_AGENT_CODEX_PROXY_URL"] = (
            _validated_environment_value(
                "REMOTE_AGENT_CODEX_PROXY_URL",
                settings.codex_proxy_url,
            )
        )
    return environment


def _worker_command(
    connector_id: UUID,
    generation: UUID,
    control_pipe_name: str,
) -> list[str]:
    return [
        sys.executable,
        "-m",
        "backend.channels.main",
        "--connector-id",
        str(connector_id),
        "--worker-generation",
        str(generation),
        "--control-pipe",
        control_pipe_name,
    ]


class WindowsConnectorProcessController:
    def __init__(
        self,
        *,
        backend: _WindowsWorkerBackend | None = None,
        cleanup_timeout_seconds: float = 2.0,
        environment_factory: Callable[[], dict[str, str]] = (
            _worker_environment
        ),
        command_factory: Callable[[UUID, UUID, str], list[str]] = (
            _worker_command
        ),
        working_directory: str | None = None,
    ) -> None:
        if (
            isinstance(cleanup_timeout_seconds, bool)
            or not isinstance(cleanup_timeout_seconds, (int, float))
            or cleanup_timeout_seconds <= 0
        ):
            raise ValueError("cleanup_timeout_seconds must be positive")
        self._backend = backend or _CtypesWindowsWorkerBackend()
        self._cleanup_timeout = float(cleanup_timeout_seconds)
        self._environment_factory = environment_factory
        self._command_factory = command_factory
        self._working_directory = (
            working_directory
            or str(Path(__file__).resolve().parents[2])
        )
        self._state_lock = threading.RLock()
        self._used_generations: set[UUID] = set()
        self._workers: dict[UUID, _OwnedWorker] = {}
        self._uncertain: dict[UUID, _OwnedWorker] = {}

    @property
    def uncertain_generations(self) -> tuple[UUID, ...]:
        with self._state_lock:
            return tuple(self._uncertain)

    @property
    def uncertain_cleanup_failures(self) -> dict[UUID, tuple[str, ...]]:
        with self._state_lock:
            entries = tuple(self._uncertain.items())
        failures: dict[UUID, tuple[str, ...]] = {}
        for generation, owned in entries:
            with owned.cleanup_lock:
                with self._state_lock:
                    if self._uncertain.get(generation) is not owned:
                        continue
                    failures[generation] = tuple(
                        owned.cleanup_failures
                    )
        return failures

    @staticmethod
    def _record_cleanup_failure(
        owned: _OwnedWorker,
        failure_code: str,
    ) -> None:
        with owned.cleanup_lock:
            if failure_code not in owned.cleanup_failures:
                owned.cleanup_failures.append(failure_code)

    def retry_uncertain_cleanup(self, generation: UUID) -> bool:
        if not isinstance(generation, UUID):
            raise ValueError("generation must be a UUID")
        with self._state_lock:
            owned = self._uncertain.get(generation)
        if owned is None:
            return True
        with owned.cleanup_lock:
            with self._state_lock:
                if self._uncertain.get(generation) is not owned:
                    return self._cleanup_is_complete_locked(owned)
            confirmed = self._cleanup_failed_start_locked(owned)
            if confirmed:
                with self._state_lock:
                    if self._uncertain.get(generation) is owned:
                        self._uncertain.pop(generation, None)
            return confirmed

    @staticmethod
    def _cleanup_is_complete_locked(owned: _OwnedWorker) -> bool:
        return bool(
            owned.thread_handle is None
            and (owned.process is None or owned.process_closed)
            and owned.job_closed
        )

    @staticmethod
    def _owned_from_process(
        process: ManagedWorkerProcess,
    ) -> _OwnedWorker:
        if not isinstance(process, ManagedWorkerProcess):
            raise ConnectorProcessControllerError("invalid_worker_process")
        owned = process.handle
        if not isinstance(owned, _OwnedWorker):
            raise ConnectorProcessControllerError("invalid_worker_process")
        return owned

    def _validate_owned_locked(self, owned: _OwnedWorker) -> None:
        with self._state_lock:
            current = self._workers.get(owned.generation)
            if current is not owned:
                raise ConnectorProcessControllerError(
                    "worker_identity_mismatch"
                )
            if owned.release_started:
                raise ConnectorProcessControllerError("worker_released")

    def create_worker(
        self,
        *,
        connector_id: UUID,
        worker_generation: UUID,
        control_pipe_name: str,
    ) -> ManagedWorkerProcess:
        if not isinstance(connector_id, UUID):
            raise ValueError("connector_id must be a UUID")
        if not isinstance(worker_generation, UUID):
            raise ValueError("worker_generation must be a UUID")
        if (
            not isinstance(control_pipe_name, str)
            or not _PIPE_NAME.fullmatch(control_pipe_name)
        ):
            raise ValueError("invalid control pipe name")
        with self._state_lock:
            if worker_generation in self._used_generations:
                raise ValueError("worker generation must be unique")
            self._used_generations.add(worker_generation)

        job = None
        owned: _OwnedWorker | None = None
        try:
            job = self._backend.create_job()
            owned = _OwnedWorker(worker_generation, job)
            worker_environment = dict(self._environment_factory())
            worker_environment["REMOTE_AGENT_LOG_FILE"] = str(
                resolve_connector_log_path(connector_id)
            )
            self._backend.create_suspended_process(
                job,
                owned,
                command=self._command_factory(
                    connector_id,
                    worker_generation,
                    control_pipe_name,
                ),
                cwd=self._working_directory,
                env=worker_environment,
            )
            if owned.process is None:
                raise ConnectorProcessControllerError(
                    "missing_process_handle"
                )
            if not self._backend.is_process_in_job(job, owned.process):
                raise ConnectorProcessControllerError(
                    "process_not_in_job"
                )
            started = self._backend.process_creation_time(owned.process)
            if started is None:
                raise ConnectorProcessControllerError(
                    "process_identity_unavailable"
                )
            if self._backend.resume_thread(owned.thread_handle) == 0xFFFFFFFF:
                raise ConnectorProcessControllerError("resume_failed")
            if not self._backend.close_handle(owned.thread_handle):
                raise ConnectorProcessControllerError(
                    "thread_close_failed"
                )
            owned.thread_handle = None
            managed = ManagedWorkerProcess(
                handle=owned,
                process_id=owned.process.pid,
                process_started_at=started,
            )
            with self._state_lock:
                self._workers[worker_generation] = owned
            logger.info(
                "connector_worker_process_started "
                "connector_id=%s worker_generation=%s pid=%s log_file=%s",
                connector_id,
                worker_generation,
                managed.process_id,
                worker_environment["REMOTE_AGENT_LOG_FILE"],
            )
            return managed
        except BaseException as error:
            with self._state_lock:
                self._workers.pop(worker_generation, None)
            if (
                owned is None
                and isinstance(error, WindowsJobInitializationError)
            ):
                owned = _OwnedWorker(worker_generation, error.job)
                self._record_cleanup_failure(
                    owned,
                    "job_configuration_close_failed",
                )
                with owned.cleanup_lock:
                    with self._state_lock:
                        self._uncertain[worker_generation] = owned
                raise WorkerProcessStartError(
                    cleanup_confirmed=False
                ) from None
            if owned is None and job is not None:
                owned = _OwnedWorker(worker_generation, job)
            confirmed = (
                True
                if owned is None
                else self._cleanup_failed_start(owned)
            )
            if not confirmed and owned is not None:
                with owned.cleanup_lock:
                    with self._state_lock:
                        self._uncertain[worker_generation] = owned
            if isinstance(error, Exception):
                raise WorkerProcessStartError(
                    cleanup_confirmed=confirmed
                ) from None
            raise

    def _cleanup_failed_start(self, owned: _OwnedWorker) -> bool:
        with owned.cleanup_lock:
            return self._cleanup_failed_start_locked(owned)

    def _cleanup_failed_start_locked(
        self,
        owned: _OwnedWorker,
    ) -> bool:
        deadline = time.monotonic() + self._cleanup_timeout
        if not owned.job_closed and not owned.job_empty_confirmed:
            try:
                owned.job.terminate()
            except BaseException:
                self._record_cleanup_failure(
                    owned,
                    "job_terminate_failed",
                )

        if (
            owned.process is not None
            and not owned.process_closed
            and not owned.process_exited_confirmed
        ):
            try:
                exited = owned.process.poll() is not None
            except BaseException:
                exited = False
                self._record_cleanup_failure(
                    owned,
                    "process_status_failed",
                )
            owned.process_exited_confirmed = exited
            if not exited:
                try:
                    self._backend.terminate_process(owned.process)
                except BaseException:
                    self._record_cleanup_failure(
                        owned,
                        "process_terminate_failed",
                    )

        if owned.thread_handle is not None:
            try:
                if self._backend.close_handle(owned.thread_handle):
                    owned.thread_handle = None
                else:
                    self._record_cleanup_failure(
                        owned,
                        "thread_close_failed",
                    )
            except BaseException:
                self._record_cleanup_failure(
                    owned,
                    "thread_close_failed",
                )

        if (
            owned.process is not None
            and not owned.process_closed
            and not owned.process_exited_confirmed
        ):
            remaining = max(0.0, deadline - time.monotonic())
            try:
                confirmed = self._backend.wait_process(
                    owned.process,
                    remaining,
                )
                if confirmed:
                    owned.process_exited_confirmed = True
                else:
                    self._record_cleanup_failure(
                        owned,
                        "process_wait_not_confirmed",
                    )
            except BaseException:
                self._record_cleanup_failure(
                    owned,
                    "process_wait_failed",
                )
            if not owned.process_exited_confirmed:
                try:
                    if owned.process.poll() is not None:
                        owned.process_exited_confirmed = True
                except BaseException:
                    self._record_cleanup_failure(
                        owned,
                        "process_status_failed",
                    )

        if not owned.job_closed and not owned.job_empty_confirmed:
            remaining = max(0.0, deadline - time.monotonic())
            try:
                confirmed = owned.job.wait_until_empty(remaining)
                if confirmed:
                    try:
                        if owned.job.active_processes() == 0:
                            owned.job_empty_confirmed = True
                        else:
                            self._record_cleanup_failure(
                                owned,
                                "job_not_empty",
                            )
                    except BaseException:
                        self._record_cleanup_failure(
                            owned,
                            "job_accounting_failed",
                        )
                else:
                    self._record_cleanup_failure(
                        owned,
                        "job_wait_not_confirmed",
                    )
            except BaseException:
                self._record_cleanup_failure(
                    owned,
                    "job_wait_failed",
                )

        if (
            owned.process is not None
            and not owned.process_closed
            and owned.process_exited_confirmed
        ):
            try:
                if owned.process.close_checked():
                    owned.process_closed = True
                else:
                    self._record_cleanup_failure(
                        owned,
                        "process_close_failed",
                    )
            except BaseException:
                self._record_cleanup_failure(
                    owned,
                    "process_close_failed",
                )

        if (
            not owned.job_closed
            and owned.job_empty_confirmed
        ):
            try:
                if owned.job.close_checked():
                    owned.job_closed = True
                else:
                    self._record_cleanup_failure(
                        owned,
                        "job_close_failed",
                    )
            except BaseException:
                self._record_cleanup_failure(
                    owned,
                    "job_close_failed",
                )

        return bool(
            owned.thread_handle is None
            and (owned.process is None or owned.process_closed)
            and owned.job_closed
        )

    def request_stop(self, process: ManagedWorkerProcess) -> None:
        owned = self._owned_from_process(process)
        with owned.cleanup_lock:
            self._validate_owned_locked(owned)

    def wait_for_exit(
        self,
        process: ManagedWorkerProcess,
        *,
        timeout_seconds: float,
    ) -> bool:
        owned = self._owned_from_process(process)
        with owned.cleanup_lock:
            self._validate_owned_locked(owned)
            return bool(owned.job.wait_until_empty(timeout_seconds))

    def force_terminate(self, process: ManagedWorkerProcess) -> None:
        owned = self._owned_from_process(process)
        with owned.cleanup_lock:
            self._validate_owned_locked(owned)
            owned.job.terminate()

    def inspect(
        self,
        process: ManagedWorkerProcess,
    ) -> WorkerProcessStatus:
        owned = self._owned_from_process(process)
        with owned.cleanup_lock:
            self._validate_owned_locked(owned)
            return self._inspect_locked(owned)

    @staticmethod
    def _inspect_locked(owned: _OwnedWorker) -> WorkerProcessStatus:
        if owned.process is None or owned.job_closed:
            raise ConnectorProcessControllerError("worker_not_observable")
        exit_code = owned.process.poll()
        exited = exit_code is not None
        active = owned.job.active_processes()
        return WorkerProcessStatus(
            root_exited=exited,
            active_processes=active,
            exit_code=exit_code,
        )

    def release_worker(self, process: ManagedWorkerProcess) -> None:
        owned = self._owned_from_process(process)
        with owned.cleanup_lock:
            with self._state_lock:
                current = self._workers.get(owned.generation)
                if current is not owned:
                    raise ConnectorProcessControllerError(
                        "worker_identity_mismatch"
                    )
            if owned.process_closed and owned.job_closed:
                return
            if not owned.release_started:
                status = self._inspect_locked(owned)
                if not status.root_exited or status.active_processes != 0:
                    raise ConnectorProcessControllerError(
                        "worker_not_stopped"
                    )
            owned.release_started = True
            ok = True
            if owned.process is not None and not owned.process_closed:
                if owned.process.close_checked():
                    owned.process_closed = True
                else:
                    ok = False
            if not owned.job_closed:
                if owned.job.close_checked():
                    owned.job_closed = True
                else:
                    ok = False
            if not ok:
                raise ConnectorProcessControllerError(
                    "worker_release_failed"
                )


__all__ = [
    "ConnectorProcessControllerError",
    "WindowsConnectorProcessController",
]
