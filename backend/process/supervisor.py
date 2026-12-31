"""Small Windows Job Object supervisor for external adapter processes."""

from __future__ import annotations

import ctypes
import logging
import os
import subprocess
import time
from dataclasses import dataclass
from datetime import datetime
from threading import Event
from typing import Callable, Sequence
from uuid import uuid4
from ctypes import wintypes

from backend.process.identity import process_started_at
from backend.process.stdio import StdioEndpoint
from backend.process.windows_job import (
    WindowsJob as _WindowsJob,
    WindowsProcess as _WindowsProcess,
    _ProcessInformation,
    _StartupInfo,
    delete_attribute_list,
    process_creation_time,
    resume_thread,
    startup_info_for_job,
)

logger = logging.getLogger(__name__)


STARTF_USESTDHANDLES = 0x00000100
HANDLE_FLAG_INHERIT = 0x00000001
ERROR_BROKEN_PIPE = 109


class _SecurityAttributes(ctypes.Structure):
    _fields_ = [
        ("length", wintypes.DWORD),
        ("security_descriptor", ctypes.c_void_p),
        ("inherit_handle", wintypes.BOOL),
    ]




@dataclass
class ManagedProcess:
    process: _WindowsProcess
    process_id: int
    process_started_at: datetime
    job: _WindowsJob


@dataclass(frozen=True)
class ProcessResult:
    state: str
    exit_code: int | None


class ProcessSupervisor:
    def __init__(self, *, job_name: str | None = None):
        self._processes: dict[int, ManagedProcess] = {}
        self.job_name = job_name
        self._job: _WindowsJob | None = None
        self._stdio: StdioEndpoint | None = None

    def create_job(self) -> str:
        if self._job is None:
            job_name = self.job_name or f"Global\\RemoteAgent.{uuid4()}"
            self._job = _WindowsJob(job_name)
            self.job_name = job_name
        return self.job_name or ""

    @staticmethod
    def _create_pipe(kernel32):
        kernel32.CreatePipe.argtypes = [
            ctypes.POINTER(wintypes.HANDLE),
            ctypes.POINTER(wintypes.HANDLE),
            ctypes.POINTER(_SecurityAttributes),
            wintypes.DWORD,
        ]
        kernel32.CreatePipe.restype = wintypes.BOOL
        security = _SecurityAttributes(ctypes.sizeof(_SecurityAttributes), None, True)
        read_handle = wintypes.HANDLE()
        write_handle = wintypes.HANDLE()
        if not kernel32.CreatePipe(
            ctypes.byref(read_handle),
            ctypes.byref(write_handle),
            ctypes.byref(security),
            0,
        ):
            raise ctypes.WinError(ctypes.get_last_error())
        return read_handle.value, write_handle.value

    @staticmethod
    def _set_handle_inherit(kernel32, handle: int, inherit: bool) -> None:
        kernel32.SetHandleInformation.argtypes = [
            wintypes.HANDLE,
            wintypes.DWORD,
            wintypes.DWORD,
        ]
        kernel32.SetHandleInformation.restype = wintypes.BOOL
        flags = HANDLE_FLAG_INHERIT if inherit else 0
        if not kernel32.SetHandleInformation(handle, HANDLE_FLAG_INHERIT, flags):
            raise ctypes.WinError(ctypes.get_last_error())

    @staticmethod
    def _close_handle(kernel32, handle: int | None) -> None:
        if handle:
            kernel32.CloseHandle.argtypes = [ctypes.c_void_p]
            kernel32.CloseHandle(handle)

    def _create_stdio_pipes(self):
        """Return (child_stdin_read, sup_stdin_write, sup_stdout_read, child_stdout_write,
        sup_stderr_read, child_stderr_write)."""
        if self._job is None:
            raise RuntimeError("Job Object was not initialized")
        kernel32 = self._job.kernel32
        stdin_read, stdin_write = self._create_pipe(kernel32)
        stdout_read, stdout_write = self._create_pipe(kernel32)
        stderr_read, stderr_write = self._create_pipe(kernel32)
        # Supervisor-side handles must not be inherited.
        self._set_handle_inherit(kernel32, stdin_write, False)
        self._set_handle_inherit(kernel32, stdout_read, False)
        self._set_handle_inherit(kernel32, stderr_read, False)
        return stdin_read, stdin_write, stdout_read, stdout_write, stderr_read, stderr_write

    def start(
        self,
        command: Sequence[str],
        *,
        cwd: str | None = None,
        env: dict[str, str] | None = None,
        stdio_endpoint: StdioEndpoint | None = None,
        before_resume: Callable[[ManagedProcess], None] | None = None,
    ) -> ManagedProcess:
        if not command or any(not isinstance(item, str) for item in command):
            raise ValueError("command must be a non-empty sequence of strings")
        self.create_job()
        job = self._job
        if job is None:
            raise RuntimeError("Job Object was not initialized")
        process_handle = None
        thread_handle = None
        managed_process = None
        stdio_started = False
        attribute_buffer = None
        try:
            kernel32 = job.kernel32
            kernel32.CreateProcessW.argtypes = [
                wintypes.LPCWSTR,
                wintypes.LPWSTR,
                ctypes.c_void_p,
                ctypes.c_void_p,
                wintypes.BOOL,
                wintypes.DWORD,
                ctypes.c_void_p,
                wintypes.LPCWSTR,
                ctypes.POINTER(_StartupInfo),
                ctypes.POINTER(_ProcessInformation),
            ]
            kernel32.CreateProcessW.restype = wintypes.BOOL
            env_buffer = None
            creation_flags = 0x00000004 | 0x08000000 | 0x00080000  # SUSPENDED | NO_WINDOW | EXTENDED_STARTUPINFO
            if env is not None:
                env_block = "\0".join(f"{key}={value}" for key, value in sorted(env.items(), key=lambda x: x[0].upper())) + "\0\0"
                env_buffer = ctypes.create_unicode_buffer(env_block)
                creation_flags |= 0x00000400  # CREATE_UNICODE_ENVIRONMENT

            process_info = _ProcessInformation()
            child_stdin_read = child_stdout_write = child_stderr_write = None
            sup_stdin_write = sup_stdout_read = sup_stderr_read = None
            created = False
            error = 0
            max_attempts = 2 if stdio_endpoint is not None else 1
            for attempt in range(max_attempts):
                handle_list = None
                stdio_handles: list[int] = []
                if stdio_endpoint is not None:
                    (
                        child_stdin_read,
                        sup_stdin_write,
                        sup_stdout_read,
                        child_stdout_write,
                        sup_stderr_read,
                        child_stderr_write,
                    ) = self._create_stdio_pipes()
                    stdio_handles = [
                        child_stdin_read,
                        sup_stdin_write,
                        sup_stdout_read,
                        child_stdout_write,
                        sup_stderr_read,
                        child_stderr_write,
                    ]
                    handle_list = [child_stdin_read, child_stdout_write, child_stderr_write]
                startup_ex, attribute_buffer, job_handles, handle_array = self._startup_info_for_job(job, handle_list)
                if stdio_endpoint is not None:
                    startup_ex.startup_info.dwFlags |= STARTF_USESTDHANDLES
                    startup_ex.startup_info.hStdInput = child_stdin_read
                    startup_ex.startup_info.hStdOutput = child_stdout_write
                    startup_ex.startup_info.hStdError = child_stderr_write
                command_line = ctypes.create_unicode_buffer(subprocess.list2cmdline(list(command)))
                created = kernel32.CreateProcessW(
                    None,
                    command_line,
                    None,
                    None,
                    stdio_endpoint is not None,
                    creation_flags,
                    ctypes.cast(env_buffer, ctypes.c_void_p) if env_buffer is not None else None,
                    cwd,
                    ctypes.cast(ctypes.byref(startup_ex), ctypes.POINTER(_StartupInfo)),
                    ctypes.byref(process_info),
                )
                if created:
                    break
                error = ctypes.get_last_error()
                self._delete_attribute_list(attribute_buffer)
                attribute_buffer = None
                for handle in stdio_handles:
                    try:
                        self._close_handle(kernel32, handle)
                    except Exception:
                        pass
                if not (stdio_endpoint is not None and attempt == 0 and error == 87):
                    raise ctypes.WinError(error)
                logger.warning("CreateProcessW returned ERROR_INVALID_PARAMETER for a stdio launch; retrying with fresh handles")
            if not created:
                raise ctypes.WinError(error)

            process_handle, thread_handle = process_info.hProcess, process_info.hThread
            in_job = wintypes.BOOL()
            kernel32.IsProcessInJob.argtypes = [ctypes.c_void_p, ctypes.c_void_p, ctypes.POINTER(wintypes.BOOL)]
            kernel32.IsProcessInJob.restype = wintypes.BOOL
            if not kernel32.IsProcessInJob(process_handle, job.handle, ctypes.byref(in_job)) or not in_job.value:
                raise RuntimeError("CreateProcessW did not place the child in its Job Object")
            process = _WindowsProcess(
                kernel32,
                process_handle,
                process_info.dwProcessId,
            )
            started = self._handle_creation_time(kernel32, process.handle)
            if started is None:
                started = process_started_at(process.pid)
            if started is None:
                raise RuntimeError("Could not read the child process creation time")
            managed = ManagedProcess(process, process.pid, started, job)
            process_handle = None
            managed_process = managed
            if before_resume is not None:
                before_resume(managed)
            if self._resume_thread(thread_handle) == 0xFFFFFFFF:
                raise ctypes.WinError(ctypes.get_last_error())
            self._delete_attribute_list(attribute_buffer)
            attribute_buffer = None
            kernel32.CloseHandle(thread_handle)
            thread_handle = None
            if stdio_endpoint is not None:
                # The child now owns its three pipe ends; close the Supervisor copies.
                for child_handle in (child_stdin_read, child_stdout_write, child_stderr_write):
                    self._close_handle(kernel32, child_handle)
                try:
                    stdio_endpoint.start(sup_stdin_write, sup_stdout_read, sup_stderr_read)
                except Exception:
                    for supervisor_handle in (sup_stdin_write, sup_stdout_read, sup_stderr_read):
                        try:
                            self._close_handle(kernel32, supervisor_handle)
                        except Exception:
                            pass
                    raise
                self._stdio = stdio_endpoint
                stdio_started = True
            self._processes[managed.process_id] = managed
            logger.info("Started supervised process pid=%s", managed.process_id)
            return managed
        except Exception:
            if stdio_started and self._stdio is not None:
                try:
                    self._stdio.finalize()
                except Exception:
                    logger.exception("Could not finalize stdio after failed launch")
                self._stdio = None
            cleanup_confirmed = False
            try:
                job.terminate_and_wait(timeout=10)
                cleanup_confirmed = True
            except (OSError, RuntimeError):
                logger.exception("Could not confirm cleanup after process creation failure")
            if process_handle:
                job.kernel32.WaitForSingleObject.argtypes = [ctypes.c_void_p, wintypes.DWORD]
                job.kernel32.WaitForSingleObject.restype = wintypes.DWORD
                if job.kernel32.WaitForSingleObject(process_handle, 10000) != 0:
                    cleanup_confirmed = False
            if thread_handle:
                job.kernel32.CloseHandle(thread_handle)
            if attribute_buffer is not None:
                self._delete_attribute_list(attribute_buffer)
            if managed_process:
                if managed_process.process.poll() is None:
                    cleanup_confirmed = False
                managed_process.process.close()
            elif process_handle:
                job.kernel32.CloseHandle(process_handle)
            if cleanup_confirmed:
                job.close()
                self._job = None
            raise

    @staticmethod
    def recover_named_job(job_name: str, *, terminate: bool = True, timeout: float = 10) -> int:
        """Open an existing Global Job, optionally stop it, and return its active count."""
        job = _WindowsJob(job_name, create=False)
        try:
            active = job.active_processes()
            if active and terminate:
                job.terminate_and_wait(timeout=timeout)
                active = job.active_processes()
            return active
        finally:
            job.close()

    @staticmethod
    def _startup_info_for_job(job: _WindowsJob, handle_list: Sequence[int] | None = None):
        return startup_info_for_job(job, handle_list)

    @staticmethod
    def _delete_attribute_list(attribute_buffer) -> None:
        delete_attribute_list(attribute_buffer)

    @staticmethod
    def _resume_thread(thread_handle) -> int:
        return resume_thread(thread_handle)

    @staticmethod
    def _handle_creation_time(kernel32, process_handle):
        return process_creation_time(kernel32, process_handle)

    def is_alive(self, managed: ManagedProcess) -> bool:
        return (
            process_started_at(managed.process_id) == managed.process_started_at
            and managed.process.poll() is None
        )

    @property
    def active_process_count(self) -> int:
        return len(self._processes)

    @property
    def active_job_processes(self) -> int:
        return self._job.active_processes() if self._job is not None else 0

    def contains_process(self, pid: int) -> bool:
        return bool(
            self._job is not None
            and self._job.contains_process(pid)
        )

    def active_processes(self) -> int:
        """Return the real Job Object active-process count (0 when no Job)."""
        return self.active_job_processes

    def wait(
        self,
        managed: ManagedProcess,
        *,
        timeout_seconds: float | None = None,
        cancellation_requested: Callable[[], bool] | Event | None = None,
        poll_interval: float = 0.05,
    ) -> ProcessResult:
        started = time.monotonic()
        while managed.process.poll() is None:
            cancelled = (
                cancellation_requested()
                if callable(cancellation_requested)
                else cancellation_requested.is_set() if cancellation_requested else False
            )
            if cancelled:
                self.terminate(managed)
                return ProcessResult("cancelled", managed.process.returncode)
            if timeout_seconds is not None and time.monotonic() - started >= timeout_seconds:
                self.terminate(managed)
                return ProcessResult("timed_out", managed.process.returncode)
            time.sleep(poll_interval)
        if managed.job.active_processes():
            managed.job.terminate_and_wait()
        result = ProcessResult("succeeded" if managed.process.returncode == 0 else "failed", managed.process.returncode)
        self._release(managed)
        return result

    def terminate(self, managed: ManagedProcess, *, exit_code: int = 1) -> int:
        try:
            managed.job.terminate_and_wait(exit_code=exit_code)
            managed.process.wait(timeout=10)
        except subprocess.TimeoutExpired as exc:
            raise RuntimeError("Process termination was not confirmed") from exc
        result = managed.process.returncode
        self._release(managed)
        return result

    def _release(self, managed: ManagedProcess) -> None:
        self._finalize_stdio()
        managed.job.close()
        managed.process.close()
        self._processes.pop(managed.process_id, None)
        if self._job is managed.job:
            self._job = None

    def _finalize_stdio(self) -> None:
        endpoint = self._stdio
        self._stdio = None
        if endpoint is not None:
            endpoint.finalize()

    def close(self) -> None:
        failures = []
        for managed in list(self._processes.values()):
            try:
                self.terminate(managed)
            except (OSError, RuntimeError):
                failures.append(managed.process_id)
                logger.exception("Could not confirm supervised process stop pid=%s", managed.process_id)
        if failures:
            raise RuntimeError(f"Could not confirm process-tree termination for {len(failures)} process(es)")
        if self._job is not None:
            if self._job.active_processes():
                self._job.terminate_and_wait()
            self._job.close()
            self._job = None
        self._finalize_stdio()
