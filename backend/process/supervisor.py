"""Small Windows Job Object supervisor for external adapter processes."""

from __future__ import annotations

import ctypes
import logging
import os
import subprocess
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from threading import Event
from typing import Callable, Sequence
from uuid import uuid4
from ctypes import wintypes

from backend.process.identity import process_started_at
from backend.process.stdio import StdioEndpoint

logger = logging.getLogger(__name__)


STARTF_USESTDHANDLES = 0x00000100
HANDLE_FLAG_INHERIT = 0x00000001
PROC_THREAD_ATTRIBUTE_HANDLE_LIST = 0x00020002
ERROR_BROKEN_PIPE = 109


class _BasicLimitInformation(ctypes.Structure):
    _fields_ = [
        ("per_process_user_time_limit", ctypes.c_longlong),
        ("per_job_user_time_limit", ctypes.c_longlong),
        ("limit_flags", ctypes.c_uint32),
        ("minimum_working_set_size", ctypes.c_size_t),
        ("maximum_working_set_size", ctypes.c_size_t),
        ("active_process_limit", ctypes.c_uint32),
        ("affinity", ctypes.c_size_t),
        ("priority_class", ctypes.c_uint32),
        ("scheduling_class", ctypes.c_uint32),
    ]


class _IoCounters(ctypes.Structure):
    _fields_ = [
        ("read_operation_count", ctypes.c_uint64),
        ("write_operation_count", ctypes.c_uint64),
        ("other_operation_count", ctypes.c_uint64),
        ("read_transfer_count", ctypes.c_uint64),
        ("write_transfer_count", ctypes.c_uint64),
        ("other_transfer_count", ctypes.c_uint64),
    ]


class _ExtendedLimitInformation(ctypes.Structure):
    _fields_ = [
        ("basic_limit_information", _BasicLimitInformation),
        ("io_info", _IoCounters),
        ("process_memory_limit", ctypes.c_size_t),
        ("job_memory_limit", ctypes.c_size_t),
        ("peak_process_memory_used", ctypes.c_size_t),
        ("peak_job_memory_used", ctypes.c_size_t),
    ]


class _StartupInfo(ctypes.Structure):
    _fields_ = [
        ("cb", wintypes.DWORD),
        ("lpReserved", wintypes.LPWSTR),
        ("lpDesktop", wintypes.LPWSTR),
        ("lpTitle", wintypes.LPWSTR),
        ("dwX", wintypes.DWORD),
        ("dwY", wintypes.DWORD),
        ("dwXSize", wintypes.DWORD),
        ("dwYSize", wintypes.DWORD),
        ("dwXCountChars", wintypes.DWORD),
        ("dwYCountChars", wintypes.DWORD),
        ("dwFillAttribute", wintypes.DWORD),
        ("dwFlags", wintypes.DWORD),
        ("wShowWindow", wintypes.WORD),
        ("cbReserved2", wintypes.WORD),
        ("lpReserved2", ctypes.POINTER(ctypes.c_ubyte)),
        ("hStdInput", wintypes.HANDLE),
        ("hStdOutput", wintypes.HANDLE),
        ("hStdError", wintypes.HANDLE),
    ]


class _StartupInfoEx(ctypes.Structure):
    _fields_ = [
        ("startup_info", _StartupInfo),
        ("attribute_list", ctypes.c_void_p),
    ]


class _SecurityAttributes(ctypes.Structure):
    _fields_ = [
        ("length", wintypes.DWORD),
        ("security_descriptor", ctypes.c_void_p),
        ("inherit_handle", wintypes.BOOL),
    ]


class _ProcessInformation(ctypes.Structure):
    _fields_ = [
        ("hProcess", wintypes.HANDLE),
        ("hThread", wintypes.HANDLE),
        ("dwProcessId", wintypes.DWORD),
        ("dwThreadId", wintypes.DWORD),
    ]


class _JobAccountingInformation(ctypes.Structure):
    _fields_ = [
        ("total_user_time", ctypes.c_longlong),
        ("total_kernel_time", ctypes.c_longlong),
        ("this_period_total_user_time", ctypes.c_longlong),
        ("this_period_total_kernel_time", ctypes.c_longlong),
        ("total_page_fault_count", wintypes.DWORD),
        ("total_processes", wintypes.DWORD),
        ("active_processes", wintypes.DWORD),
        ("total_terminated_processes", wintypes.DWORD),
    ]


class _WindowsJob:
    KILL_ON_JOB_CLOSE = 0x2000
    EXTENDED_LIMIT_INFORMATION = 9
    JOB_OBJECT_QUERY = 0x0004
    JOB_OBJECT_TERMINATE = 0x0008
    JOB_OBJECT_SET_ATTRIBUTES = 0x0010
    JOB_OBJECT_ASSIGN_PROCESS = 0x0001
    SYNCHRONIZE = 0x00100000
    JOB_OBJECT_ALL_ACCESS = 0x001F001F
    JOB_LIST_ATTRIBUTE = 0x0002000D
    ERROR_ALREADY_EXISTS = 183

    def __init__(self, name: str, *, create: bool = True):
        if os.name != "nt":
            raise OSError("Windows Job Objects are available only on Windows")
        self.kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        self.kernel32.CreateJobObjectW.argtypes = [ctypes.c_void_p, ctypes.c_wchar_p]
        self.kernel32.CreateJobObjectW.restype = ctypes.c_void_p
        self.kernel32.SetInformationJobObject.argtypes = [
            ctypes.c_void_p,
            ctypes.c_int,
            ctypes.c_void_p,
            ctypes.c_uint32,
        ]
        self.kernel32.SetInformationJobObject.restype = ctypes.c_int
        self.kernel32.TerminateJobObject.argtypes = [ctypes.c_void_p, ctypes.c_uint32]
        self.kernel32.TerminateJobObject.restype = ctypes.c_int
        self.kernel32.QueryInformationJobObject.argtypes = [
            ctypes.c_void_p,
            ctypes.c_int,
            ctypes.c_void_p,
            ctypes.c_uint32,
            ctypes.c_void_p,
        ]
        self.kernel32.QueryInformationJobObject.restype = ctypes.c_int
        self.kernel32.CloseHandle.argtypes = [ctypes.c_void_p]
        self.name = name
        if create:
            self.handle = self._create_named_job(name)
        else:
            self.kernel32.OpenJobObjectW.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.LPCWSTR]
            self.kernel32.OpenJobObjectW.restype = ctypes.c_void_p
            rights = (
                self.JOB_OBJECT_QUERY
                | self.JOB_OBJECT_TERMINATE
                | self.SYNCHRONIZE
            )
            self.handle = self.kernel32.OpenJobObjectW(rights, False, name)
        if not self.handle:
            raise ctypes.WinError(ctypes.get_last_error())
        if create:
            limits = _ExtendedLimitInformation()
            limits.basic_limit_information.limit_flags = self.KILL_ON_JOB_CLOSE
            if not self.kernel32.SetInformationJobObject(
                self.handle,
                self.EXTENDED_LIMIT_INFORMATION,
                ctypes.byref(limits),
                ctypes.sizeof(limits),
            ):
                error = ctypes.get_last_error()
                self.close()
                raise ctypes.WinError(error)

    @classmethod
    def _create_named_job(cls, name: str):
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.CloseHandle.argtypes = [ctypes.c_void_p]
        kernel32.CloseHandle.restype = wintypes.BOOL
        # NULL SECURITY_ATTRIBUTES applies the creating user's default DACL
        # and makes the returned handle non-inheritable.
        kernel32.CreateJobObjectW.argtypes = [ctypes.c_void_p, wintypes.LPCWSTR]
        kernel32.CreateJobObjectW.restype = ctypes.c_void_p
        ctypes.set_last_error(0)
        handle = kernel32.CreateJobObjectW(None, name)
        error = ctypes.get_last_error()
        if not handle:
            raise ctypes.WinError(error)
        if error == cls.ERROR_ALREADY_EXISTS:
            kernel32.CloseHandle(handle)
            raise FileExistsError(f"Refusing to reuse existing Job Object: {name}")
        return handle

    def terminate(self, exit_code: int = 1) -> None:
        if self.handle and not self.kernel32.TerminateJobObject(self.handle, exit_code):
            raise ctypes.WinError(ctypes.get_last_error())

    def active_processes(self) -> int:
        info = _JobAccountingInformation()
        if not self.kernel32.QueryInformationJobObject(
            self.handle,
            1,  # JobObjectBasicAccountingInformation
            ctypes.byref(info),
            ctypes.sizeof(info),
            None,
        ):
            raise ctypes.WinError(ctypes.get_last_error())
        return info.active_processes

    def terminate_and_wait(self, timeout: float = 10, exit_code: int = 1) -> None:
        process_handles = self._capture_process_handles()
        try:
            self.terminate(exit_code)
            deadline = time.monotonic() + timeout
            for _pid, _started, handle in process_handles:
                remaining_ms = max(0, int((deadline - time.monotonic()) * 1000))
                state = self.kernel32.WaitForSingleObject(handle, remaining_ms)
                if state != 0:
                    raise RuntimeError("A process in the Job Object did not confirm termination")
            self._wait_empty(deadline)
        finally:
            for _pid, _started, handle in process_handles:
                self.kernel32.CloseHandle(handle)

    def _capture_process_handles(self) -> list[tuple[int, datetime, int]]:
        kernel32 = self.kernel32
        kernel32.OpenProcess.argtypes = [ctypes.c_uint32, ctypes.c_int, ctypes.c_uint32]
        kernel32.OpenProcess.restype = ctypes.c_void_p
        kernel32.GetProcessTimes.argtypes = [
            ctypes.c_void_p,
            ctypes.POINTER(wintypes.FILETIME),
            ctypes.POINTER(wintypes.FILETIME),
            ctypes.POINTER(wintypes.FILETIME),
            ctypes.POINTER(wintypes.FILETIME),
        ]
        kernel32.GetProcessTimes.restype = wintypes.BOOL
        kernel32.IsProcessInJob.argtypes = [ctypes.c_void_p, ctypes.c_void_p, ctypes.POINTER(wintypes.BOOL)]
        kernel32.IsProcessInJob.restype = wintypes.BOOL
        captured: list[tuple[int, datetime, int]] = []
        for process_id in self._process_ids():
            handle = kernel32.OpenProcess(0x1000 | 0x00100000, 0, process_id)
            if not handle:
                continue
            created, exited, kernel, user = (wintypes.FILETIME() for _ in range(4))
            if not kernel32.GetProcessTimes(
                handle,
                ctypes.byref(created),
                ctypes.byref(exited),
                ctypes.byref(kernel),
                ctypes.byref(user),
            ):
                kernel32.CloseHandle(handle)
                continue
            in_job = wintypes.BOOL()
            if not kernel32.IsProcessInJob(handle, self.handle, ctypes.byref(in_job)) or not in_job.value:
                kernel32.CloseHandle(handle)
                continue
            ticks = (created.dwHighDateTime << 32) | created.dwLowDateTime
            started = datetime(1601, 1, 1, tzinfo=UTC) + timedelta(microseconds=ticks // 10)
            captured.append((process_id, started, handle))
        return captured

    def _process_ids(self) -> list[int]:
        kernel32 = self.kernel32
        for capacity in (64, 256, 1024, 4096):
            pid_list_type = type(
                "_BasicProcessIdList",
                (ctypes.Structure,),
                {
                    "_fields_": [
                        ("number_of_assigned_processes", wintypes.DWORD),
                        ("number_of_process_ids", wintypes.DWORD),
                        ("process_ids", ctypes.c_size_t * capacity),
                    ]
                },
            )
            info = pid_list_type()
            if kernel32.QueryInformationJobObject(
                self.handle,
                3,  # JobObjectBasicProcessIdList
                ctypes.byref(info),
                ctypes.sizeof(info),
                None,
            ):
                count = min(info.number_of_process_ids, capacity)
                return [int(info.process_ids[index]) for index in range(count)]
            if ctypes.get_last_error() != 234:  # ERROR_MORE_DATA
                raise ctypes.WinError(ctypes.get_last_error())
        raise RuntimeError("Job Object contains too many processes to verify safely")

    def _wait_empty(self, deadline: float) -> None:
        while self.active_processes():
            if time.monotonic() >= deadline:
                raise RuntimeError("Process tree termination was not confirmed")
            time.sleep(0.025)

    def close(self) -> None:
        if self.handle:
            self.kernel32.CloseHandle(self.handle)
            self.handle = None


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
            process = _WindowsProcess(kernel32, process_handle, process_info.dwProcessId)
            managed_process = process
            process_handle = None
            started = self._handle_creation_time(kernel32, process.handle)
            if started is None:
                # Fall back to reopening by PID for children that are still
                # alive; the handle-based read already covers instant exits.
                started = process_started_at(process.pid)
            if started is None:
                raise RuntimeError("Could not read the child process creation time")
            managed = ManagedProcess(process, process.pid, started, job)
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
                if managed_process.poll() is None:
                    cleanup_confirmed = False
                managed_process.close()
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
        kernel32 = job.kernel32
        kernel32.InitializeProcThreadAttributeList.argtypes = [
            ctypes.c_void_p,
            wintypes.DWORD,
            wintypes.DWORD,
            ctypes.POINTER(ctypes.c_size_t),
        ]
        kernel32.InitializeProcThreadAttributeList.restype = wintypes.BOOL
        kernel32.UpdateProcThreadAttribute.argtypes = [
            ctypes.c_void_p,
            wintypes.DWORD,
            ctypes.c_size_t,
            ctypes.c_void_p,
            ctypes.c_size_t,
            ctypes.c_void_p,
            ctypes.POINTER(ctypes.c_size_t),
        ]
        kernel32.UpdateProcThreadAttribute.restype = wintypes.BOOL
        kernel32.DeleteProcThreadAttributeList.argtypes = [ctypes.c_void_p]
        attribute_count = 1 if handle_list is None else 2
        size = ctypes.c_size_t()
        kernel32.InitializeProcThreadAttributeList(None, attribute_count, 0, ctypes.byref(size))
        if not size.value:
            raise ctypes.WinError(ctypes.get_last_error())
        attribute_buffer = ctypes.create_string_buffer(size.value)
        if not kernel32.InitializeProcThreadAttributeList(attribute_buffer, attribute_count, 0, ctypes.byref(size)):
            raise ctypes.WinError(ctypes.get_last_error())
        job_handles = (ctypes.c_void_p * 1)(job.handle)
        if not kernel32.UpdateProcThreadAttribute(
            attribute_buffer,
            0,
            _WindowsJob.JOB_LIST_ATTRIBUTE,
            ctypes.cast(job_handles, ctypes.c_void_p),
            ctypes.sizeof(job_handles),
            None,
            None,
        ):
            error = ctypes.get_last_error()
            kernel32.DeleteProcThreadAttributeList(attribute_buffer)
            raise ctypes.WinError(error)
        if handle_list is not None:
            handles = (ctypes.c_void_p * len(handle_list))(*handle_list)
            if not kernel32.UpdateProcThreadAttribute(
                attribute_buffer,
                0,
                PROC_THREAD_ATTRIBUTE_HANDLE_LIST,
                ctypes.cast(handles, ctypes.c_void_p),
                ctypes.sizeof(handles),
                None,
                None,
            ):
                error = ctypes.get_last_error()
                kernel32.DeleteProcThreadAttributeList(attribute_buffer)
                raise ctypes.WinError(error)
        else:
            handles = None
        startup = _StartupInfoEx()
        startup.startup_info.cb = ctypes.sizeof(startup)
        startup.attribute_list = ctypes.cast(attribute_buffer, ctypes.c_void_p)
        # Windows documents that lpValue for each proc-thread attribute must
        # persist until DeleteProcThreadAttributeList.  Return every backing
        # array so the caller keeps them alive until the list is destroyed.
        return startup, attribute_buffer, job_handles, handles

    @staticmethod
    def _delete_attribute_list(attribute_buffer) -> None:
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.DeleteProcThreadAttributeList.argtypes = [ctypes.c_void_p]
        kernel32.DeleteProcThreadAttributeList(attribute_buffer)

    @staticmethod
    def _resume_thread(thread_handle) -> int:
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.ResumeThread.argtypes = [ctypes.c_void_p]
        kernel32.ResumeThread.restype = ctypes.c_uint32
        return kernel32.ResumeThread(thread_handle)

    @staticmethod
    def _handle_creation_time(kernel32, process_handle):
        kernel32.GetProcessTimes.argtypes = [
            ctypes.c_void_p,
            ctypes.POINTER(wintypes.FILETIME),
            ctypes.POINTER(wintypes.FILETIME),
            ctypes.POINTER(wintypes.FILETIME),
            ctypes.POINTER(wintypes.FILETIME),
        ]
        kernel32.GetProcessTimes.restype = wintypes.BOOL
        created, exited, kernel, user = (wintypes.FILETIME() for _ in range(4))
        if not kernel32.GetProcessTimes(
            process_handle,
            ctypes.byref(created),
            ctypes.byref(exited),
            ctypes.byref(kernel),
            ctypes.byref(user),
        ):
            return None
        ticks = (created.dwHighDateTime << 32) | created.dwLowDateTime
        return datetime(1601, 1, 1, tzinfo=UTC) + timedelta(microseconds=ticks // 10)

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


class _WindowsProcess:
    STILL_ACTIVE = 259

    def __init__(self, kernel32, handle, pid: int):
        self.kernel32 = kernel32
        self.handle = handle
        self.pid = pid
        self.returncode: int | None = None
        self.kernel32.GetExitCodeProcess.argtypes = [ctypes.c_void_p, ctypes.POINTER(wintypes.DWORD)]
        self.kernel32.GetExitCodeProcess.restype = wintypes.BOOL
        self.kernel32.WaitForSingleObject.argtypes = [ctypes.c_void_p, wintypes.DWORD]
        self.kernel32.WaitForSingleObject.restype = wintypes.DWORD
        self.kernel32.CloseHandle.argtypes = [ctypes.c_void_p]

    def poll(self) -> int | None:
        if self.returncode is not None:
            return self.returncode
        wait_state = self.kernel32.WaitForSingleObject(self.handle, 0)
        if wait_state == 0:
            exit_code = wintypes.DWORD()
            if not self.kernel32.GetExitCodeProcess(self.handle, ctypes.byref(exit_code)):
                raise ctypes.WinError(ctypes.get_last_error())
            self.returncode = int(exit_code.value)
        elif wait_state != 0x102:
            raise ctypes.WinError(ctypes.get_last_error())
        return self.returncode

    def wait(self, timeout: float | None = None) -> int:
        timeout_ms = 0xFFFFFFFF if timeout is None else max(0, min(0xFFFFFFFE, int(timeout * 1000)))
        wait_state = self.kernel32.WaitForSingleObject(self.handle, timeout_ms)
        if wait_state == 0x102:
            raise subprocess.TimeoutExpired(str(self.pid), timeout)
        if wait_state != 0:
            raise ctypes.WinError(ctypes.get_last_error())
        exit_code = wintypes.DWORD()
        if not self.kernel32.GetExitCodeProcess(self.handle, ctypes.byref(exit_code)):
            raise ctypes.WinError(ctypes.get_last_error())
        self.returncode = int(exit_code.value)
        return self.returncode

    def close(self) -> None:
        if self.handle:
            self.kernel32.CloseHandle(self.handle)
            self.handle = None
