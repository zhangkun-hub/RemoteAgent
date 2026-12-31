"""Reusable Windows Job Object and process-handle primitives."""

from __future__ import annotations

import ctypes
import os
import subprocess
import time
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from ctypes import wintypes


PROC_THREAD_ATTRIBUTE_JOB_LIST = 0x0002000D
PROC_THREAD_ATTRIBUTE_HANDLE_LIST = 0x00020002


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


class WindowsJobInitializationError(OSError):
    """Job configuration failed and its handle could not be closed."""

    def __init__(self, error_code: int, job: "WindowsJob"):
        self.error_code = int(error_code)
        self.job = job
        super().__init__(
            "Windows Job initialization failed and handle cleanup "
            "was not confirmed"
        )


class ProcessTreeTerminationUnconfirmed(RuntimeError):
    """A Job process or the complete tree did not confirm termination."""


class WindowsJob:
    KILL_ON_JOB_CLOSE = 0x2000
    EXTENDED_LIMIT_INFORMATION = 9
    JOB_OBJECT_QUERY = 0x0004
    JOB_OBJECT_TERMINATE = 0x0008
    JOB_OBJECT_SET_ATTRIBUTES = 0x0010
    JOB_OBJECT_ASSIGN_PROCESS = 0x0001
    SYNCHRONIZE = 0x00100000
    JOB_OBJECT_ALL_ACCESS = 0x001F001F
    JOB_LIST_ATTRIBUTE = PROC_THREAD_ATTRIBUTE_JOB_LIST
    ERROR_ALREADY_EXISTS = 183

    def __init__(self, name: str | None, *, create: bool = True):
        if os.name != "nt":
            raise OSError("Windows Job Objects are available only on Windows")
        self.kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        self.kernel32.CreateJobObjectW.argtypes = [
            ctypes.c_void_p,
            ctypes.c_wchar_p,
        ]
        self.kernel32.CreateJobObjectW.restype = ctypes.c_void_p
        self.kernel32.SetInformationJobObject.argtypes = [
            ctypes.c_void_p,
            ctypes.c_int,
            ctypes.c_void_p,
            ctypes.c_uint32,
        ]
        self.kernel32.SetInformationJobObject.restype = ctypes.c_int
        self.kernel32.TerminateJobObject.argtypes = [
            ctypes.c_void_p,
            ctypes.c_uint32,
        ]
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
            self.kernel32.OpenJobObjectW.argtypes = [
                wintypes.DWORD,
                wintypes.BOOL,
                wintypes.LPCWSTR,
            ]
            self.kernel32.OpenJobObjectW.restype = ctypes.c_void_p
            rights = (
                self.JOB_OBJECT_QUERY
                | self.JOB_OBJECT_TERMINATE
                | self.SYNCHRONIZE
            )
            self.handle = self.kernel32.OpenJobObjectW(
                rights,
                False,
                name,
            )
        if not self.handle:
            raise ctypes.WinError(ctypes.get_last_error())
        if create:
            limits = _ExtendedLimitInformation()
            limits.basic_limit_information.limit_flags = (
                self.KILL_ON_JOB_CLOSE
            )
            if not self.kernel32.SetInformationJobObject(
                self.handle,
                self.EXTENDED_LIMIT_INFORMATION,
                ctypes.byref(limits),
                ctypes.sizeof(limits),
            ):
                error = ctypes.get_last_error()
                if not self.close_checked():
                    raise WindowsJobInitializationError(error, self)
                raise ctypes.WinError(error)

    @classmethod
    def _create_named_job(cls, name: str | None):
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.CloseHandle.argtypes = [ctypes.c_void_p]
        kernel32.CloseHandle.restype = wintypes.BOOL
        kernel32.CreateJobObjectW.argtypes = [
            ctypes.c_void_p,
            wintypes.LPCWSTR,
        ]
        kernel32.CreateJobObjectW.restype = ctypes.c_void_p
        ctypes.set_last_error(0)
        handle = kernel32.CreateJobObjectW(None, name)
        error = ctypes.get_last_error()
        if not handle:
            raise ctypes.WinError(error)
        if name is not None and error == cls.ERROR_ALREADY_EXISTS:
            kernel32.CloseHandle(handle)
            raise FileExistsError(
                f"Refusing to reuse existing Job Object: {name}"
            )
        return handle

    def terminate(self, exit_code: int = 1) -> None:
        if self.handle and not self.kernel32.TerminateJobObject(
            self.handle,
            exit_code,
        ):
            raise ctypes.WinError(ctypes.get_last_error())

    def active_processes(self) -> int:
        info = _JobAccountingInformation()
        if not self.kernel32.QueryInformationJobObject(
            self.handle,
            1,
            ctypes.byref(info),
            ctypes.sizeof(info),
            None,
        ):
            raise ctypes.WinError(ctypes.get_last_error())
        return info.active_processes

    def contains_process(self, pid: int) -> bool:
        """Return whether an existing process is assigned to this Job."""
        if type(pid) is not int or pid <= 0:
            return False
        kernel32 = self.kernel32
        kernel32.OpenProcess.argtypes = [
            wintypes.DWORD,
            wintypes.BOOL,
            wintypes.DWORD,
        ]
        kernel32.OpenProcess.restype = wintypes.HANDLE
        kernel32.IsProcessInJob.argtypes = [
            wintypes.HANDLE,
            wintypes.HANDLE,
            ctypes.POINTER(wintypes.BOOL),
        ]
        kernel32.IsProcessInJob.restype = wintypes.BOOL
        process = kernel32.OpenProcess(
            0x1000,
            False,
            pid,
        )
        if not process:
            return False
        try:
            in_job = wintypes.BOOL()
            return bool(
                kernel32.IsProcessInJob(
                    process,
                    self.handle,
                    ctypes.byref(in_job),
                )
                and in_job.value
            )
        finally:
            kernel32.CloseHandle(process)

    def wait_until_empty(self, timeout: float) -> bool:
        if timeout < 0:
            raise ValueError("timeout must be non-negative")
        kernel32 = self.kernel32
        kernel32.WaitForSingleObject.argtypes = [
            ctypes.c_void_p,
            wintypes.DWORD,
        ]
        kernel32.WaitForSingleObject.restype = wintypes.DWORD
        timeout_ms = max(0, min(0xFFFFFFFE, int(timeout * 1000)))
        state = kernel32.WaitForSingleObject(self.handle, timeout_ms)
        if state == 0x102:
            return False
        if state != 0:
            raise ctypes.WinError(ctypes.get_last_error())
        return self.active_processes() == 0

    def terminate_and_wait(
        self,
        timeout: float = 10,
        exit_code: int = 1,
    ) -> None:
        process_handles = self._capture_process_handles()
        try:
            self.terminate(exit_code)
            deadline = time.monotonic() + timeout
            for _pid, _started, handle in process_handles:
                remaining_ms = max(
                    0,
                    int((deadline - time.monotonic()) * 1000),
                )
                state = self.kernel32.WaitForSingleObject(
                    handle,
                    remaining_ms,
                )
                if state != 0:
                    raise ProcessTreeTerminationUnconfirmed(
                        "A process in the Job Object did not confirm "
                        "termination"
                    )
            self._wait_empty(deadline)
        finally:
            for _pid, _started, handle in process_handles:
                self.kernel32.CloseHandle(handle)

    def _capture_process_handles(self) -> list[tuple[int, datetime, int]]:
        kernel32 = self.kernel32
        kernel32.OpenProcess.argtypes = [
            ctypes.c_uint32,
            ctypes.c_int,
            ctypes.c_uint32,
        ]
        kernel32.OpenProcess.restype = ctypes.c_void_p
        kernel32.GetProcessTimes.argtypes = [
            ctypes.c_void_p,
            ctypes.POINTER(wintypes.FILETIME),
            ctypes.POINTER(wintypes.FILETIME),
            ctypes.POINTER(wintypes.FILETIME),
            ctypes.POINTER(wintypes.FILETIME),
        ]
        kernel32.GetProcessTimes.restype = wintypes.BOOL
        kernel32.IsProcessInJob.argtypes = [
            ctypes.c_void_p,
            ctypes.c_void_p,
            ctypes.POINTER(wintypes.BOOL),
        ]
        kernel32.IsProcessInJob.restype = wintypes.BOOL
        captured: list[tuple[int, datetime, int]] = []
        for process_id in self._process_ids():
            handle = kernel32.OpenProcess(
                0x1000 | 0x00100000,
                0,
                process_id,
            )
            if not handle:
                continue
            created, exited, kernel, user = (
                wintypes.FILETIME() for _ in range(4)
            )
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
            if (
                not kernel32.IsProcessInJob(
                    handle,
                    self.handle,
                    ctypes.byref(in_job),
                )
                or not in_job.value
            ):
                kernel32.CloseHandle(handle)
                continue
            ticks = (
                created.dwHighDateTime << 32
            ) | created.dwLowDateTime
            started = datetime(
                1601,
                1,
                1,
                tzinfo=UTC,
            ) + timedelta(microseconds=ticks // 10)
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
                        (
                            "number_of_assigned_processes",
                            wintypes.DWORD,
                        ),
                        ("number_of_process_ids", wintypes.DWORD),
                        ("process_ids", ctypes.c_size_t * capacity),
                    ]
                },
            )
            info = pid_list_type()
            if kernel32.QueryInformationJobObject(
                self.handle,
                3,
                ctypes.byref(info),
                ctypes.sizeof(info),
                None,
            ):
                count = min(info.number_of_process_ids, capacity)
                return [
                    int(info.process_ids[index])
                    for index in range(count)
                ]
            if ctypes.get_last_error() != 234:
                raise ctypes.WinError(ctypes.get_last_error())
        raise RuntimeError(
            "Job Object contains too many processes to verify safely"
        )

    def _wait_empty(self, deadline: float) -> None:
        while self.active_processes():
            if time.monotonic() >= deadline:
                raise ProcessTreeTerminationUnconfirmed(
                    "Process tree termination was not confirmed"
                )
            time.sleep(0.025)

    def close(self) -> None:
        self.close_checked()

    def close_checked(self) -> bool:
        if self.handle:
            if not self.kernel32.CloseHandle(self.handle):
                return False
            self.handle = None
        return True


class WindowsProcess:
    STILL_ACTIVE = 259

    def __init__(self, kernel32, handle, pid: int):
        self.kernel32 = kernel32
        self.handle = handle
        self.pid = pid
        self.returncode: int | None = None
        self.kernel32.GetExitCodeProcess.argtypes = [
            ctypes.c_void_p,
            ctypes.POINTER(wintypes.DWORD),
        ]
        self.kernel32.GetExitCodeProcess.restype = wintypes.BOOL
        self.kernel32.WaitForSingleObject.argtypes = [
            ctypes.c_void_p,
            wintypes.DWORD,
        ]
        self.kernel32.WaitForSingleObject.restype = wintypes.DWORD
        self.kernel32.CloseHandle.argtypes = [ctypes.c_void_p]

    def poll(self) -> int | None:
        if self.returncode is not None:
            return self.returncode
        wait_state = self.kernel32.WaitForSingleObject(self.handle, 0)
        if wait_state == 0:
            exit_code = wintypes.DWORD()
            if not self.kernel32.GetExitCodeProcess(
                self.handle,
                ctypes.byref(exit_code),
            ):
                raise ctypes.WinError(ctypes.get_last_error())
            self.returncode = int(exit_code.value)
        elif wait_state != 0x102:
            raise ctypes.WinError(ctypes.get_last_error())
        return self.returncode

    def wait(self, timeout: float | None = None) -> int:
        timeout_ms = (
            0xFFFFFFFF
            if timeout is None
            else max(0, min(0xFFFFFFFE, int(timeout * 1000)))
        )
        wait_state = self.kernel32.WaitForSingleObject(
            self.handle,
            timeout_ms,
        )
        if wait_state == 0x102:
            raise subprocess.TimeoutExpired(str(self.pid), timeout)
        if wait_state != 0:
            raise ctypes.WinError(ctypes.get_last_error())
        exit_code = wintypes.DWORD()
        if not self.kernel32.GetExitCodeProcess(
            self.handle,
            ctypes.byref(exit_code),
        ):
            raise ctypes.WinError(ctypes.get_last_error())
        self.returncode = int(exit_code.value)
        return self.returncode

    def terminate(self, exit_code: int = 1) -> None:
        kernel32 = self.kernel32
        kernel32.TerminateProcess.argtypes = [
            ctypes.c_void_p,
            ctypes.c_uint,
        ]
        kernel32.TerminateProcess.restype = wintypes.BOOL
        if not kernel32.TerminateProcess(self.handle, exit_code):
            raise ctypes.WinError(ctypes.get_last_error())

    def close(self) -> None:
        self.close_checked()

    def close_checked(self) -> bool:
        if self.handle:
            if not self.kernel32.CloseHandle(self.handle):
                return False
            self.handle = None
        return True


def startup_info_for_job(
    job: WindowsJob,
    handle_list: Sequence[int] | None = None,
):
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
    kernel32.InitializeProcThreadAttributeList(
        None,
        attribute_count,
        0,
        ctypes.byref(size),
    )
    if not size.value:
        raise ctypes.WinError(ctypes.get_last_error())
    attribute_buffer = ctypes.create_string_buffer(size.value)
    if not kernel32.InitializeProcThreadAttributeList(
        attribute_buffer,
        attribute_count,
        0,
        ctypes.byref(size),
    ):
        raise ctypes.WinError(ctypes.get_last_error())
    job_handles = (ctypes.c_void_p * 1)(job.handle)
    if not kernel32.UpdateProcThreadAttribute(
        attribute_buffer,
        0,
        PROC_THREAD_ATTRIBUTE_JOB_LIST,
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
    startup.attribute_list = ctypes.cast(
        attribute_buffer,
        ctypes.c_void_p,
    )
    return startup, attribute_buffer, job_handles, handles


def delete_attribute_list(attribute_buffer) -> None:
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.DeleteProcThreadAttributeList.argtypes = [ctypes.c_void_p]
    kernel32.DeleteProcThreadAttributeList(attribute_buffer)


def resume_thread(thread_handle) -> int:
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.ResumeThread.argtypes = [ctypes.c_void_p]
    kernel32.ResumeThread.restype = ctypes.c_uint32
    return kernel32.ResumeThread(thread_handle)


def process_creation_time(kernel32, process_handle) -> datetime | None:
    kernel32.GetProcessTimes.argtypes = [
        ctypes.c_void_p,
        ctypes.POINTER(wintypes.FILETIME),
        ctypes.POINTER(wintypes.FILETIME),
        ctypes.POINTER(wintypes.FILETIME),
        ctypes.POINTER(wintypes.FILETIME),
    ]
    kernel32.GetProcessTimes.restype = wintypes.BOOL
    created, exited, kernel, user = (
        wintypes.FILETIME() for _ in range(4)
    )
    if not kernel32.GetProcessTimes(
        process_handle,
        ctypes.byref(created),
        ctypes.byref(exited),
        ctypes.byref(kernel),
        ctypes.byref(user),
    ):
        return None
    ticks = (created.dwHighDateTime << 32) | created.dwLowDateTime
    return datetime(1601, 1, 1, tzinfo=UTC) + timedelta(
        microseconds=ticks // 10
    )
