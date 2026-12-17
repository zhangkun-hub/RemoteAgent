"""Windows PID plus OS-reported creation-time verification."""

import ctypes
import os
from datetime import UTC, datetime, timedelta


class FILETIME(ctypes.Structure):
    _fields_ = [("low", ctypes.c_uint32), ("high", ctypes.c_uint32)]


def _read_process_identity(process_id: int) -> datetime | bool | None:
    """Return creation time, False for an absent PID, and None if unreadable."""
    if os.name != "nt":
        return None
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.OpenProcess.argtypes = [ctypes.c_uint32, ctypes.c_int, ctypes.c_uint32]
    kernel32.OpenProcess.restype = ctypes.c_void_p
    kernel32.GetProcessTimes.argtypes = [
        ctypes.c_void_p,
        ctypes.POINTER(FILETIME),
        ctypes.POINTER(FILETIME),
        ctypes.POINTER(FILETIME),
        ctypes.POINTER(FILETIME),
    ]
    kernel32.GetProcessTimes.restype = ctypes.c_int
    kernel32.WaitForSingleObject.argtypes = [ctypes.c_void_p, ctypes.c_uint32]
    kernel32.WaitForSingleObject.restype = ctypes.c_uint32
    kernel32.CloseHandle.argtypes = [ctypes.c_void_p]
    handle = kernel32.OpenProcess(0x1000 | 0x00100000, 0, process_id)  # QUERY_LIMITED_INFORMATION | SYNCHRONIZE
    if not handle:
        return False if ctypes.get_last_error() == 87 else None
    created, exited, kernel, user = FILETIME(), FILETIME(), FILETIME(), FILETIME()
    try:
        if not kernel32.GetProcessTimes(
            handle,
            ctypes.byref(created),
            ctypes.byref(exited),
            ctypes.byref(kernel),
            ctypes.byref(user),
        ):
            return None
        wait_state = kernel32.WaitForSingleObject(handle, 0)
        if wait_state == 0:  # WAIT_OBJECT_0
            return False
        if wait_state != 0x102:  # WAIT_TIMEOUT means the process is still active.
            return None
    finally:
        kernel32.CloseHandle(handle)
    ticks = (created.high << 32) | created.low
    return datetime(1601, 1, 1, tzinfo=UTC) + timedelta(microseconds=ticks // 10)


def process_started_at(process_id: int) -> datetime | None:
    """Return actual process creation time, or None if identity cannot be read."""
    value = _read_process_identity(process_id)
    return value if isinstance(value, datetime) else None


def process_identity_matches(process_id: int | None, started_at: datetime | None) -> bool | None:
    """True: same process; False: absent or PID reused; None: cannot verify."""
    if process_id is None or started_at is None:
        return None
    actual = _read_process_identity(process_id)
    if actual is False:
        return False
    if actual is None:
        return None
    expected = started_at.astimezone(UTC) if started_at.tzinfo else started_at.replace(tzinfo=UTC)
    return actual == expected
