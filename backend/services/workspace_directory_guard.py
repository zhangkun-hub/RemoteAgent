"""Handle-backed directory protection for managed workspaces."""

from __future__ import annotations

import ctypes
from ctypes import wintypes
from dataclasses import dataclass
import os
from pathlib import Path
import stat

_FILE_ATTRIBUTE_DIRECTORY = 0x10
_FILE_ATTRIBUTE_REPARSE_POINT = getattr(
    stat,
    "FILE_ATTRIBUTE_REPARSE_POINT",
    0x400,
)
_GENERIC_READ = 0x80000000
_FILE_SHARE_READ = 0x1
_FILE_SHARE_WRITE = 0x2
_OPEN_EXISTING = 3
_FILE_FLAG_BACKUP_SEMANTICS = 0x02000000
_FILE_FLAG_OPEN_REPARSE_POINT = 0x00200000
_INVALID_HANDLE_VALUE = ctypes.c_void_p(-1).value


class DirectoryGuardError(RuntimeError):
    """A directory could not be pinned to the verified filesystem object."""


class _FILETIME(ctypes.Structure):
    _fields_ = [
        ("dwLowDateTime", wintypes.DWORD),
        ("dwHighDateTime", wintypes.DWORD),
    ]


class _BY_HANDLE_FILE_INFORMATION(ctypes.Structure):
    _fields_ = [
        ("dwFileAttributes", wintypes.DWORD),
        ("ftCreationTime", _FILETIME),
        ("ftLastAccessTime", _FILETIME),
        ("ftLastWriteTime", _FILETIME),
        ("dwVolumeSerialNumber", wintypes.DWORD),
        ("nFileSizeHigh", wintypes.DWORD),
        ("nFileSizeLow", wintypes.DWORD),
        ("nNumberOfLinks", wintypes.DWORD),
        ("nFileIndexHigh", wintypes.DWORD),
        ("nFileIndexLow", wintypes.DWORD),
    ]


def _same_path(left: Path, right: Path) -> bool:
    return os.path.normcase(os.path.normpath(str(left))) == os.path.normcase(
        os.path.normpath(str(right))
    )


def _handle_final_path(kernel32, handle) -> Path:
    size = 1024
    buffer = ctypes.create_unicode_buffer(size)
    length = kernel32.GetFinalPathNameByHandleW(
        handle,
        buffer,
        size,
        0,
    )
    if length == 0:
        raise DirectoryGuardError("could not resolve directory handle")
    if length >= size:
        buffer = ctypes.create_unicode_buffer(length + 1)
        length = kernel32.GetFinalPathNameByHandleW(
            handle,
            buffer,
            length + 1,
            0,
        )
        if length == 0:
            raise DirectoryGuardError("could not resolve directory handle")
    raw = buffer[:length]
    if raw.startswith("\\\\?\\UNC\\"):
        raise DirectoryGuardError("UNC directory handles are not supported")
    if raw.startswith("\\\\?\\"):
        raw = raw[4:]
    return Path(raw)


@dataclass
class PinnedDirectory:
    path: Path
    identity: tuple[int, ...]
    handle: int | None = None
    fd: int | None = None

    def close(self) -> None:
        if self.handle is not None:
            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
            kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
            kernel32.CloseHandle.restype = wintypes.BOOL
            kernel32.CloseHandle(self.handle)
            self.handle = None
        if self.fd is not None:
            os.close(self.fd)
            self.fd = None

    def __enter__(self) -> "PinnedDirectory":
        return self

    def __exit__(self, _exc_type, _exc, _traceback) -> None:
        self.close()


def _open_windows_directory(path: Path) -> PinnedDirectory:
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.CreateFileW.argtypes = [
        wintypes.LPCWSTR,
        wintypes.DWORD,
        wintypes.DWORD,
        wintypes.LPVOID,
        wintypes.DWORD,
        wintypes.DWORD,
        wintypes.HANDLE,
    ]
    kernel32.CreateFileW.restype = wintypes.HANDLE
    kernel32.GetFileInformationByHandle.argtypes = [
        wintypes.HANDLE,
        ctypes.POINTER(_BY_HANDLE_FILE_INFORMATION),
    ]
    kernel32.GetFileInformationByHandle.restype = wintypes.BOOL
    kernel32.GetFinalPathNameByHandleW.argtypes = [
        wintypes.HANDLE,
        wintypes.LPWSTR,
        wintypes.DWORD,
        wintypes.DWORD,
    ]
    kernel32.GetFinalPathNameByHandleW.restype = wintypes.DWORD
    kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
    kernel32.CloseHandle.restype = wintypes.BOOL

    handle = kernel32.CreateFileW(
        str(path),
        _GENERIC_READ,
        _FILE_SHARE_READ | _FILE_SHARE_WRITE,
        None,
        _OPEN_EXISTING,
        _FILE_FLAG_BACKUP_SEMANTICS | _FILE_FLAG_OPEN_REPARSE_POINT,
        None,
    )
    if handle == _INVALID_HANDLE_VALUE:
        raise DirectoryGuardError("could not open directory handle")
    try:
        info = _BY_HANDLE_FILE_INFORMATION()
        if not kernel32.GetFileInformationByHandle(
            handle,
            ctypes.byref(info),
        ):
            raise DirectoryGuardError("could not inspect directory handle")
        if not info.dwFileAttributes & _FILE_ATTRIBUTE_DIRECTORY:
            raise DirectoryGuardError("protected path is not a directory")
        if info.dwFileAttributes & _FILE_ATTRIBUTE_REPARSE_POINT:
            raise DirectoryGuardError("reparse directory cannot be protected")
        final_path = _handle_final_path(kernel32, handle)
        identity = (
            int(info.dwVolumeSerialNumber),
            (int(info.nFileIndexHigh) << 32) | int(info.nFileIndexLow),
        )
        return PinnedDirectory(
            path=final_path,
            identity=identity,
            handle=handle,
        )
    except Exception:
        kernel32.CloseHandle(handle)
        raise


def _open_posix_directory(path: Path) -> PinnedDirectory:
    flags = os.O_RDONLY
    flags |= getattr(os, "O_DIRECTORY", 0)
    flags |= getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(path, flags)
    except OSError as exc:
        raise DirectoryGuardError("could not open directory") from exc
    try:
        info = os.fstat(fd)
        if not stat.S_ISDIR(info.st_mode):
            raise DirectoryGuardError("protected path is not a directory")
        return PinnedDirectory(
            path=Path(os.path.realpath(path)),
            identity=(int(info.st_dev), int(info.st_ino)),
            fd=fd,
        )
    except Exception:
        os.close(fd)
        raise


def _open_directory(path: Path) -> PinnedDirectory:
    if os.name == "nt":
        return _open_windows_directory(path)
    return _open_posix_directory(path)


def pin_directory(path: Path, *, expected: Path | None = None) -> PinnedDirectory:
    """Open one directory handle and verify its handle-derived final path."""
    opened = _open_directory(path)
    try:
        if expected is not None and not _same_path(opened.path, expected):
            raise DirectoryGuardError(
                "directory handle resolved to an unexpected path"
            )
        return opened
    except Exception:
        opened.close()
        raise


class WorkspaceDirectoryLease:
    """Pin root and target directories and verify their path identity."""

    def __init__(self, root: Path, target: Path):
        self.root_expected = root
        self.target_expected = target
        self._root: PinnedDirectory | None = None
        self._target: PinnedDirectory | None = None
        self._root = pin_directory(root, expected=root)
        try:
            self._root_path = self._root.path
        except Exception:
            self.close()
            raise

    @property
    def root_path(self) -> Path:
        return self._root_path

    @property
    def target_open(self) -> bool:
        return self._target is not None

    @property
    def target_path(self) -> Path:
        if self._target is None:
            raise DirectoryGuardError("target directory is not open")
        return self._target.path

    @property
    def target_identity(self) -> tuple[int, ...]:
        if self._target is None:
            raise DirectoryGuardError("target directory is not open")
        return self._target.identity

    def open_target(self) -> None:
        if self._target is not None:
            return
        opened = pin_directory(
            self.target_expected,
            expected=self.target_expected,
        )
        try:
            self._target = opened
        except Exception:
            opened.close()
            raise

    def assert_current(self) -> None:
        if self._root is None or self._target is None:
            raise DirectoryGuardError("workspace directories are not protected")
        root_probe = pin_directory(
            self.root_expected,
            expected=self.root_expected,
        )
        try:
            if root_probe.identity != self._root.identity:
                raise DirectoryGuardError("workspace root identity changed")
        finally:
            root_probe.close()
        target_probe = pin_directory(
            self.target_expected,
            expected=self.target_expected,
        )
        try:
            if target_probe.identity != self._target.identity:
                raise DirectoryGuardError("workspace target identity changed")
        finally:
            target_probe.close()

    def close(self) -> None:
        if self._target is not None:
            self._target.close()
            self._target = None
        if self._root is not None:
            self._root.close()
            self._root = None

    def __enter__(self) -> "WorkspaceDirectoryLease":
        return self

    def __exit__(self, _exc_type, _exc, _traceback) -> None:
        self.close()
