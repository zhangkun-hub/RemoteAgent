"""Confined, read-only file existence checks scoped to one Project Root.

This module never exposes arbitrary filesystem access to the validator.  It
only answers "does a regular file exist at this project-relative path?" and
enforces Windows containment rules, including reparse-point rejection and a
handle-based final-path verification for the opened object.
"""

from __future__ import annotations

import ctypes
import os
import re
import stat
from ctypes import wintypes
from pathlib import Path

MAX_FILE_PATH_LEN = 1024

_RESERVED_NAME = re.compile(r"(?i)^(con|prn|aux|nul|com[1-9]|lpt[1-9])(?:\.|$)")
_INVALID_CHARS = set('<>:"|?*') | {chr(code) for code in range(32)}

_FILE_ATTRIBUTE_DIRECTORY = 0x10
_FILE_ATTRIBUTE_REPARSE_POINT = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)

_GENERIC_READ = 0x80000000
_FILE_SHARE_READ = 0x1
_FILE_SHARE_WRITE = 0x2
_FILE_SHARE_DELETE = 0x4
_OPEN_EXISTING = 3
_FILE_FLAG_BACKUP_SEMANTICS = 0x02000000
_FILE_FLAG_OPEN_REPARSE_POINT = 0x00200000

_ERROR_FILE_NOT_FOUND = 2
_ERROR_PATH_NOT_FOUND = 3


class FileSystemAccessError(Exception):
    """A file validation check could not be completed safely."""


def validate_relative_path(path: str) -> list[str]:
    """Validate a project-relative path and return its components.

    Raises ``ValueError`` for anything that is not a safe, relative Windows
    path.  This is a pure static check and is not a substitute for the dynamic
    filesystem checks performed by :class:`FileSystemContext`.
    """
    if not isinstance(path, str) or not path:
        raise ValueError("file path must be a non-empty string")
    if len(path) > MAX_FILE_PATH_LEN:
        raise ValueError("file path is too long")
    if any(char in _INVALID_CHARS for char in path):
        raise ValueError("file path contains invalid characters")
    if path.startswith(("\\", "/")):
        raise ValueError("file path must be relative")
    if re.match(r"^[A-Za-z]:", path):
        raise ValueError("file path must be relative")
    if ":" in path:
        raise ValueError("file path contains a colon")
    if re.search(r"[\\/]{2,}", path):
        raise ValueError("file path contains empty components")
    if path.endswith(("\\", "/")):
        raise ValueError("file path must not end with a separator")

    parts = re.split(r"[\\/]+", path)
    for part in parts:
        if part in {".", ".."}:
            raise ValueError("file path must not contain '.' or '..'")
        if part.endswith((".", " ")):
            raise ValueError("file path component must not end with a dot or space")
        if _RESERVED_NAME.match(part):
            raise ValueError("file path uses a reserved device name")
    return parts


def _is_reparse_point(path: Path) -> bool:
    try:
        info = os.lstat(path)
    except OSError:
        return True
    return _is_reparse_info(info)


def _is_reparse_info(info: os.stat_result) -> bool:
    if os.name == "nt":
        return bool(getattr(info, "st_file_attributes", 0) & _FILE_ATTRIBUTE_REPARSE_POINT)
    return stat.S_ISLNK(info.st_mode)


def _reject_reparse_ancestors(path: Path) -> None:
    """Reject reparse points in the original (unresolved) ancestor chain."""
    absolute = os.path.abspath(str(path))
    if os.name == "nt":
        drive, tail = os.path.splitdrive(absolute)
        current = drive + os.sep
        parts = [part for part in re.split(r"[\\/]+", tail) if part]
    else:
        current = os.path.sep
        parts = [part for part in absolute.split(os.path.sep) if part]
    for part in parts:
        current = os.path.join(current, part)
        try:
            info = os.lstat(current)
        except OSError as exc:
            raise FileSystemAccessError(
                "could not inspect a project root ancestor"
            ) from exc
        if _is_reparse_info(info):
            raise FileSystemAccessError("project root ancestor must not be a reparse point")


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


class FileSystemContext:
    """Answer existence questions for paths inside one canonical Project Root."""

    def __init__(self, project_root: str | Path):
        original = Path(project_root)
        _reject_reparse_ancestors(original)
        try:
            root = original.resolve(strict=True)
        except (OSError, RuntimeError) as exc:
            raise FileSystemAccessError(
                "project root does not exist or cannot be resolved"
            ) from exc
        if not root.is_dir():
            raise FileSystemAccessError("project root is not a directory")
        if _is_reparse_point(root):
            raise FileSystemAccessError("project root must not be a reparse point")
        self.root = root

    def file_exists(self, relative_path: str) -> bool:
        return self._check(relative_path) == "file"

    def path_kind(self, relative_path: str) -> str:
        """Return file, directory, or absent for a confined relative path."""
        return self._check(relative_path)

    def _check(self, relative_path: str) -> str:
        try:
            parts = validate_relative_path(relative_path)
        except ValueError as exc:
            raise FileSystemAccessError(str(exc)) from exc

        candidate = self.root.joinpath(*parts)
        if not _lexically_within(candidate, self.root):
            raise FileSystemAccessError("file path escapes the project root")
        self._reject_reparse_components(parts)
        if os.name == "nt":
            return self._probe_windows(candidate)
        return self._probe_portable(candidate)

    def _reject_reparse_components(self, parts: list[str]) -> None:
        current = self.root
        for part in parts:
            current = current / part
            try:
                info = os.lstat(current)
            except FileNotFoundError:
                break
            except OSError as exc:
                raise FileSystemAccessError("could not inspect a path component") from exc
            if _is_reparse_info(info):
                raise FileSystemAccessError("reparse point is not allowed in the path")

    def _probe_windows(self, candidate: Path) -> str:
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
        kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
        kernel32.CloseHandle.restype = wintypes.BOOL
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

        handle = kernel32.CreateFileW(
            str(candidate),
            _GENERIC_READ,
            _FILE_SHARE_READ | _FILE_SHARE_WRITE | _FILE_SHARE_DELETE,
            None,
            _OPEN_EXISTING,
            _FILE_FLAG_BACKUP_SEMANTICS | _FILE_FLAG_OPEN_REPARSE_POINT,
            None,
        )
        if handle == ctypes.c_void_p(-1).value:
            error = ctypes.get_last_error()
            if error in {_ERROR_FILE_NOT_FOUND, _ERROR_PATH_NOT_FOUND}:
                return "absent"
            raise FileSystemAccessError(f"could not open path (winerror {error})")
        try:
            info = _BY_HANDLE_FILE_INFORMATION()
            if not kernel32.GetFileInformationByHandle(handle, ctypes.byref(info)):
                error = ctypes.get_last_error()
                raise FileSystemAccessError(f"could not inspect file handle (winerror {error})")
            if info.dwFileAttributes & _FILE_ATTRIBUTE_REPARSE_POINT:
                raise FileSystemAccessError("reparse point is not allowed")
            final_path = self._final_path_from_handle(kernel32, handle)
            if not _final_path_within(final_path, self.root):
                raise FileSystemAccessError("resolved file is outside the project root")
            if info.dwFileAttributes & _FILE_ATTRIBUTE_DIRECTORY:
                return "directory"
            return "file"
        finally:
            kernel32.CloseHandle(handle)

    @staticmethod
    def _final_path_from_handle(kernel32, handle) -> str:
        size = 1024
        buffer = ctypes.create_unicode_buffer(size)
        length = kernel32.GetFinalPathNameByHandleW(handle, buffer, size, 0)
        if length == 0:
            raise FileSystemAccessError(
                f"could not resolve final path (winerror {ctypes.get_last_error()})"
            )
        if length >= size:
            buffer = ctypes.create_unicode_buffer(length + 1)
            length = kernel32.GetFinalPathNameByHandleW(handle, buffer, length + 1, 0)
            if length == 0:
                raise FileSystemAccessError(
                    f"could not resolve final path (winerror {ctypes.get_last_error()})"
                )
        return buffer[:length]

    def _probe_portable(self, candidate: Path) -> str:
        try:
            info = os.lstat(candidate)
        except FileNotFoundError:
            return "absent"
        except OSError as exc:
            raise FileSystemAccessError("could not inspect path") from exc
        if _is_reparse_info(info):
            raise FileSystemAccessError("reparse point is not allowed")
        try:
            resolved = candidate.resolve(strict=True)
        except (OSError, RuntimeError) as exc:
            raise FileSystemAccessError("could not resolve path") from exc
        if not _lexically_within(resolved, self.root):
            raise FileSystemAccessError("resolved file is outside the project root")
        return "directory" if resolved.is_dir() else "file"


def _lexically_within(candidate: Path, root: Path) -> bool:
    try:
        return os.path.commonpath(
            [os.path.normcase(str(candidate)), os.path.normcase(str(root))]
        ) == os.path.normcase(str(root))
    except ValueError:
        return False


def _final_path_within(final_path: str, root: Path) -> bool:
    normalized = final_path
    if normalized.startswith("\\\\?\\") or normalized.startswith("\\\\.\\"):
        normalized = normalized[4:]
    if normalized.upper().startswith("UNC"):
        return False
    try:
        return os.path.commonpath(
            [os.path.normcase(os.path.normpath(normalized)), os.path.normcase(str(root))]
        ) == os.path.normcase(str(root))
    except ValueError:
        return False
