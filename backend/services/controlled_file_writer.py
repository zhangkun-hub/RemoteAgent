"""Handle-level Windows implementation of approved Project file creation."""

from __future__ import annotations

import ctypes
from ctypes import wintypes
from dataclasses import dataclass
import hashlib
import os
from pathlib import Path
import stat
from uuid import UUID

from backend.services.project_file_access import validate_relative_path
from backend.services.project_file_operation_service import (
    CREATE_DIRECTORY,
    CREATE_FILE,
    FileOperationSpec,
)
from backend.services.workspace_directory_guard import pin_directory


_FILE_ATTRIBUTE_DIRECTORY = 0x10
_FILE_ATTRIBUTE_NORMAL = 0x80
_FILE_ATTRIBUTE_REPARSE_POINT = getattr(
    stat,
    "FILE_ATTRIBUTE_REPARSE_POINT",
    0x400,
)
_FILE_SHARE_READ = 0x1
_FILE_SHARE_WRITE = 0x2
_OPEN_EXISTING = 3
_CREATE_NEW = 1
_GENERIC_READ = 0x80000000
_GENERIC_WRITE = 0x40000000
_DELETE = 0x00010000
_SYNCHRONIZE = 0x00100000
_FILE_READ_ATTRIBUTES = 0x0080
_FILE_LIST_DIRECTORY = 0x0001
_FILE_ADD_FILE = 0x0002
_FILE_ADD_SUBDIRECTORY = 0x0004
_FILE_TRAVERSE = 0x0020
_FILE_READ_EA = 0x0008
_FILE_WRITE_DATA = 0x0002
_FILE_APPEND_DATA = 0x0004
_FILE_WRITE_EA = 0x0010
_FILE_WRITE_ATTRIBUTES = 0x0100
_READ_CONTROL = 0x00020000
_FILE_FLAG_BACKUP_SEMANTICS = 0x02000000
_FILE_FLAG_OPEN_REPARSE_POINT = 0x00200000
_INVALID_HANDLE_VALUE = ctypes.c_void_p(-1).value

_DIRECTORY_ACCESS = (
    _FILE_LIST_DIRECTORY
    | _FILE_ADD_FILE
    | _FILE_ADD_SUBDIRECTORY
    | _FILE_TRAVERSE
    | _FILE_READ_ATTRIBUTES
    | _READ_CONTROL
    | _SYNCHRONIZE
)
_FILE_DISPOSITION_INFO = 4
_FILE_OPEN = 1
_FILE_CREATE = 2
_FILE_DIRECTORY_FILE = 0x00000001
_FILE_SYNCHRONOUS_IO_NONALERT = 0x00000020
_FILE_NON_DIRECTORY_FILE = 0x00000040
_OBJ_CASE_INSENSITIVE = 0x00000040


class ControlledFileWriteError(RuntimeError):
    """An approved file operation could not be completed safely."""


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


class _UNICODE_STRING(ctypes.Structure):
    _fields_ = [
        ("Length", wintypes.USHORT),
        ("MaximumLength", wintypes.USHORT),
        ("Buffer", wintypes.LPWSTR),
    ]


class _OBJECT_ATTRIBUTES(ctypes.Structure):
    _fields_ = [
        ("Length", wintypes.ULONG),
        ("RootDirectory", wintypes.HANDLE),
        ("ObjectName", ctypes.POINTER(_UNICODE_STRING)),
        ("Attributes", wintypes.ULONG),
        ("SecurityDescriptor", ctypes.c_void_p),
        ("SecurityQualityOfService", ctypes.c_void_p),
    ]


class _IO_STATUS_BLOCK(ctypes.Structure):
    _fields_ = [
        ("Status", ctypes.c_void_p),
        ("Information", ctypes.c_size_t),
    ]


@dataclass(frozen=True, slots=True)
class CreatedObject:
    operation_id: UUID
    ordinal: int
    operation: str
    relative_path: str
    identity: tuple[int, int]
    size: int
    sha256: str | None


@dataclass(frozen=True, slots=True)
class RollbackResult:
    complete: bool
    removed: tuple[str, ...]
    failed: tuple[str, ...]
    reason_code: str | None = None


class ControlledFileWriter:
    """Create exact paths relative to a pinned Windows directory handle."""

    def __init__(
        self,
        root_path: str | Path,
        *,
        expected_root_identity: tuple[int, int],
    ) -> None:
        self._expected_identity = tuple(expected_root_identity)
        self._pin = pin_directory(
            Path(root_path),
            expected=Path(root_path),
        )
        if tuple(self._pin.identity) != self._expected_identity:
            self._pin.close()
            raise ControlledFileWriteError("project_root_identity_changed")
        self.root = self._pin.path
        self._kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        self._ntdll = ctypes.WinDLL("ntdll", use_last_error=True)
        self._configure_api()
        self._root_handle = self._open_root_handle()
        self.creation_cleanup_failed = False

    def close(self) -> None:
        if self._root_handle:
            self._kernel32.CloseHandle(self._root_handle)
            self._root_handle = 0
        if self._pin is not None:
            self._pin.close()
            self._pin = None

    def __enter__(self) -> "ControlledFileWriter":
        return self

    def __exit__(self, *_args) -> None:
        self.close()

    def _configure_api(self) -> None:
        self._kernel32.CreateFileW.argtypes = [
            wintypes.LPCWSTR,
            wintypes.DWORD,
            wintypes.DWORD,
            ctypes.c_void_p,
            wintypes.DWORD,
            wintypes.DWORD,
            wintypes.HANDLE,
        ]
        self._kernel32.CreateFileW.restype = wintypes.HANDLE
        self._kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
        self._kernel32.CloseHandle.restype = wintypes.BOOL
        self._kernel32.GetFileInformationByHandle.argtypes = [
            wintypes.HANDLE,
            ctypes.POINTER(_BY_HANDLE_FILE_INFORMATION),
        ]
        self._kernel32.GetFileInformationByHandle.restype = wintypes.BOOL
        self._kernel32.GetFinalPathNameByHandleW.argtypes = [
            wintypes.HANDLE,
            wintypes.LPWSTR,
            wintypes.DWORD,
            wintypes.DWORD,
        ]
        self._kernel32.GetFinalPathNameByHandleW.restype = wintypes.DWORD
        self._kernel32.WriteFile.argtypes = [
            wintypes.HANDLE,
            ctypes.c_void_p,
            wintypes.DWORD,
            ctypes.POINTER(wintypes.DWORD),
            ctypes.c_void_p,
        ]
        self._kernel32.WriteFile.restype = wintypes.BOOL
        self._kernel32.FlushFileBuffers.argtypes = [wintypes.HANDLE]
        self._kernel32.FlushFileBuffers.restype = wintypes.BOOL
        self._kernel32.SetFileInformationByHandle.argtypes = [
            wintypes.HANDLE,
            ctypes.c_int,
            ctypes.c_void_p,
            wintypes.DWORD,
        ]
        self._kernel32.SetFileInformationByHandle.restype = wintypes.BOOL
        self._ntdll.NtCreateFile.argtypes = [
            ctypes.POINTER(wintypes.HANDLE),
            wintypes.ULONG,
            ctypes.POINTER(_OBJECT_ATTRIBUTES),
            ctypes.POINTER(_IO_STATUS_BLOCK),
            ctypes.c_void_p,
            wintypes.ULONG,
            wintypes.ULONG,
            wintypes.ULONG,
            wintypes.ULONG,
            ctypes.c_void_p,
            wintypes.ULONG,
        ]
        self._ntdll.NtCreateFile.restype = ctypes.c_long

    def _open_root_handle(self) -> int:
        handle = self._kernel32.CreateFileW(
            str(self.root),
            _DIRECTORY_ACCESS,
            _FILE_SHARE_READ | _FILE_SHARE_WRITE,
            None,
            _OPEN_EXISTING,
            _FILE_FLAG_BACKUP_SEMANTICS
            | _FILE_FLAG_OPEN_REPARSE_POINT,
            None,
        )
        if handle == _INVALID_HANDLE_VALUE:
            raise ControlledFileWriteError(
                "project_root_handle_open_failed"
            )
        try:
            info = self._handle_info(handle)
            if self._handle_identity(info) != self._expected_identity:
                raise ControlledFileWriteError(
                    "project_root_identity_changed"
                )
            return handle
        except Exception:
            self._kernel32.CloseHandle(handle)
            raise

    def _handle_info(self, handle: int) -> _BY_HANDLE_FILE_INFORMATION:
        info = _BY_HANDLE_FILE_INFORMATION()
        if not self._kernel32.GetFileInformationByHandle(
            handle,
            ctypes.byref(info),
        ):
            raise ControlledFileWriteError("file_handle_information_failed")
        return info

    @staticmethod
    def _handle_identity(info: _BY_HANDLE_FILE_INFORMATION) -> tuple[int, int]:
        return (
            int(info.dwVolumeSerialNumber),
            (int(info.nFileIndexHigh) << 32) | int(info.nFileIndexLow),
        )

    def _final_path(self, handle: int) -> Path:
        size = 1024
        buffer = ctypes.create_unicode_buffer(size)
        length = self._kernel32.GetFinalPathNameByHandleW(
            handle,
            buffer,
            size,
            0,
        )
        if length == 0:
            raise ControlledFileWriteError("file_final_path_failed")
        if length >= size:
            buffer = ctypes.create_unicode_buffer(length + 1)
            length = self._kernel32.GetFinalPathNameByHandleW(
                handle,
                buffer,
                length + 1,
                0,
            )
        raw = buffer[:length]
        if raw.startswith("\\\\?\\UNC\\"):
            raise ControlledFileWriteError("unc_handle_not_allowed")
        if raw.startswith("\\\\?\\"):
            raw = raw[4:]
        return Path(raw)

    def _validate_handle(
        self,
        handle: int,
        *,
        directory: bool,
    ) -> _BY_HANDLE_FILE_INFORMATION:
        info = self._handle_info(handle)
        if info.dwFileAttributes & _FILE_ATTRIBUTE_REPARSE_POINT:
            raise ControlledFileWriteError("reparse_point_not_allowed")
        if bool(info.dwFileAttributes & _FILE_ATTRIBUTE_DIRECTORY) != directory:
            raise ControlledFileWriteError("file_type_mismatch")
        final = self._final_path(handle)
        root = os.path.normcase(os.path.normpath(str(self.root)))
        candidate = os.path.normcase(os.path.normpath(str(final)))
        try:
            if os.path.commonpath([root, candidate]) != root:
                raise ControlledFileWriteError("path_outside_project_root")
        except ValueError:
            raise ControlledFileWriteError("path_outside_project_root") from None
        return info

    def _nt_create(
        self,
        parent_handle: int,
        name: str,
        *,
        directory: bool,
        create: bool,
    ) -> int:
        if (
            not name
            or name in {".", ".."}
            or "/" in name
            or "\\" in name
        ):
            raise ControlledFileWriteError("invalid_child_name")
        name_buffer = ctypes.create_unicode_buffer(name)
        unicode_name = _UNICODE_STRING(
            Length=len(name) * ctypes.sizeof(wintypes.WCHAR),
            MaximumLength=(len(name) + 1) * ctypes.sizeof(wintypes.WCHAR),
            Buffer=ctypes.cast(
                name_buffer,
                wintypes.LPWSTR,
            ),
        )
        attributes = _OBJECT_ATTRIBUTES(
            Length=ctypes.sizeof(_OBJECT_ATTRIBUTES),
            RootDirectory=parent_handle,
            ObjectName=ctypes.pointer(unicode_name),
            Attributes=_OBJ_CASE_INSENSITIVE,
        )
        io_status = _IO_STATUS_BLOCK()
        handle = wintypes.HANDLE()
        if directory:
            access = _DIRECTORY_ACCESS
            options = _FILE_DIRECTORY_FILE | _FILE_SYNCHRONOUS_IO_NONALERT
            file_attributes = _FILE_ATTRIBUTE_NORMAL
        else:
            access = (
                _GENERIC_READ
                | _GENERIC_WRITE
                | _DELETE
                | _SYNCHRONIZE
            )
            options = (
                _FILE_NON_DIRECTORY_FILE
                | _FILE_SYNCHRONOUS_IO_NONALERT
            )
            file_attributes = _FILE_ATTRIBUTE_NORMAL
        if not create:
            options |= _FILE_FLAG_OPEN_REPARSE_POINT
        status = self._ntdll.NtCreateFile(
            ctypes.byref(handle),
            access,
            ctypes.byref(attributes),
            ctypes.byref(io_status),
            None,
            file_attributes,
            (
                _FILE_SHARE_READ | _FILE_SHARE_WRITE
                if directory
                else _FILE_SHARE_READ
            ),
            _FILE_CREATE if create else _FILE_OPEN,
            options,
            None,
            0,
        )
        if status < 0:
            if create and status in {
                ctypes.c_long(0xC0000035).value,
                ctypes.c_long(0xC0000034).value,
            }:
                raise ControlledFileWriteError("target_already_exists")
            raise ControlledFileWriteError(
                f"nt_create_file_failed:{status & 0xFFFFFFFF:08x}"
            )
        return int(handle.value)

    def _open_parent(self, parts: list[str]) -> int:
        current = self._root_handle
        opened: list[int] = []
        try:
            for component in parts:
                child = self._nt_create(
                    current,
                    component,
                    directory=True,
                    create=False,
                )
                self._validate_handle(child, directory=True)
                opened.append(child)
                current = child
            # Close only intermediate handles; return a duplicate root/current
            # ownership model by keeping every handle alive in the chain.
            for handle in opened[:-1]:
                self._kernel32.CloseHandle(handle)
            return current
        except Exception:
            for handle in opened:
                self._kernel32.CloseHandle(handle)
            raise

    def create(self, operation: FileOperationSpec) -> CreatedObject:
        self.creation_cleanup_failed = False
        try:
            parts = validate_relative_path(operation.relative_path)
        except ValueError as exc:
            raise ControlledFileWriteError("invalid_relative_path") from exc
        if not parts or operation.overwrite:
            raise ControlledFileWriteError("invalid_operation")
        if operation.operation not in {CREATE_DIRECTORY, CREATE_FILE}:
            raise ControlledFileWriteError("unsupported_operation")
        if operation.operation == CREATE_DIRECTORY:
            parent_parts = parts[:-1]
            name = parts[-1]
            parent = self._open_parent(parent_parts) if parent_parts else self._root_handle
            created = False
            handle = 0
            success = False
            try:
                handle = self._nt_create(
                    parent,
                    name,
                    directory=True,
                    create=True,
                )
                created = True
                info = self._validate_handle(handle, directory=True)
                result = CreatedObject(
                    operation_id=operation.operation_id,
                    ordinal=operation.ordinal,
                    operation=operation.operation,
                    relative_path=operation.relative_path,
                    identity=self._handle_identity(info),
                    size=0,
                    sha256=None,
                )
                success = True
                self._kernel32.CloseHandle(handle)
                handle = 0
                return result
            except Exception:
                if created:
                    raise
                raise
            finally:
                if handle:
                    if not success:
                        disposition = ctypes.c_ubyte(1)
                        if not self._kernel32.SetFileInformationByHandle(
                            handle,
                            _FILE_DISPOSITION_INFO,
                            ctypes.byref(disposition),
                            ctypes.sizeof(disposition),
                        ):
                            self.creation_cleanup_failed = True
                    self._kernel32.CloseHandle(handle)
                if parent != self._root_handle:
                    self._kernel32.CloseHandle(parent)
        if operation.content is None or operation.content_sha256 is None:
            raise ControlledFileWriteError("file_content_missing")
        if hashlib.sha256(operation.content).hexdigest() != operation.content_sha256:
            raise ControlledFileWriteError("file_content_digest_mismatch")
        parent_parts = parts[:-1]
        name = parts[-1]
        parent = self._open_parent(parent_parts) if parent_parts else self._root_handle
        handle = 0
        success = False
        try:
            handle = self._nt_create(
                parent,
                name,
                directory=False,
                create=True,
            )
            self._validate_handle(handle, directory=False)
            written = 0
            while written < len(operation.content):
                chunk = operation.content[written:]
                count = wintypes.DWORD()
                buffer = ctypes.create_string_buffer(chunk)
                if not self._kernel32.WriteFile(
                    handle,
                    buffer,
                    len(chunk),
                    ctypes.byref(count),
                    None,
                ):
                    raise ControlledFileWriteError("file_write_failed")
                if count.value <= 0:
                    raise ControlledFileWriteError("file_write_incomplete")
                written += int(count.value)
            if not self._kernel32.FlushFileBuffers(handle):
                raise ControlledFileWriteError("file_flush_failed")
            info = self._validate_handle(handle, directory=False)
            actual_size = (
                int(info.nFileSizeHigh) << 32
            ) | int(info.nFileSizeLow)
            if (
                actual_size != operation.content_size
                or int(info.nNumberOfLinks) != 1
            ):
                raise ControlledFileWriteError(
                    "created_file_verification_failed"
                )
            result = CreatedObject(
                operation_id=operation.operation_id,
                ordinal=operation.ordinal,
                operation=operation.operation,
                relative_path=operation.relative_path,
                identity=self._handle_identity(info),
                size=actual_size,
                sha256=operation.content_sha256,
            )
            success = True
            return result
        finally:
            if handle:
                if not success:
                    disposition = ctypes.c_ubyte(1)
                    if not self._kernel32.SetFileInformationByHandle(
                        handle,
                        _FILE_DISPOSITION_INFO,
                        ctypes.byref(disposition),
                        ctypes.sizeof(disposition),
                    ):
                        self.creation_cleanup_failed = True
                self._kernel32.CloseHandle(handle)
            if parent != self._root_handle:
                self._kernel32.CloseHandle(parent)

    def inspect_directory(self, operation: FileOperationSpec) -> CreatedObject:
        """Open and verify an existing approved directory without modifying it."""
        if operation.operation != CREATE_DIRECTORY:
            raise ControlledFileWriteError("unsupported_inspection_operation")
        try:
            parts = validate_relative_path(operation.relative_path)
        except ValueError as exc:
            raise ControlledFileWriteError("invalid_relative_path") from exc
        if not parts:
            raise ControlledFileWriteError("invalid_operation")
        parent_parts = parts[:-1]
        name = parts[-1]
        parent = (
            self._open_parent(parent_parts)
            if parent_parts
            else self._root_handle
        )
        handle = 0
        try:
            handle = self._nt_create(
                parent,
                name,
                directory=True,
                create=False,
            )
            info = self._validate_handle(handle, directory=True)
            return CreatedObject(
                operation_id=operation.operation_id,
                ordinal=operation.ordinal,
                operation=operation.operation,
                relative_path=operation.relative_path,
                identity=self._handle_identity(info),
                size=0,
                sha256=None,
            )
        finally:
            if handle:
                self._kernel32.CloseHandle(handle)
            if parent != self._root_handle:
                self._kernel32.CloseHandle(parent)

    def _delete_created(self, created: CreatedObject) -> None:
        path = self.root.joinpath(*created.relative_path.split("/"))
        directory = created.operation == CREATE_DIRECTORY
        access = _DELETE | _FILE_READ_ATTRIBUTES | _SYNCHRONIZE
        flags = (
            _FILE_FLAG_BACKUP_SEMANTICS
            | _FILE_FLAG_OPEN_REPARSE_POINT
            if directory
            else _FILE_FLAG_OPEN_REPARSE_POINT
        )
        handle = self._kernel32.CreateFileW(
            str(path),
            access,
            _FILE_SHARE_READ,
            None,
            _OPEN_EXISTING,
            flags,
            None,
        )
        if handle == _INVALID_HANDLE_VALUE:
            raise ControlledFileWriteError("rollback_open_failed")
        try:
            info = self._validate_handle(handle, directory=directory)
            if self._handle_identity(info) != created.identity:
                raise ControlledFileWriteError("rollback_identity_mismatch")
            if not directory and int(info.nNumberOfLinks) != 1:
                raise ControlledFileWriteError("rollback_hard_link_detected")
            disposition = ctypes.c_ubyte(1)
            if not self._kernel32.SetFileInformationByHandle(
                handle,
                _FILE_DISPOSITION_INFO,
                ctypes.byref(disposition),
                ctypes.sizeof(disposition),
            ):
                raise ControlledFileWriteError(
                    "rollback_delete_failed"
                )
        finally:
            self._kernel32.CloseHandle(handle)

    def rollback(
        self,
        created_objects: list[CreatedObject],
    ) -> RollbackResult:
        removed: list[str] = []
        failed: list[str] = []
        for created in sorted(
            created_objects,
            key=lambda item: item.ordinal,
            reverse=True,
        ):
            try:
                self._delete_created(created)
            except Exception:
                failed.append(created.relative_path)
            else:
                removed.append(created.relative_path)
        if failed:
            return RollbackResult(
                complete=False,
                removed=tuple(removed),
                failed=tuple(failed),
                reason_code="rollback_incomplete",
            )
        return RollbackResult(
            complete=True,
            removed=tuple(removed),
            failed=(),
        )
