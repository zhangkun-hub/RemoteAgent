"""Safe, conversation-scoped workspace preparation and validation."""

from __future__ import annotations

from contextlib import contextmanager
import ctypes
from ctypes import wintypes
import hashlib
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import threading
from uuid import UUID, uuid4

from backend.services.errors import DomainError
from backend.services.workspace_directory_guard import (
    DirectoryGuardError,
    WorkspaceDirectoryLease,
    pin_directory,
)
from backend.settings import Settings

_FILE_ATTRIBUTE_REPARSE_POINT = getattr(
    stat,
    "FILE_ATTRIBUTE_REPARSE_POINT",
    0x400,
)
_GIT_TIMEOUT_SECONDS = 30
_MUTEX_TIMEOUT_MS = 30_000
_WAIT_OBJECT_0 = 0x00000000
_WAIT_ABANDONED = 0x00000080
_PROCESS_LOCKS: dict[str, threading.Lock] = {}
_PROCESS_LOCKS_GUARD = threading.Lock()
_MARKER_DIRECTORY = ".remoteagent-workspace-markers"
_MARKER_VERSION = 1
_MARKER_MAX_BYTES = 4096
_GIT_ENV_KEYS = {
    "APPDATA",
    "COMSPEC",
    "HOMEDRIVE",
    "HOMEPATH",
    "LOCALAPPDATA",
    "PATH",
    "PATHEXT",
    "PROGRAMDATA",
    "PROGRAMFILES",
    "PROGRAMFILES(X86)",
    "SYSTEMDRIVE",
    "SYSTEMROOT",
    "TEMP",
    "TMP",
    "USERPROFILE",
    "WINDIR",
}


def _workspace_unavailable() -> DomainError:
    return DomainError(503, "workspace_unavailable")


def _is_reparse_info(info: os.stat_result) -> bool:
    if os.name == "nt":
        return bool(
            getattr(info, "st_file_attributes", 0)
            & _FILE_ATTRIBUTE_REPARSE_POINT
        )
    return stat.S_ISLNK(info.st_mode)


def _same_path(left: Path, right: Path) -> bool:
    return os.path.normcase(os.path.normpath(str(left))) == os.path.normcase(
        os.path.normpath(str(right))
    )


def _within(path: Path, root: Path) -> bool:
    try:
        return os.path.commonpath(
            [
                os.path.normcase(os.path.normpath(str(path))),
                os.path.normcase(os.path.normpath(str(root))),
            ]
        ) == os.path.normcase(os.path.normpath(str(root)))
    except ValueError:
        return False


def _assert_no_reparse_components(path: Path) -> None:
    """Inspect the unresolved absolute path before any resolve operation."""
    absolute = os.path.abspath(str(path))
    if os.name == "nt":
        drive, tail = os.path.splitdrive(absolute)
        if not drive or drive.startswith(("\\\\", "//")):
            raise _workspace_unavailable()
        current = Path(drive + os.sep)
        parts = [part for part in tail.replace("/", "\\").split("\\") if part]
    else:
        current = Path(os.path.sep)
        parts = [part for part in absolute.split(os.path.sep) if part]
    try:
        root_info = os.lstat(current)
    except OSError as exc:
        raise _workspace_unavailable() from exc
    if _is_reparse_info(root_info):
        raise _workspace_unavailable()
    for part in parts:
        current = current / part
        try:
            info = os.lstat(current)
        except FileNotFoundError:
            break
        except OSError as exc:
            raise _workspace_unavailable() from exc
        if _is_reparse_info(info):
            raise _workspace_unavailable()


def _thread_lock(key: str) -> threading.Lock:
    with _PROCESS_LOCKS_GUARD:
        return _PROCESS_LOCKS.setdefault(key, threading.Lock())


@contextmanager
def _workspace_mutex(root: Path, conversation_id: UUID):
    key = f"{os.path.normcase(str(root))}|{conversation_id}"
    process_lock = _thread_lock(key)
    with process_lock:
        if os.name != "nt":
            yield
            return
        name = "Local\\RemoteAgentWorkspace-" + hashlib.sha256(
            key.encode("utf-8")
        ).hexdigest()[:48]
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.CreateMutexW.argtypes = [
            wintypes.LPVOID,
            wintypes.BOOL,
            wintypes.LPCWSTR,
        ]
        kernel32.CreateMutexW.restype = wintypes.HANDLE
        kernel32.WaitForSingleObject.argtypes = [
            wintypes.HANDLE,
            wintypes.DWORD,
        ]
        kernel32.WaitForSingleObject.restype = wintypes.DWORD
        kernel32.ReleaseMutex.argtypes = [wintypes.HANDLE]
        kernel32.ReleaseMutex.restype = wintypes.BOOL
        kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
        kernel32.CloseHandle.restype = wintypes.BOOL
        handle = kernel32.CreateMutexW(None, False, name)
        if not handle:
            raise _workspace_unavailable()
        try:
            result = kernel32.WaitForSingleObject(
                handle,
                _MUTEX_TIMEOUT_MS,
            )
            if result not in {_WAIT_OBJECT_0, _WAIT_ABANDONED}:
                raise _workspace_unavailable()
            try:
                yield
            finally:
                kernel32.ReleaseMutex(handle)
        finally:
            kernel32.CloseHandle(handle)


class ConversationWorkspaceService:
    """Create and validate managed workspaces without touching user projects."""

    def __init__(self, settings: Settings):
        self.settings = settings
        self.remote_agent_root = Path(__file__).resolve().parents[2]

    @staticmethod
    def _conversation_id(conversation_id: UUID | str) -> UUID:
        if isinstance(conversation_id, UUID):
            return conversation_id
        try:
            return UUID(str(conversation_id))
        except (TypeError, ValueError) as exc:
            raise DomainError(422, "Invalid conversation id") from exc

    def _resolve_root(self, *, create: bool) -> Path:
        raw = (self.settings.conversation_workspace_root or "").strip()
        if not raw:
            raise _workspace_unavailable()
        candidate = Path(raw)
        if not candidate.is_absolute():
            raise _workspace_unavailable()
        absolute = Path(os.path.abspath(str(candidate)))
        _assert_no_reparse_components(absolute)
        application_root = self.remote_agent_root.resolve(strict=True)
        if _within(absolute, application_root) or _within(
            application_root,
            absolute,
        ):
            raise _workspace_unavailable()

        if not absolute.exists():
            if not create:
                raise _workspace_unavailable()
            try:
                absolute.mkdir(parents=True, exist_ok=True)
            except OSError as exc:
                raise _workspace_unavailable() from exc
        try:
            with pin_directory(absolute, expected=absolute) as pinned:
                root = pinned.path
                if _within(root, application_root) or _within(
                    application_root,
                    root,
                ):
                    raise _workspace_unavailable()
                return root
        except DirectoryGuardError as exc:
            raise _workspace_unavailable() from exc

    def _target(self, root: Path, conversation_id: UUID) -> Path:
        target = Path(os.path.abspath(str(root / str(conversation_id))))
        if _same_path(target, root) or not _within(target, root):
            raise _workspace_unavailable()
        return target

    @staticmethod
    def _git_environment() -> dict[str, str]:
        environment = {
            key: value
            for key, value in os.environ.items()
            if key.upper() in _GIT_ENV_KEYS
        }
        environment["GIT_CONFIG_NOSYSTEM"] = "1"
        environment["GIT_CONFIG_GLOBAL"] = (
            "NUL" if os.name == "nt" else os.devnull
        )
        environment["GIT_TERMINAL_PROMPT"] = "0"
        environment["GIT_OPTIONAL_LOCKS"] = "0"
        return environment

    def _git(
        self,
        target: Path,
        *args: str,
        lease: WorkspaceDirectoryLease,
    ) -> subprocess.CompletedProcess[bytes]:
        environment = self._git_environment()
        executable = shutil.which("git", path=environment.get("PATH"))
        if executable is None:
            raise _workspace_unavailable()
        hooks_disabled = "NUL" if os.name == "nt" else os.devnull
        try:
            lease.assert_current()
            completed = subprocess.run(
                [
                    executable,
                    "--no-optional-locks",
                    "-c",
                    "core.fsmonitor=false",
                    "-c",
                    f"core.hooksPath={hooks_disabled}",
                    "-c",
                    "protocol.allow=never",
                    *args,
                ],
                cwd=str(target),
                env=environment,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=_GIT_TIMEOUT_SECONDS,
                check=False,
                shell=False,
            )
            lease.assert_current()
            return completed
        except (DirectoryGuardError, OSError, subprocess.SubprocessError) as exc:
            raise _workspace_unavailable() from exc

    def _assert_git_workspace(
        self,
        target: Path,
        *,
        require_empty: bool,
        lease: WorkspaceDirectoryLease,
    ) -> None:
        git_dir = target / ".git"
        lease.assert_current()
        try:
            info = os.lstat(git_dir)
        except OSError as exc:
            raise _workspace_unavailable() from exc
        if _is_reparse_info(info) or not stat.S_ISDIR(info.st_mode):
            raise _workspace_unavailable()
        inside = self._git(
            target,
            "rev-parse",
            "--is-inside-work-tree",
            lease=lease,
        )
        if inside.returncode != 0 or inside.stdout.strip().lower() != b"true":
            raise _workspace_unavailable()
        top = self._git(
            target,
            "rev-parse",
            "--show-toplevel",
            lease=lease,
        )
        if top.returncode != 0:
            raise _workspace_unavailable()
        try:
            reported_top = Path(
                top.stdout.decode("utf-8", errors="strict").strip()
            ).resolve(strict=True)
        except (OSError, RuntimeError, UnicodeError) as exc:
            raise _workspace_unavailable() from exc
        if not _same_path(reported_top, target):
            raise _workspace_unavailable()
        if require_empty:
            if any(item.name != ".git" for item in target.iterdir()):
                raise _workspace_unavailable()
            status = self._git(
                target,
                "status",
                "--porcelain=v1",
                "--untracked-files=all",
                lease=lease,
            )
            if status.returncode != 0 or status.stdout:
                raise _workspace_unavailable()
            history = self._git(
                target,
                "rev-list",
                "--all",
                "--max-count=1",
                lease=lease,
            )
            if history.returncode != 0 or history.stdout.strip():
                raise _workspace_unavailable()

    def _open_marker_lease(
        self,
        root_lease: WorkspaceDirectoryLease,
        *,
        create: bool,
    ) -> WorkspaceDirectoryLease:
        marker_path = root_lease.root_path / _MARKER_DIRECTORY
        _assert_no_reparse_components(marker_path)
        if not os.path.lexists(marker_path):
            if not create:
                raise _workspace_unavailable()
            try:
                marker_path.mkdir()
            except OSError as exc:
                raise _workspace_unavailable() from exc
        try:
            marker_lease = WorkspaceDirectoryLease(
                root_lease.root_path,
                marker_path,
            )
            marker_lease.open_target()
            return marker_lease
        except DirectoryGuardError as exc:
            raise _workspace_unavailable() from exc

    @staticmethod
    def _marker_file(
        marker_lease: WorkspaceDirectoryLease,
        conversation_id: UUID,
    ) -> Path:
        return marker_lease.target_path / f"{conversation_id}.json"

    def _read_marker(
        self,
        marker_lease: WorkspaceDirectoryLease,
        conversation_id: UUID,
        canonical_workspace: Path,
        workspace_identity: tuple[int, ...],
    ) -> None:
        marker_file = self._marker_file(
            marker_lease,
            conversation_id,
        )
        _assert_no_reparse_components(marker_file)
        try:
            info = os.lstat(marker_file)
        except OSError as exc:
            raise _workspace_unavailable() from exc
        if (
            _is_reparse_info(info)
            or not stat.S_ISREG(info.st_mode)
            or info.st_size > _MARKER_MAX_BYTES
        ):
            raise _workspace_unavailable()
        try:
            fd = os.open(
                marker_file,
                os.O_RDONLY | getattr(os, "O_BINARY", 0),
            )
            try:
                raw = os.read(fd, _MARKER_MAX_BYTES + 1)
            finally:
                os.close(fd)
            if len(raw) > _MARKER_MAX_BYTES:
                raise _workspace_unavailable()
            payload = json.loads(raw.decode("utf-8"))
        except DomainError:
            raise
        except (OSError, UnicodeError, json.JSONDecodeError) as exc:
            raise _workspace_unavailable() from exc
        if not isinstance(payload, dict) or set(payload) != {
            "version",
            "conversation_id",
            "workspace_root",
            "directory_identity",
        }:
            raise _workspace_unavailable()
        if type(payload["version"]) is not int or payload["version"] != _MARKER_VERSION:
            raise _workspace_unavailable()
        try:
            marker_conversation_id = UUID(str(payload["conversation_id"]))
        except (TypeError, ValueError) as exc:
            raise _workspace_unavailable() from exc
        workspace_value = payload["workspace_root"]
        identity_value = payload["directory_identity"]
        if (
            marker_conversation_id != conversation_id
            or not isinstance(workspace_value, str)
            or not workspace_value
            or not isinstance(identity_value, list)
            or len(identity_value) != len(workspace_identity)
            or any(type(item) is not int for item in identity_value)
            or tuple(identity_value) != workspace_identity
        ):
            raise _workspace_unavailable()
        marker_workspace = Path(workspace_value)
        if (
            not marker_workspace.is_absolute()
            or not _same_path(marker_workspace, canonical_workspace)
        ):
            raise _workspace_unavailable()

    def _create_marker(
        self,
        marker_lease: WorkspaceDirectoryLease,
        conversation_id: UUID,
        canonical_workspace: Path,
        workspace_identity: tuple[int, ...],
    ) -> None:
        marker_file = self._marker_file(
            marker_lease,
            conversation_id,
        )
        if os.path.lexists(marker_file):
            raise _workspace_unavailable()
        payload = {
            "version": _MARKER_VERSION,
            "conversation_id": str(conversation_id),
            "workspace_root": str(canonical_workspace),
            "directory_identity": list(workspace_identity),
        }
        encoded = json.dumps(
            payload,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        temporary = (
            marker_lease.target_path
            / f".{conversation_id}.{uuid4().hex}.tmp"
        )
        flags = (
            os.O_WRONLY
            | os.O_CREAT
            | os.O_EXCL
            | getattr(os, "O_BINARY", 0)
        )
        try:
            fd = os.open(temporary, flags, 0o600)
            try:
                offset = 0
                while offset < len(encoded):
                    offset += os.write(fd, encoded[offset:])
                os.fsync(fd)
            finally:
                os.close(fd)
            os.link(temporary, marker_file)
            os.unlink(temporary)
        except OSError as exc:
            raise _workspace_unavailable() from exc

    def ensure_workspace(self, conversation_id: UUID | str) -> Path:
        """Idempotently create or safely reuse an empty managed Git workspace."""
        parsed_id = self._conversation_id(conversation_id)
        root = self._resolve_root(create=True)
        target = self._target(root, parsed_id)
        with _workspace_mutex(root, parsed_id):
            try:
                lease = WorkspaceDirectoryLease(root, target)
            except DirectoryGuardError as exc:
                raise _workspace_unavailable() from exc
            try:
                try:
                    os.lstat(target)
                    exists = True
                except FileNotFoundError:
                    exists = False
                except OSError as exc:
                    raise _workspace_unavailable() from exc
                if not exists:
                    try:
                        target.mkdir()
                    except OSError as exc:
                        raise _workspace_unavailable() from exc
                try:
                    lease.open_target()
                except DirectoryGuardError as exc:
                    raise _workspace_unavailable() from exc
                canonical = lease.target_path
                marker_lease = self._open_marker_lease(
                    lease,
                    create=not exists,
                )
                try:
                    marker_file = self._marker_file(
                        marker_lease,
                        parsed_id,
                    )
                    if exists:
                        self._read_marker(
                            marker_lease,
                            parsed_id,
                            canonical,
                            lease.target_identity,
                        )
                        self._assert_git_workspace(
                            canonical,
                            require_empty=True,
                            lease=lease,
                        )
                    else:
                        if os.path.lexists(marker_file):
                            raise _workspace_unavailable()
                        initialized = self._git(
                            canonical,
                            "init",
                            "--quiet",
                            "--template=",
                            lease=lease,
                        )
                        if initialized.returncode != 0:
                            raise _workspace_unavailable()
                        self._assert_git_workspace(
                            canonical,
                            require_empty=True,
                            lease=lease,
                        )
                        self._create_marker(
                            marker_lease,
                            parsed_id,
                            canonical,
                            lease.target_identity,
                        )
                finally:
                    marker_lease.close()
                try:
                    lease.assert_current()
                except DirectoryGuardError as exc:
                    raise _workspace_unavailable()
                return canonical
            finally:
                lease.close()

    def acquire_existing_workspace(
        self,
        workspace_root: str | Path,
        conversation_id: UUID | str,
    ) -> WorkspaceDirectoryLease:
        """Return a pinned, marker-verified workspace for a critical section."""
        parsed_id = self._conversation_id(conversation_id)
        raw = Path(workspace_root)
        if not raw.is_absolute():
            raise _workspace_unavailable()
        absolute = Path(os.path.abspath(str(raw)))
        _assert_no_reparse_components(absolute)
        root = self._resolve_root(create=False)
        expected = self._target(root, parsed_id)
        if not _same_path(absolute, expected):
            raise _workspace_unavailable()
        try:
            lease = WorkspaceDirectoryLease(root, expected)
            lease.open_target()
        except DirectoryGuardError as exc:
            raise _workspace_unavailable() from exc
        try:
            canonical = lease.target_path
            marker_lease = self._open_marker_lease(
                lease,
                create=False,
            )
            try:
                self._read_marker(
                    marker_lease,
                    parsed_id,
                    canonical,
                    lease.target_identity,
                )
            finally:
                marker_lease.close()
            self._assert_git_workspace(
                canonical,
                require_empty=False,
                lease=lease,
            )
            lease.assert_current()
            return lease
        except (DirectoryGuardError, DomainError) as exc:
            lease.close()
            if isinstance(exc, DomainError):
                raise
            raise _workspace_unavailable() from exc
        except Exception:
            lease.close()
            raise

    def validate_existing_workspace(
        self,
        workspace_root: str | Path,
        conversation_id: UUID | str,
    ) -> Path:
        """Validate a persisted workspace without creating or repairing it."""
        lease = self.acquire_existing_workspace(
            workspace_root,
            conversation_id,
        )
        try:
            return lease.target_path
        finally:
            lease.close()
