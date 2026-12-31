"""Bounded net file-state change verification for managed Projects."""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
import os
from pathlib import Path
import stat
import time

from backend.services.workspace_directory_guard import (
    DirectoryGuardError,
    pin_directory,
)


MAX_RECORDS = 10_000
MAX_TOTAL_BYTES = 1024 * 1024 * 1024
MAX_FILE_BYTES = 64 * 1024 * 1024
MAX_SCAN_SECONDS = 120.0
_FILE_ATTRIBUTE_REPARSE_POINT = getattr(
    stat,
    "FILE_ATTRIBUTE_REPARSE_POINT",
    0x400,
)


@dataclass(frozen=True, slots=True)
class FileState:
    relative_path: str
    file_type: str
    size: int
    sha256: str | None


@dataclass(frozen=True, slots=True)
class ProjectSnapshot:
    status: str
    files: dict[str, FileState]
    reason_code: str | None = None
    record_count: int = 0
    total_bytes: int = 0
    root_identity: tuple[int, ...] = ()

    @property
    def complete(self) -> bool:
        return self.status == "complete"


@dataclass(frozen=True, slots=True)
class ProjectChangeReport:
    status: str
    added: tuple[str, ...] = ()
    modified: tuple[str, ...] = ()
    deleted: tuple[str, ...] = ()
    reason_code: str | None = None
    record_count: int = 0
    total_bytes: int = 0

    @property
    def complete(self) -> bool:
        return self.status == "complete"

    @property
    def changed_count(self) -> int:
        return len(self.added) + len(self.modified) + len(self.deleted)

    def metadata(self) -> dict[str, object]:
        return {
            "status": self.status,
            "reason_code": self.reason_code,
            "record_count": self.record_count,
            "total_bytes": self.total_bytes,
            "added": list(self.added),
            "modified": list(self.modified),
            "deleted": list(self.deleted),
        }


def _is_reparse(info: os.stat_result) -> bool:
    if os.name == "nt":
        return bool(
            getattr(info, "st_file_attributes", 0)
            & _FILE_ATTRIBUTE_REPARSE_POINT
        )
    return stat.S_ISLNK(info.st_mode)


def _hash_file(
    path: Path,
    *,
    deadline: float,
    max_bytes: int,
) -> tuple[int, str, tuple[int, int, int, int]]:
    before = os.lstat(path)
    if _is_reparse(before) or not stat.S_ISREG(before.st_mode):
        raise ValueError("special_file")
    if before.st_nlink > 1:
        raise ValueError("hard_link")
    if before.st_size > max_bytes:
        raise OverflowError("single_file_limit")
    digest = hashlib.sha256()
    total = 0
    with path.open("rb") as handle:
        while True:
            if time.monotonic() >= deadline:
                raise TimeoutError("scan_time_limit")
            chunk = handle.read(1024 * 1024)
            if not chunk:
                break
            total += len(chunk)
            if total > max_bytes:
                raise OverflowError("single_file_limit")
            digest.update(chunk)
        opened = os.fstat(handle.fileno())
    after = os.lstat(path)
    identity_before = (
        int(before.st_dev),
        int(before.st_ino),
        int(before.st_size),
        int(before.st_mtime_ns),
    )
    identity_after = (
        int(after.st_dev),
        int(after.st_ino),
        int(after.st_size),
        int(after.st_mtime_ns),
    )
    identity_open = (
        int(opened.st_dev),
        int(opened.st_ino),
        int(opened.st_size),
        int(opened.st_mtime_ns),
    )
    if identity_before != identity_open or identity_after != identity_open:
        raise RuntimeError("file_changed_during_scan")
    return total, digest.hexdigest(), identity_after


def capture_project_snapshot(
    root_path: str | Path,
    *,
    max_records: int = MAX_RECORDS,
    max_total_bytes: int = MAX_TOTAL_BYTES,
    max_file_bytes: int = MAX_FILE_BYTES,
    max_seconds: float = MAX_SCAN_SECONDS,
) -> ProjectSnapshot:
    root = Path(root_path)
    started = time.monotonic()
    deadline = started + max_seconds
    files: dict[str, FileState] = {}
    seen_identities: set[tuple[int, int]] = set()
    total_bytes = 0
    record_count = 0
    try:
        with pin_directory(root, expected=root) as pinned:
            canonical = pinned.path
            root_identity = tuple(pinned.identity)
            stack: list[Path] = [canonical]
            while stack:
                directory = stack.pop()
                with os.scandir(directory) as entries:
                    for entry in entries:
                        if time.monotonic() >= deadline:
                            raise TimeoutError("scan_time_limit")
                        record_count += 1
                        if record_count > max_records:
                            raise OverflowError("record_limit")
                        path = Path(entry.path)
                        info = os.lstat(path)
                        if _is_reparse(info):
                            raise ValueError("reparse_point")
                        relative = path.relative_to(canonical).as_posix()
                        if stat.S_ISDIR(info.st_mode):
                            stack.append(path)
                            continue
                        if not stat.S_ISREG(info.st_mode):
                            raise ValueError("special_file")
                        if info.st_nlink > 1:
                            raise ValueError("hard_link")
                        if info.st_size > max_file_bytes:
                            raise OverflowError("single_file_limit")
                        if total_bytes + info.st_size > max_total_bytes:
                            raise OverflowError("total_size_limit")
                        identity = (int(info.st_dev), int(info.st_ino))
                        if identity[1] and identity in seen_identities:
                            raise ValueError("duplicate_file_identity")
                        seen_identities.add(identity)
                        size, digest, _ = _hash_file(
                            path,
                            deadline=deadline,
                            max_bytes=max_file_bytes,
                        )
                        if size > max_file_bytes:
                            raise OverflowError("single_file_limit")
                        total_bytes += size
                        if total_bytes > max_total_bytes:
                            raise OverflowError("total_size_limit")
                        files[relative] = FileState(
                            relative_path=relative,
                            file_type="file",
                            size=size,
                            sha256=digest,
                        )
    except (OSError, TimeoutError, OverflowError, ValueError, RuntimeError, DirectoryGuardError) as exc:
        reason = str(exc) or "scan_failed"
        if isinstance(exc, TimeoutError):
            reason = "scan_time_limit"
        elif isinstance(exc, OverflowError):
            reason = str(exc)
        elif isinstance(exc, OSError):
            reason = "filesystem_error"
        return ProjectSnapshot(
            status="incomplete",
            files={},
            reason_code=reason[:100],
            record_count=record_count,
            total_bytes=total_bytes,
            root_identity=(),
        )
    return ProjectSnapshot(
        status="complete",
        files=files,
        record_count=record_count,
        total_bytes=total_bytes,
        root_identity=root_identity,
    )


def compare_project_snapshots(
    before: ProjectSnapshot,
    after: ProjectSnapshot,
) -> ProjectChangeReport:
    if not before.complete or not after.complete:
        return ProjectChangeReport(
            status="incomplete",
            reason_code=(
                before.reason_code
                or after.reason_code
                or "snapshot_incomplete"
            ),
            record_count=max(before.record_count, after.record_count),
            total_bytes=max(before.total_bytes, after.total_bytes),
        )
    if before.root_identity != after.root_identity:
        return ProjectChangeReport(
            status="incomplete",
            reason_code="project_root_identity_changed",
            record_count=max(before.record_count, after.record_count),
            total_bytes=max(before.total_bytes, after.total_bytes),
        )
    before_map = before.files
    after_map = after.files
    added = tuple(sorted(after_map.keys() - before_map.keys()))
    deleted = tuple(sorted(before_map.keys() - after_map.keys()))
    modified = tuple(
        sorted(
            path
            for path in before_map.keys() & after_map.keys()
            if (
                before_map[path].size != after_map[path].size
                or before_map[path].sha256 != after_map[path].sha256
            )
        )
    )
    return ProjectChangeReport(
        status="complete",
        added=added,
        modified=modified,
        deleted=deleted,
        record_count=max(before.record_count, after.record_count),
        total_bytes=max(before.total_bytes, after.total_bytes),
    )


__all__ = [
    "FileState",
    "MAX_FILE_BYTES",
    "MAX_RECORDS",
    "MAX_SCAN_SECONDS",
    "MAX_TOTAL_BYTES",
    "ProjectChangeReport",
    "ProjectSnapshot",
    "capture_project_snapshot",
    "compare_project_snapshots",
]
