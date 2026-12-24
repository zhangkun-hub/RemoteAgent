"""Narrow, fixed-template remote file operations for HPC tasks."""

from __future__ import annotations

from dataclasses import dataclass
from hashlib import sha256
import os
from pathlib import Path
import posixpath
import re
from typing import Literal
from uuid import UUID, uuid4

from backend.hpc.dmrg_spec import (
    DmrgRunPaths,
    build_dmrg_run_paths,
)
from backend.hpc.ssh_transport import (
    SshCommandResult,
    SshTransportError,
    validate_remote_path,
)


MAX_LOG_TAIL_BYTES = 256 * 1024
_SHA256_PATTERN = re.compile(r"^[0-9a-f]{64}$")
_JSON_FILENAME_PATTERN = re.compile(
    r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,199}\.json$"
)
_MPS_FILENAME_PATTERN = re.compile(r"^mps_ten[0-9]{1,8}\.qlten$")
_UUID_TEXT_PATTERN = re.compile(
    r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-"
    r"[0-9a-f]{4}-[0-9a-f]{12}$"
)
_SAFE_FILENAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,255}$")
_CONTROL_CHARS = re.compile(r"[\x00-\x1f\x7f]")
_STAT_FORMAT = "%F|%s"
_FIND_FORMAT = "%y|%f|%s\\n"

_UPLOAD_ARTIFACTS: dict[str, tuple[str, str]] = {
    "params.json": ("inputs/params.json", "inputs"),
    "spec.json": ("inputs/spec.json", "inputs"),
    "run.sbatch": ("run.sbatch", "."),
}
_KNOWN_MANIFEST_FILES: tuple[tuple[str, str], ...] = (
    ("inputs/params.json", "config"),
    ("inputs/spec.json", "config"),
    ("run.sbatch", "script"),
    ("logs/run.log", "log"),
    ("logs/stdout.log", "log"),
    ("logs/stderr.log", "log"),
)
_LOG_STREAMS: dict[str, str] = {
    "run": "logs/run.log",
    "stdout": "logs/stdout.log",
    "stderr": "logs/stderr.log",
}

UploadArtifactName = Literal[
    "params.json",
    "spec.json",
    "run.sbatch",
]
LogStreamName = Literal["run", "stdout", "stderr"]


class RemoteFileError(RuntimeError):
    """Fail-closed remote file operation error with a stable code."""

    def __init__(self, code: str, detail: str | None = None) -> None:
        self.code = code
        self.detail = detail
        super().__init__(code)


@dataclass(frozen=True)
class _RemoteStat:
    kind: Literal["file", "directory", "other"]
    size_bytes: int
    raw_type: str


@dataclass(frozen=True)
class _RemoteEntry:
    type_code: str
    name: str
    size_bytes: int


@dataclass(frozen=True)
class RemoteFileStat:
    relative_path: str
    kind: Literal["file", "directory", "other"]
    size_bytes: int


@dataclass(frozen=True)
class StagedRemoteArtifact:
    task_id: UUID
    artifact_name: UploadArtifactName
    final_relative_path: str
    staged_relative_path: str | None
    sha256: str
    size_bytes: int
    already_published: bool
    recovered: bool
    local_staging_path: str | None


@dataclass(frozen=True)
class RemoteFileRecord:
    task_id: UUID
    artifact_name: str
    relative_path: str
    sha256: str | None
    size_bytes: int
    already_published: bool


@dataclass(frozen=True)
class LogTail:
    task_id: UUID
    stream: LogStreamName
    relative_path: str
    text: str
    bytes_returned: int
    source_size_bytes: int
    truncated: bool


@dataclass(frozen=True)
class RemoteArtifact:
    artifact_id: str
    kind: str
    relative_path: str
    size_bytes: int
    sha256: str | None
    downloadable: bool


@dataclass(frozen=True)
class RemoteArtifactManifest:
    task_id: UUID
    artifacts: tuple[RemoteArtifact, ...]
    total_size_bytes: int


@dataclass(frozen=True)
class LocalDownload:
    task_id: UUID
    download_id: UUID
    artifact_id: str
    relative_path: str
    local_path: str
    size_bytes: int
    sha256: str


class RemoteFileClient:
    """Only exposes fixed file operations under a Task-derived remote path."""

    def __init__(
        self,
        transport,
        *,
        remote_root: str,
        local_root: str | Path,
        max_manifest_files: int = 10_000,
        max_manifest_file_bytes: int = 1024 * 1024 * 1024,
        max_manifest_total_bytes: int = 16 * 1024 * 1024 * 1024,
        max_upload_bytes: int = 1024 * 1024,
        max_log_tail_bytes: int = MAX_LOG_TAIL_BYTES,
        max_download_file_bytes: int = 5 * 1024 * 1024,
    ) -> None:
        self.transport = transport
        self.remote_root = _normalize_remote_root(remote_root)
        transport_root = getattr(
            transport,
            "allowed_remote_root",
            None,
        )
        if (
            transport_root is not None
            and _normalize_remote_root(transport_root)
            != self.remote_root
        ):
            raise RemoteFileError("remote_root_transport_mismatch")

        local = Path(local_root)
        if not local.is_absolute():
            raise RemoteFileError("local_root_invalid")
        self.local_root = local

        self.max_manifest_files = _bounded_int(
            max_manifest_files,
            "max_manifest_files",
            maximum=100_000,
        )
        self.max_manifest_file_bytes = _bounded_int(
            max_manifest_file_bytes,
            "max_manifest_file_bytes",
            maximum=16 * 1024 * 1024 * 1024,
        )
        self.max_manifest_total_bytes = _bounded_int(
            max_manifest_total_bytes,
            "max_manifest_total_bytes",
            maximum=1024 * 1024 * 1024 * 1024,
        )
        self.max_upload_bytes = _bounded_int(
            max_upload_bytes,
            "max_upload_bytes",
            maximum=16 * 1024 * 1024,
        )
        self.max_log_tail_bytes = _bounded_int(
            max_log_tail_bytes,
            "max_log_tail_bytes",
            maximum=MAX_LOG_TAIL_BYTES,
        )
        self.max_download_file_bytes = _bounded_int(
            max_download_file_bytes,
            "max_download_file_bytes",
            maximum=1024 * 1024 * 1024,
        )

    def create_task_workspace(self, task_id: UUID) -> DmrgRunPaths:
        paths = self._task_paths(task_id)
        root_stat = self._stat_remote(self.remote_root)
        if root_stat is None:
            raise RemoteFileError("remote_parent_missing")
        if root_stat.kind != "directory":
            raise RemoteFileError("remote_parent_not_directory")
        parent = posixpath.dirname(paths.run_dir)
        parent_stat = self._stat_remote(parent)
        if parent_stat is None:
            raise RemoteFileError("remote_parent_missing")
        if parent_stat.kind != "directory":
            raise RemoteFileError("remote_parent_not_directory")

        if self._stat_remote(paths.run_dir) is not None:
            raise RemoteFileError("remote_workspace_exists")
        result = self._run_checked_or_none(
            "mkdir",
            ("-m", "700", paths.run_dir),
        )
        if result.exit_code != 0:
            raise RemoteFileError("remote_workspace_exists")

        for directory in (
            posixpath.dirname(paths.params_path),
            paths.workdir,
            posixpath.dirname(paths.run_log_path),
        ):
            result = self._run_checked_or_none(
                "mkdir",
                ("-m", "700", directory),
            )
            if result.exit_code != 0:
                raise RemoteFileError(
                    "remote_workspace_create_failed"
                )
        self._require_workspace(paths)
        return paths

    def ensure_task_workspace(self, task_id: UUID) -> DmrgRunPaths:
        """Resume a staging workspace without overwriting existing files."""
        paths = self._task_paths(task_id)
        root_stat = self._stat_remote(self.remote_root)
        if root_stat is None:
            raise RemoteFileError("remote_parent_missing")
        if root_stat.kind != "directory":
            raise RemoteFileError("remote_parent_not_directory")
        parent = posixpath.dirname(paths.run_dir)
        parent_stat = self._stat_remote(parent)
        if parent_stat is None:
            raise RemoteFileError("remote_parent_missing")
        if parent_stat.kind != "directory":
            raise RemoteFileError("remote_parent_not_directory")

        run_stat = self._stat_remote(paths.run_dir)
        if run_stat is None:
            result = self._run_checked_or_none(
                "mkdir",
                ("-m", "700", paths.run_dir),
            )
            if result.exit_code != 0:
                raise RemoteFileError(
                    "remote_workspace_create_failed"
                )
        elif run_stat.kind != "directory":
            raise RemoteFileError("remote_file_not_regular")

        for directory in (
            posixpath.dirname(paths.params_path),
            paths.workdir,
            posixpath.dirname(paths.run_log_path),
        ):
            stat = self._stat_remote(directory)
            if stat is None:
                result = self._run_checked_or_none(
                    "mkdir",
                    ("-m", "700", directory),
                )
                if result.exit_code != 0:
                    raise RemoteFileError(
                        "remote_workspace_create_failed"
                    )
            elif stat.kind != "directory":
                raise RemoteFileError("remote_file_not_regular")
        self._require_workspace(paths)
        return paths

    def upload_artifact(
        self,
        task_id: UUID,
        artifact_name: UploadArtifactName,
        content: bytes,
        *,
        expected_sha256: str | None = None,
    ) -> StagedRemoteArtifact:
        paths = self._task_paths(task_id)
        self._require_workspace(paths)
        if artifact_name not in _UPLOAD_ARTIFACTS:
            raise RemoteFileError("remote_artifact_kind_invalid")
        if not isinstance(content, bytes):
            raise RemoteFileError("remote_upload_content_invalid")
        if not content or len(content) > self.max_upload_bytes:
            raise RemoteFileError("remote_upload_too_large")

        digest = sha256(content).hexdigest()
        if expected_sha256 is not None:
            self._require_sha256(expected_sha256)
            if expected_sha256 != digest:
                raise RemoteFileError("remote_sha256_mismatch")

        final_rel = _UPLOAD_ARTIFACTS[artifact_name][0]
        final_abs = self._resolve_task_relative(paths, final_rel)
        parent_abs = posixpath.dirname(final_abs)
        existing = self._stat_remote(final_abs)
        if existing is not None:
            if existing.kind != "file":
                raise RemoteFileError("remote_artifact_exists")
            if (
                existing.size_bytes == len(content)
                and self._sha256_remote(final_abs) == digest
            ):
                return StagedRemoteArtifact(
                    task_id=task_id,
                    artifact_name=artifact_name,
                    final_relative_path=final_rel,
                    staged_relative_path=None,
                    sha256=digest,
                    size_bytes=len(content),
                    already_published=True,
                    recovered=False,
                    local_staging_path=None,
                )
            raise RemoteFileError("remote_artifact_exists")

        prefix = f".incoming-{artifact_name}-"
        partials = self._existing_partials(parent_abs, prefix)
        if len(partials) > 1:
            raise RemoteFileError(
                "remote_partial_upload_ambiguous"
            )
        if len(partials) == 1:
            staged_name = partials[0].name
            if not self._valid_staged_name(
                artifact_name,
                staged_name,
            ):
                raise RemoteFileError(
                    "remote_staging_name_invalid"
                )
            staged_rel = posixpath.join(
                posixpath.dirname(final_rel),
                staged_name,
            )
            if staged_rel.startswith("./"):
                staged_rel = staged_rel[2:]
            staged_abs = self._resolve_task_relative(
                paths,
                staged_rel,
            )
            staged_stat = self._require_regular_file(staged_abs)
            staged_sha = self._sha256_remote(staged_abs)
            if (
                staged_stat.size_bytes == len(content)
                and staged_sha == digest
            ):
                expected_local = (
                    self.local_root
                    / ".staging"
                    / str(task_id)
                    / f"{staged_name}.part"
                )
                local_staging_path = (
                    str(expected_local)
                    if expected_local.is_file()
                    and not expected_local.is_symlink()
                    else None
                )
                return StagedRemoteArtifact(
                    task_id=task_id,
                    artifact_name=artifact_name,
                    final_relative_path=final_rel,
                    staged_relative_path=staged_rel,
                    sha256=digest,
                    size_bytes=len(content),
                    already_published=False,
                    recovered=True,
                    local_staging_path=local_staging_path,
                )
            raise RemoteFileError(
                "remote_partial_upload_conflict"
            )

        token = uuid4()
        staged_name = f"{prefix}{token}"
        staged_rel = posixpath.normpath(
            posixpath.join(
                posixpath.dirname(final_rel),
                staged_name,
            )
        )
        if staged_rel.startswith("./"):
            staged_rel = staged_rel[2:]
        staged_abs = self._resolve_task_relative(paths, staged_rel)
        if self._stat_remote(staged_abs) is not None:
            raise RemoteFileError("remote_staging_path_exists")

        local_dir = self._local_upload_dir(task_id)
        try:
            local_dir.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            raise RemoteFileError(
                "remote_local_staging_failed",
                type(exc).__name__,
            ) from exc
        local_path = local_dir / f"{staged_name}.part"
        try:
            with local_path.open("xb") as handle:
                handle.write(content)
        except FileExistsError as exc:
            raise RemoteFileError(
                "remote_local_staging_exists"
            ) from exc

        try:
            result = self.transport.copy_file(
                direction="upload",
                local_path=local_path,
                remote_path=staged_abs,
            )
        except SshTransportError as exc:
            raise RemoteFileError(
                "remote_scp_upload_failed",
                exc.code,
            ) from exc
        except RemoteFileError:
            raise
        except Exception as exc:
            raise RemoteFileError(
                "remote_scp_upload_failed",
                type(exc).__name__,
            ) from exc
        if result.exit_code != 0:
            raise RemoteFileError("remote_scp_upload_failed")

        remote_stat = self._require_regular_file(staged_abs)
        if remote_stat.size_bytes != len(content):
            raise RemoteFileError("remote_upload_size_mismatch")
        remote_sha = self._sha256_remote(staged_abs)
        if remote_sha != digest:
            raise RemoteFileError("remote_sha256_mismatch")
        return StagedRemoteArtifact(
            task_id=task_id,
            artifact_name=artifact_name,
            final_relative_path=final_rel,
            staged_relative_path=staged_rel,
            sha256=digest,
            size_bytes=len(content),
            already_published=False,
            recovered=False,
            local_staging_path=str(local_path),
        )

    def publish_staged_artifact(
        self,
        staged: StagedRemoteArtifact,
    ) -> RemoteFileRecord:
        if not isinstance(staged, StagedRemoteArtifact):
            raise RemoteFileError("remote_staging_invalid")
        paths = self._task_paths(staged.task_id)
        self._require_workspace(paths)
        if staged.artifact_name not in _UPLOAD_ARTIFACTS:
            raise RemoteFileError("remote_artifact_kind_invalid")
        expected_final_rel = _UPLOAD_ARTIFACTS[
            staged.artifact_name
        ][0]
        if staged.final_relative_path != expected_final_rel:
            raise RemoteFileError("remote_staging_invalid")
        self._require_sha256(staged.sha256)
        if (
            isinstance(staged.size_bytes, bool)
            or not isinstance(staged.size_bytes, int)
            or staged.size_bytes < 1
            or staged.size_bytes > self.max_upload_bytes
        ):
            raise RemoteFileError("remote_staging_invalid")

        final_abs = self._resolve_task_relative(
            paths,
            staged.final_relative_path,
        )
        if staged.already_published:
            final_stat = self._require_regular_file(final_abs)
            if (
                final_stat.size_bytes != staged.size_bytes
                or self._sha256_remote(final_abs) != staged.sha256
            ):
                raise RemoteFileError("remote_artifact_exists")
            return RemoteFileRecord(
                task_id=staged.task_id,
                artifact_name=staged.artifact_name,
                relative_path=staged.final_relative_path,
                sha256=staged.sha256,
                size_bytes=staged.size_bytes,
                already_published=True,
            )

        if staged.staged_relative_path is None:
            raise RemoteFileError("remote_staging_invalid")
        staged_abs = self._resolve_task_relative(
            paths,
            staged.staged_relative_path,
        )
        if (
            posixpath.dirname(staged_abs)
            != posixpath.dirname(final_abs)
            or not self._valid_staged_name(
                staged.artifact_name,
                posixpath.basename(staged_abs),
            )
        ):
            raise RemoteFileError("remote_staging_invalid")

        staged_stat = self._require_regular_file(staged_abs)
        if (
            staged_stat.size_bytes != staged.size_bytes
            or self._sha256_remote(staged_abs) != staged.sha256
        ):
            raise RemoteFileError("remote_sha256_mismatch")

        existing_final = self._stat_remote(final_abs)
        if existing_final is not None:
            if existing_final.kind != "file":
                raise RemoteFileError("remote_artifact_exists")
            if (
                existing_final.size_bytes == staged.size_bytes
                and self._sha256_remote(final_abs)
                == staged.sha256
            ):
                return RemoteFileRecord(
                    task_id=staged.task_id,
                    artifact_name=staged.artifact_name,
                    relative_path=staged.final_relative_path,
                    sha256=staged.sha256,
                    size_bytes=staged.size_bytes,
                    already_published=True,
                )
            raise RemoteFileError("remote_publish_conflict")

        try:
            result = self.transport.run_command(
                "mv",
                (
                    "--no-clobber",
                    "--no-target-directory",
                    staged_abs,
                    final_abs,
                ),
            )
        except SshTransportError as exc:
            raise RemoteFileError(
                "remote_publish_failed",
                exc.code,
            ) from exc
        if result.exit_code != 0:
            raise RemoteFileError("remote_publish_failed")

        final_stat = self._require_regular_file(final_abs)
        if final_stat.size_bytes != staged.size_bytes:
            raise RemoteFileError("remote_publish_conflict")
        final_sha = self._sha256_remote(final_abs)
        if final_sha != staged.sha256:
            raise RemoteFileError("remote_publish_conflict")

        staged_after = self._stat_remote(staged_abs)
        already_published = staged_after is not None
        if not already_published:
            self._cleanup_local_staging(
                staged.task_id,
                staged.local_staging_path,
                f"{posixpath.basename(staged_abs)}.part",
            )
        return RemoteFileRecord(
            task_id=staged.task_id,
            artifact_name=staged.artifact_name,
            relative_path=staged.final_relative_path,
            sha256=staged.sha256,
            size_bytes=staged.size_bytes,
            already_published=already_published,
        )

    def stat_remote_file(
        self,
        task_id: UUID,
        relative_path: str,
    ) -> RemoteFileStat:
        paths = self._task_paths(task_id)
        self._require_workspace(paths)
        normalized = self._validate_allowed_relative_path(
            relative_path
        )
        remote_path = self._resolve_task_relative(
            paths,
            normalized,
        )
        stat = self._stat_remote(remote_path)
        if stat is None:
            raise RemoteFileError("remote_file_not_found")
        return RemoteFileStat(
            relative_path=normalized,
            kind=stat.kind,
            size_bytes=stat.size_bytes,
        )

    def verify_remote_sha256(
        self,
        task_id: UUID,
        relative_path: str,
    ) -> str:
        paths = self._task_paths(task_id)
        self._require_workspace(paths)
        normalized = self._validate_allowed_relative_path(
            relative_path
        )
        remote_path = self._resolve_task_relative(
            paths,
            normalized,
        )
        self._require_regular_file(remote_path)
        return self._sha256_remote(remote_path)

    def read_log_tail(
        self,
        task_id: UUID,
        stream: LogStreamName,
        *,
        max_bytes: int = 65_536,
    ) -> LogTail:
        if stream not in _LOG_STREAMS:
            raise RemoteFileError("remote_log_stream_invalid")
        if (
            isinstance(max_bytes, bool)
            or not isinstance(max_bytes, int)
            or not 1 <= max_bytes <= self.max_log_tail_bytes
        ):
            raise RemoteFileError("remote_log_tail_limit_exceeded")
        paths = self._task_paths(task_id)
        self._require_workspace(paths)
        relative_path = _LOG_STREAMS[stream]
        remote_path = self._resolve_task_relative(
            paths,
            relative_path,
        )
        stat = self._require_regular_file(remote_path)
        result = self._run_checked("tail", ("-c", str(max_bytes), remote_path))
        if result.stdout_truncated:
            raise RemoteFileError("remote_log_output_truncated")
        encoded = result.stdout.encode("utf-8")
        truncated = stat.size_bytes > max_bytes or len(encoded) > max_bytes
        if len(encoded) > max_bytes:
            encoded = encoded[:max_bytes]
            text = encoded.decode("utf-8", errors="ignore")
        else:
            text = result.stdout
        return LogTail(
            task_id=task_id,
            stream=stream,
            relative_path=relative_path,
            text=text,
            bytes_returned=len(encoded),
            source_size_bytes=stat.size_bytes,
            truncated=truncated,
        )

    def build_artifact_manifest(
        self,
        task_id: UUID,
    ) -> RemoteArtifactManifest:
        paths = self._task_paths(task_id)
        self._require_workspace(paths)
        artifacts: list[RemoteArtifact] = []
        total_size = 0

        def add_artifact(
            *,
            kind: str,
            relative_path: str,
            size_bytes: int,
            digest: str | None,
            downloadable: bool,
        ) -> None:
            nonlocal total_size
            if len(artifacts) >= self.max_manifest_files:
                raise RemoteFileError(
                    "remote_manifest_file_limit_exceeded"
                )
            if size_bytes > self.max_manifest_file_bytes:
                raise RemoteFileError(
                    "remote_manifest_file_size_exceeded"
                )
            if total_size + size_bytes > self.max_manifest_total_bytes:
                raise RemoteFileError(
                    "remote_manifest_total_size_exceeded"
                )
            artifacts.append(
                RemoteArtifact(
                    artifact_id=self._artifact_id(
                        task_id,
                        relative_path,
                    ),
                    kind=kind,
                    relative_path=relative_path,
                    size_bytes=size_bytes,
                    sha256=digest,
                    downloadable=downloadable,
                )
            )
            total_size += size_bytes

        for relative_path, kind in _KNOWN_MANIFEST_FILES:
            remote_path = self._resolve_task_relative(
                paths,
                relative_path,
            )
            stat = self._stat_remote(remote_path)
            if stat is None:
                if relative_path in {
                    "inputs/params.json",
                    "inputs/spec.json",
                    "run.sbatch",
                }:
                    raise RemoteFileError(
                        "remote_workspace_incomplete"
                    )
                continue
            if stat.kind != "file":
                raise RemoteFileError("remote_file_not_regular")
            within_download_limit = (
                stat.size_bytes <= self.max_download_file_bytes
            )
            digest = (
                self._sha256_remote(remote_path)
                if within_download_limit
                or kind in {"config", "script"}
                else None
            )
            add_artifact(
                kind=kind,
                relative_path=relative_path,
                size_bytes=stat.size_bytes,
                digest=digest,
                downloadable=(
                    kind != "script"
                    and within_download_limit
                    and digest is not None
                ),
            )

        for entry in self._find_entries(paths.workdir):
            if entry.type_code == "l":
                raise RemoteFileError("remote_symlink_rejected")
            if entry.type_code not in {"f", "d"}:
                raise RemoteFileError("remote_file_not_regular")
            if entry.type_code == "d":
                continue
            if not _JSON_FILENAME_PATTERN.fullmatch(entry.name):
                continue
            relative_path = f"job/{entry.name}"
            remote_path = self._resolve_task_relative(
                paths,
                relative_path,
            )
            stat = self._require_regular_file(remote_path)
            if stat.size_bytes != entry.size_bytes:
                raise RemoteFileError("remote_stat_changed")
            within_download_limit = (
                stat.size_bytes <= self.max_download_file_bytes
            )
            digest = (
                self._sha256_remote(remote_path)
                if within_download_limit
                else None
            )
            add_artifact(
                kind="measurement_json",
                relative_path=relative_path,
                size_bytes=stat.size_bytes,
                digest=digest,
                downloadable=(
                    within_download_limit and digest is not None
                ),
            )

        mps_dir = paths.mps_path
        mps_stat = self._stat_remote(mps_dir)
        if mps_stat is not None:
            if mps_stat.kind != "directory":
                raise RemoteFileError("remote_file_not_regular")
            for entry in self._find_entries(mps_dir):
                if entry.type_code == "l":
                    raise RemoteFileError("remote_symlink_rejected")
                if entry.type_code != "f":
                    raise RemoteFileError(
                        "remote_file_not_regular"
                    )
                if not _MPS_FILENAME_PATTERN.fullmatch(entry.name):
                    continue
                relative_path = f"job/mps/{entry.name}"
                remote_path = self._resolve_task_relative(
                    paths,
                    relative_path,
                )
                stat = self._require_regular_file(remote_path)
                if stat.size_bytes != entry.size_bytes:
                    raise RemoteFileError("remote_stat_changed")
                add_artifact(
                    kind="mps_tensor",
                    relative_path=relative_path,
                    size_bytes=stat.size_bytes,
                    digest=None,
                    downloadable=False,
                )

        artifacts.sort(key=lambda item: item.relative_path)
        manifest = RemoteArtifactManifest(
            task_id=task_id,
            artifacts=tuple(artifacts),
            total_size_bytes=total_size,
        )
        return manifest

    def download_artifact(
        self,
        task_id: UUID,
        artifact_id: str,
        *,
        download_id: UUID | None = None,
    ) -> LocalDownload:
        paths = self._task_paths(task_id)
        self._require_workspace(paths)
        if (
            not isinstance(artifact_id, str)
            or not artifact_id.startswith("art-")
        ):
            raise RemoteFileError("remote_artifact_unknown")
        manifest = self.build_artifact_manifest(task_id)
        artifact = next(
            (
                item
                for item in manifest.artifacts
                if item.artifact_id == artifact_id
            ),
            None,
        )
        if artifact is None:
            raise RemoteFileError("remote_artifact_unknown")
        if (
            not artifact.downloadable
            or artifact.sha256 is None
            or artifact.kind == "mps_tensor"
        ):
            raise RemoteFileError(
                "remote_artifact_download_forbidden"
            )
        if artifact.size_bytes > self.max_download_file_bytes:
            raise RemoteFileError(
                "remote_download_too_large"
            )

        resolved_download_id = (
            download_id if download_id is not None else uuid4()
        )
        if not isinstance(resolved_download_id, UUID):
            raise RemoteFileError("remote_download_id_invalid")
        target_dir = (
            self.local_root
            / str(task_id)
            / str(resolved_download_id)
        )
        self._ensure_local_within_root(target_dir)
        try:
            target_dir.mkdir(parents=True, exist_ok=False)
        except FileExistsError as exc:
            raise RemoteFileError(
                "remote_download_target_exists"
            ) from exc

        filename = posixpath.basename(artifact.relative_path)
        if not _SAFE_FILENAME.fullmatch(filename):
            raise RemoteFileError("remote_download_name_invalid")
        final_path = target_dir / filename
        if final_path.exists() or final_path.is_symlink():
            raise RemoteFileError("remote_download_target_exists")
        temp_path = target_dir / f".download-{resolved_download_id}.part"

        remote_path = self._resolve_task_relative(
            paths,
            artifact.relative_path,
        )
        remote_stat = self._require_regular_file(remote_path)
        if remote_stat.size_bytes != artifact.size_bytes:
            raise RemoteFileError("remote_artifact_changed")
        if self._sha256_remote(remote_path) != artifact.sha256:
            raise RemoteFileError("remote_artifact_changed")

        try:
            result = self.transport.copy_file(
                direction="download",
                local_path=temp_path,
                remote_path=remote_path,
            )
        except SshTransportError as exc:
            raise RemoteFileError(
                "remote_scp_download_failed",
                exc.code,
            ) from exc
        except RemoteFileError:
            raise
        except Exception as exc:
            raise RemoteFileError(
                "remote_scp_download_failed",
                type(exc).__name__,
            ) from exc
        if result.exit_code != 0:
            raise RemoteFileError("remote_scp_download_failed")

        if (
            not temp_path.is_file()
            or temp_path.is_symlink()
        ):
            raise RemoteFileError("remote_download_file_invalid")
        local_size = temp_path.stat().st_size
        if local_size != artifact.size_bytes:
            raise RemoteFileError("remote_download_size_mismatch")
        if self._sha256_local(temp_path) != artifact.sha256:
            raise RemoteFileError("remote_download_sha256_mismatch")

        self._publish_local_no_overwrite(temp_path, final_path)
        if (
            not final_path.is_file()
            or final_path.is_symlink()
            or self._sha256_local(final_path) != artifact.sha256
        ):
            raise RemoteFileError("remote_download_verify_failed")
        return LocalDownload(
            task_id=task_id,
            download_id=resolved_download_id,
            artifact_id=artifact_id,
            relative_path=artifact.relative_path,
            local_path=str(final_path),
            size_bytes=artifact.size_bytes,
            sha256=artifact.sha256,
        )

    def _task_paths(self, task_id: UUID) -> DmrgRunPaths:
        if not isinstance(task_id, UUID):
            raise RemoteFileError("remote_task_id_invalid")
        return build_dmrg_run_paths(self.remote_root, task_id)

    def _require_workspace(self, paths: DmrgRunPaths) -> None:
        for directory in (
            self.remote_root,
            f"{self.remote_root}/work",
            paths.run_dir,
            posixpath.dirname(paths.params_path),
            paths.workdir,
            posixpath.dirname(paths.run_log_path),
        ):
            stat = self._stat_remote(directory)
            if stat is None:
                raise RemoteFileError("remote_workspace_incomplete")
            if stat.kind != "directory":
                raise RemoteFileError("remote_file_not_regular")

    def _existing_partials(
        self,
        parent_abs: str,
        prefix: str,
    ) -> list[_RemoteEntry]:
        partials: list[_RemoteEntry] = []
        for entry in self._find_entries(parent_abs):
            if entry.type_code == "l":
                raise RemoteFileError("remote_symlink_rejected")
            if not entry.name.startswith(prefix):
                continue
            if entry.type_code != "f":
                raise RemoteFileError("remote_file_not_regular")
            partials.append(entry)
        return partials

    @staticmethod
    def _valid_staged_name(
        artifact_name: str,
        staged_name: str,
    ) -> bool:
        prefix = f".incoming-{artifact_name}-"
        if not staged_name.startswith(prefix):
            return False
        token = staged_name[len(prefix):]
        return bool(_UUID_TEXT_PATTERN.fullmatch(token))

    def _resolve_task_relative(
        self,
        paths: DmrgRunPaths,
        relative_path: str,
    ) -> str:
        normalized = self._validate_allowed_relative_path(
            relative_path
        )
        absolute = validate_remote_path(
            f"{paths.run_dir}/{normalized}",
            self.remote_root,
        )
        if not absolute.startswith(paths.run_dir + "/"):
            raise RemoteFileError("remote_path_invalid")
        return absolute

    @staticmethod
    def _validate_allowed_relative_path(
        relative_path: str,
    ) -> str:
        if (
            not isinstance(relative_path, str)
            or not relative_path
            or relative_path != relative_path.strip()
            or relative_path.startswith("/")
            or "\\" in relative_path
            or _CONTROL_CHARS.search(relative_path)
        ):
            raise RemoteFileError("remote_path_invalid")
        normalized = posixpath.normpath(relative_path)
        if (
            normalized != relative_path
            or normalized.startswith("../")
            or normalized == ".."
        ):
            raise RemoteFileError("remote_path_invalid")
        components = normalized.split("/")
        if any(part in {"", ".", ".."} for part in components):
            raise RemoteFileError("remote_path_invalid")
        if normalized in {
            relative
            for relative, _kind in _KNOWN_MANIFEST_FILES
        }:
            return normalized
        if (
            len(components) == 2
            and components[0] == "job"
            and _JSON_FILENAME_PATTERN.fullmatch(components[1])
        ):
            return normalized
        if (
            len(components) == 3
            and components[:2] == ["job", "mps"]
            and _MPS_FILENAME_PATTERN.fullmatch(components[2])
        ):
            return normalized
        for artifact_name, (final_rel, _parent_rel) in _UPLOAD_ARTIFACTS.items():
            parent = posixpath.dirname(final_rel)
            prefix = f".incoming-{artifact_name}-"
            if parent in {"", "."}:
                valid_name = (
                    len(components) == 1
                    and components[0].startswith(prefix)
                    and _UUID_TEXT_PATTERN.fullmatch(
                        components[0][len(prefix):]
                    )
                )
            else:
                valid_name = (
                    len(components) == 2
                    and components[0] == parent
                    and components[1].startswith(prefix)
                    and _UUID_TEXT_PATTERN.fullmatch(
                        components[1][len(prefix):]
                    )
                )
            if valid_name:
                return normalized
        raise RemoteFileError("remote_path_invalid")

    def _stat_remote(self, remote_path: str) -> _RemoteStat | None:
        try:
            result = self.transport.run_command(
                "stat",
                ("-c", _STAT_FORMAT, remote_path),
            )
        except SshTransportError as exc:
            raise RemoteFileError(
                "remote_stat_unavailable",
                exc.code,
            ) from exc
        if result.exit_code != 0:
            if _is_missing_error(result.stderr):
                return None
            raise RemoteFileError("remote_stat_failed")
        lines = [
            line
            for line in result.stdout.splitlines()
            if line.strip()
        ]
        if len(lines) != 1 or "|" not in lines[0]:
            raise RemoteFileError("remote_stat_output_invalid")
        raw_type, size_text = lines[0].split("|", 1)
        raw_type = raw_type.strip()
        size_text = size_text.strip()
        if not size_text.isdigit():
            raise RemoteFileError("remote_stat_output_invalid")
        if raw_type == "symbolic link":
            raise RemoteFileError("remote_symlink_rejected")
        if raw_type == "directory":
            kind: Literal["file", "directory", "other"] = "directory"
        elif raw_type.startswith("regular"):
            kind = "file"
        else:
            kind = "other"
        return _RemoteStat(
            kind=kind,
            size_bytes=int(size_text),
            raw_type=raw_type,
        )

    def _require_regular_file(self, remote_path: str) -> _RemoteStat:
        stat = self._stat_remote(remote_path)
        if stat is None:
            raise RemoteFileError("remote_file_not_found")
        if stat.kind != "file":
            raise RemoteFileError("remote_file_not_regular")
        return stat

    def _sha256_remote(self, remote_path: str) -> str:
        result = self._run_checked("sha256sum", (remote_path,))
        lines = [
            line
            for line in result.stdout.splitlines()
            if line.strip()
        ]
        if len(lines) != 1:
            raise RemoteFileError("remote_sha256_output_invalid")
        fields = lines[0].split()
        digest = fields[0] if fields else ""
        if not _SHA256_PATTERN.fullmatch(digest):
            raise RemoteFileError("remote_sha256_output_invalid")
        return digest

    def _find_entries(
        self,
        directory: str,
    ) -> list[_RemoteEntry]:
        result = self._run_checked(
            "find",
            (
                "-mindepth",
                "1",
                "-maxdepth",
                "1",
                "-printf",
                _FIND_FORMAT,
                directory,
            ),
        )
        entries: list[_RemoteEntry] = []
        for line in result.stdout.splitlines():
            if not line:
                continue
            fields = line.split("|", 2)
            if len(fields) != 3:
                raise RemoteFileError(
                    "remote_find_output_invalid"
                )
            type_code, name, size_text = fields
            if (
                len(type_code) != 1
                or not name
                or name in {".", ".."}
                or "/" in name
                or _CONTROL_CHARS.search(name)
                or not size_text.isdigit()
            ):
                raise RemoteFileError(
                    "remote_find_output_invalid"
                )
            entries.append(
                _RemoteEntry(
                    type_code=type_code,
                    name=name,
                    size_bytes=int(size_text),
                )
            )
        return entries

    def _run_checked(
        self,
        program: str,
        args: tuple[str, ...],
    ) -> SshCommandResult:
        result = self._run_checked_or_none(program, args)
        if result.exit_code != 0:
            raise RemoteFileError(f"remote_{program}_failed")
        return result

    def _run_checked_or_none(
        self,
        program: str,
        args: tuple[str, ...],
    ) -> SshCommandResult:
        try:
            return self.transport.run_command(program, args)
        except SshTransportError as exc:
            if exc.code == "remote_argument_not_allowed":
                raise RemoteFileError(
                    "remote_argument_not_allowed",
                    program,
                ) from exc
            raise RemoteFileError(
                f"remote_{program}_unavailable",
                exc.code,
            ) from exc

    @staticmethod
    def _artifact_id(
        task_id: UUID,
        relative_path: str,
    ) -> str:
        identity = (
            "remoteagent-hpc-artifact-v1\0"
            f"{task_id}\0{relative_path}"
        )
        return "art-" + sha256(identity.encode("utf-8")).hexdigest()[:32]

    def _local_upload_dir(self, task_id: UUID) -> Path:
        directory = self.local_root / ".staging" / str(task_id)
        self._ensure_local_within_root(directory)
        return directory

    def _ensure_local_within_root(self, path: Path) -> None:
        root = self.local_root.resolve(strict=False)
        candidate = path.resolve(strict=False)
        try:
            candidate.relative_to(root)
        except ValueError as exc:
            raise RemoteFileError("local_path_invalid") from exc

    def _cleanup_local_staging(
        self,
        task_id: UUID,
        local_staging_path: str | None,
        expected_name: str,
    ) -> None:
        if local_staging_path is None:
            return
        candidate = Path(local_staging_path)
        expected_dir = self.local_root / ".staging" / str(task_id)
        if candidate.parent.resolve(strict=False) != expected_dir.resolve(
            strict=False
        ):
            return
        if candidate.name != expected_name:
            return
        if candidate.is_file() and not candidate.is_symlink():
            candidate.unlink()

    @staticmethod
    def _require_sha256(value: str) -> str:
        if (
            not isinstance(value, str)
            or not _SHA256_PATTERN.fullmatch(value)
        ):
            raise RemoteFileError("remote_sha256_invalid")
        return value

    @staticmethod
    def _sha256_local(path: Path) -> str:
        hasher = sha256()
        with path.open("rb") as handle:
            for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                hasher.update(chunk)
        return hasher.hexdigest()

    @staticmethod
    def _publish_local_no_overwrite(
        source: Path,
        destination: Path,
    ) -> None:
        if destination.exists() or destination.is_symlink():
            raise RemoteFileError("remote_download_target_exists")
        try:
            if os.name == "nt":
                os.rename(source, destination)
            else:
                os.link(source, destination)
                source.unlink()
        except FileExistsError as exc:
            raise RemoteFileError(
                "remote_download_target_exists"
            ) from exc
        except OSError as exc:
            raise RemoteFileError(
                "remote_download_publish_failed",
                type(exc).__name__,
            ) from exc


def _normalize_remote_root(value: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise RemoteFileError("remote_root_invalid")
    normalized = value.rstrip("/")
    try:
        validate_remote_path(
            f"{normalized}/work/"
            "00000000-0000-0000-0000-000000000000",
            normalized,
        )
    except SshTransportError as exc:
        raise RemoteFileError(
            "remote_root_invalid",
            exc.code,
        ) from exc
    return normalized


def _bounded_int(
    value: int,
    name: str,
    *,
    maximum: int,
) -> int:
    if (
        isinstance(value, bool)
        or not isinstance(value, int)
        or not 1 <= value <= maximum
    ):
        raise RemoteFileError(f"{name}_invalid")
    return value


def _is_missing_error(stderr: str) -> bool:
    return "no such file or directory" in (
        stderr or ""
    ).lower()
