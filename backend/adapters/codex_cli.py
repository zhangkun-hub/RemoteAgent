"""Codex CLI path, version, argv, and environment construction.

The adapter never spawns the CLI directly; it only builds independent argument
arrays and a minimal environment for the Process Supervisor.  Version is pinned
against the installed package's ``package.json`` so no CLI process is run just
to check the version.
"""

from __future__ import annotations

import json
import os
import re
import stat
from dataclasses import dataclass
from pathlib import Path


class CodexCliError(RuntimeError):
    """The configured Codex CLI cannot be used safely."""


SAFE_SANDBOX_MODES = {"read-only", "workspace-write"}

FORBIDDEN_ARGUMENTS = {
    "--dangerously-bypass-approvals-and-sandbox",
    "--dangerously-bypass-hook-trust",
    "--approve-for-me",
    "--add-dir",
    "--ephemeral",
}

# A minimal environment is forwarded to the child; no credential variables are
# ever copied (notably CODEX_API_KEY and CODEX_HOME are intentionally absent).
_ENV_WHITELIST = {
    "PATH",
    "PATHEXT",
    "COMSPEC",
    "SystemRoot",
    "WINDIR",
    "SystemDrive",
    "LOCALAPPDATA",
    "TEMP",
    "TMP",
    "USERPROFILE",
    "HOMEDRIVE",
    "HOMEPATH",
}


@dataclass(frozen=True)
class CodexCliPaths:
    node_exe: str
    js_entry: str
    codex_home: str
    expected_version: str = ""
    config_template: str = ""

    def validate(self, root: Path | None = None) -> None:
        for name, value in (("node_exe", self.node_exe), ("js_entry", self.js_entry)):
            path = Path(value)
            if not path.is_file():
                raise CodexCliError(f"Codex {name} does not exist or is not a file: {value}")
        self._ensure_runtime_home(Path(self.codex_home), root)

    @staticmethod
    def _project_root() -> Path:
        # backend/adapters/codex_cli.py -> project root is two parents up.
        return Path(__file__).resolve().parents[2]

    @staticmethod
    def _is_reparse_point(path: Path) -> bool:
        try:
            info = os.lstat(path)
        except OSError:
            return False
        attribute = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)
        return bool(getattr(info, "st_file_attributes", 0) & attribute)

    def _ensure_runtime_home(self, home: Path, root: Path | None) -> None:
        if self._is_reparse_point(home):
            raise CodexCliError("CODEX_HOME must not be a reparse point")
        project_root = (Path(root) if root is not None else self._project_root()).resolve()
        resolved_home = home.resolve(strict=False)
        try:
            within = os.path.commonpath(
                [os.path.normcase(str(resolved_home)), os.path.normcase(str(project_root))]
            ) == os.path.normcase(str(project_root))
        except ValueError:
            within = False
        if not within:
            raise CodexCliError("CODEX_HOME must resolve inside the RemoteAgent root")
        home.mkdir(parents=True, exist_ok=True)
        self._deploy_config_template(home)

    def _deploy_config_template(self, home: Path) -> None:
        if not self.config_template:
            return
        template = Path(self.config_template)
        if not template.is_file():
            return
        target = home / "config.toml"
        if target.exists():
            return
        target.write_text(template.read_text(encoding="utf-8"), encoding="utf-8")

    def read_package_version(self) -> str:
        package_json = Path(self.js_entry).resolve().parent.parent / "package.json"
        try:
            data = json.loads(package_json.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise CodexCliError(f"Could not read Codex package metadata: {package_json}") from exc
        return str(data.get("version", ""))

    def verify_version(self) -> None:
        actual = self.read_package_version()
        if self.expected_version and actual != self.expected_version:
            raise CodexCliError(
                f"Codex CLI version mismatch: expected {self.expected_version!r}, found {actual!r}"
            )


def build_argv(
    paths: CodexCliPaths,
    *,
    cwd: str,
    sandbox: str,
    resume_id: str | None = None,
    model: str | None = None,
    skip_git_repo_check: bool = False,
) -> list[str]:
    if sandbox not in SAFE_SANDBOX_MODES:
        raise CodexCliError(f"Unsafe Codex sandbox mode: {sandbox!r}")
    if resume_id is not None and not resume_id:
        raise CodexCliError("resume_id must not be empty")
    argv = [paths.node_exe, paths.js_entry, "exec"]
    # In Codex CLI 0.164.0 the exec-level options below are parent-command
    # options, not global options.  They must appear before the ``resume``
    # subcommand for a resumed session to receive the same sandbox, working
    # directory, model, and output configuration as a fresh execution.
    argv += ["--json", "--color", "never", "-s", sandbox, "-C", str(cwd)]
    if skip_git_repo_check:
        argv.append("--skip-git-repo-check")
    if model:
        argv += ["-m", str(model)]
    if resume_id is not None:
        # ``-`` tells resume to read the new Task's prompt from stdin.
        argv += ["resume", resume_id, "-"]
    return argv


def build_env(paths: CodexCliPaths, *, extra: dict[str, str] | None = None) -> dict[str, str]:
    env: dict[str, str] = {}
    for key in _ENV_WHITELIST:
        if key in os.environ:
            env[key] = os.environ[key]
    if os.name == "nt":
        system_drive = env.get("SystemDrive", "")
        if not re.fullmatch(r"[A-Za-z]:", system_drive):
            raise CodexCliError("SystemDrive is missing or not a valid drive identifier")
        local_app_data = env.get("LOCALAPPDATA", "")
        if not local_app_data or not Path(local_app_data).is_absolute():
            raise CodexCliError("LOCALAPPDATA is missing or not an absolute path")
    env["CODEX_HOME"] = paths.codex_home
    if extra:
        for key, value in extra.items():
            if key in FORBIDDEN_ARGUMENTS:
                raise CodexCliError(f"Refusing to forward environment key {key!r}")
            env[key] = value
    return env


def assert_no_forbidden_arguments(argv: list[str]) -> None:
    overlap = set(argv) & FORBIDDEN_ARGUMENTS
    if overlap:
        raise CodexCliError(f"Forbidden Codex arguments: {sorted(overlap)}")
