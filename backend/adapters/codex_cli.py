"""Codex CLI path, version, argv, and environment construction.

The adapter never spawns the CLI directly; it only builds independent argument
arrays and a minimal environment for the Process Supervisor.  Version is pinned
against the installed package's ``package.json`` so no CLI process is run just
to check the version.
"""

from __future__ import annotations

import ctypes
from ctypes import wintypes
import hashlib
import json
import os
import re
import stat
import sys
import tomllib
from dataclasses import dataclass
from pathlib import Path
from uuid import UUID


class CodexCliError(RuntimeError):
    """The configured Codex CLI cannot be used safely."""


SAFE_SANDBOX_MODES = {"read-only", "workspace-write"}
CONTROLLED_FILE_MCP_SERVER = "remoteagent_file_ops"
CONTROLLED_FILE_ENV_ORDER = (
    "REMOTE_AGENT_EXECUTION_ID",
    "REMOTE_AGENT_JOB_ID",
    "REMOTE_AGENT_TASK_ID",
    "REMOTE_AGENT_DATABASE_URL",
    "REMOTE_AGENT_SUPERVISOR_PIPE_NAME",
)
CONTROLLED_FILE_ENV_KEYS = frozenset(CONTROLLED_FILE_ENV_ORDER)

FORBIDDEN_ARGUMENTS = {
    "--dangerously-bypass-approvals-and-sandbox",
    "--dangerously-bypass-hook-trust",
    "--approve-for-me",
    "--add-dir",
    "--ephemeral",
}


@dataclass(frozen=True, slots=True)
class ControlledExecutionContext:
    """Trusted per-execution identity shared by Codex and its controlled MCP."""

    execution_id: UUID
    job_id: UUID
    task_id: UUID
    database_url: str
    supervisor_pipe_name: str

    def __post_init__(self) -> None:
        if not all(
            isinstance(value, UUID)
            for value in (self.execution_id, self.job_id, self.task_id)
        ):
            raise CodexCliError(
                "Controlled execution identity must contain UUID values"
            )
        for label, value in (
            ("database_url", self.database_url),
            ("supervisor_pipe_name", self.supervisor_pipe_name),
        ):
            if (
                not isinstance(value, str)
                or not value.strip()
                or "\x00" in value
            ):
                raise CodexCliError(
                    f"Controlled execution {label} is invalid"
                )

    def environment(self) -> dict[str, str]:
        return {
            "REMOTE_AGENT_EXECUTION_ID": str(self.execution_id),
            "REMOTE_AGENT_JOB_ID": str(self.job_id),
            "REMOTE_AGENT_TASK_ID": str(self.task_id),
            "REMOTE_AGENT_DATABASE_URL": self.database_url,
            "REMOTE_AGENT_SUPERVISOR_PIPE_NAME": self.supervisor_pipe_name,
        }


def _controlled_file_config_values() -> list[str]:
    """Return the only execution-level Codex overrides allowed for file tasks."""
    repo_root = Path(__file__).resolve().parents[2]
    server = (
        repo_root
        / "backend"
        / "mcp"
        / "project_file_operation_server.py"
    )
    values = [
        "features.shell_tool=false",
        "features.unified_exec=false",
        "features.multi_agent=false",
        "features.goals=false",
        "features.view_image=false",
        'web_search="disabled"',
        (
            f"mcp_servers.{CONTROLLED_FILE_MCP_SERVER}.command="
            + json.dumps(str(Path(sys.executable).resolve()))
        ),
        (
            f"mcp_servers.{CONTROLLED_FILE_MCP_SERVER}.args="
            + json.dumps([str(server.resolve())])
        ),
        (
            f"mcp_servers.{CONTROLLED_FILE_MCP_SERVER}."
            'default_tools_approval_mode="approve"'
        ),
        (
            f"mcp_servers.{CONTROLLED_FILE_MCP_SERVER}.env_vars="
            + json.dumps(
                list(CONTROLLED_FILE_ENV_ORDER),
                ensure_ascii=False,
                separators=(",", ":"),
            )
        ),
    ]
    return values


def controlled_file_config_arguments(
    execution_context: ControlledExecutionContext,
) -> list[str]:
    if not isinstance(execution_context, ControlledExecutionContext):
        raise CodexCliError(
            "Controlled file operations require an execution context"
        )
    if set(execution_context.environment()) != CONTROLLED_FILE_ENV_KEYS:
        raise CodexCliError(
            "Controlled execution context has an invalid environment shape"
        )
    values = _controlled_file_config_values()
    result: list[str] = []
    for value in values:
        result.extend(["-c", value])
    return result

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
    controlled_file_operations: bool = False,
    controlled_execution_context: ControlledExecutionContext | None = None,
) -> list[str]:
    if sandbox not in SAFE_SANDBOX_MODES:
        raise CodexCliError(f"Unsafe Codex sandbox mode: {sandbox!r}")
    if resume_id is not None and not resume_id:
        raise CodexCliError("resume_id must not be empty")
    if controlled_file_operations and controlled_execution_context is None:
        raise CodexCliError(
            "Controlled file operations require an execution context"
        )
    if not controlled_file_operations and controlled_execution_context is not None:
        raise CodexCliError(
            "Unexpected controlled execution context for ordinary Codex run"
        )
    argv = [paths.node_exe, paths.js_entry, "exec"]
    # In Codex CLI 0.164.0 the exec-level options below are parent-command
    # options, not global options.  They must appear before the ``resume``
    # subcommand for a resumed session to receive the same sandbox, working
    # directory, model, and output configuration as a fresh execution.
    argv += ["--json", "--color", "never", "-s", sandbox, "-C", str(cwd)]
    if controlled_file_operations:
        argv += controlled_file_config_arguments(controlled_execution_context)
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


@dataclass(frozen=True, slots=True)
class CodexExecInvocation:
    sandbox: str
    cwd: str
    resume_id: str | None
    model: str | None
    controlled_file_operations: bool = False
    controlled_file_env_vars: tuple[str, ...] = ()


def parse_codex_exec_argv(argv: list[str]) -> CodexExecInvocation:
    """Parse only the exact non-interactive argv shapes built by this module."""
    if not argv or any(not isinstance(item, str) for item in argv):
        raise CodexCliError("Codex argv must contain strings")
    assert_no_forbidden_arguments(argv)
    if (
        len(argv) >= 3
        and Path(argv[1]).name.casefold() == "codex.js"
        and argv[2] == "exec"
    ):
        index = 3
    elif (
        len(argv) >= 2
        and Path(argv[0]).name.casefold() in {"codex", "codex.exe"}
        and argv[1] == "exec"
    ):
        index = 2
    else:
        raise CodexCliError("Unsupported Codex executable shape")

    sandbox: str | None = None
    cwd: str | None = None
    resume_id: str | None = None
    model: str | None = None
    controlled_values: list[str] = []
    seen_json = False
    seen_color = False
    seen_skip_git = False
    while index < len(argv):
        token = argv[index]
        if token == "resume":
            if resume_id is not None or len(argv) - index != 3:
                raise CodexCliError("Invalid Codex resume arguments")
            resume_id = argv[index + 1]
            if not resume_id or argv[index + 2] != "-":
                raise CodexCliError("Invalid Codex resume arguments")
            index += 3
            break
        if token == "--json":
            if seen_json:
                raise CodexCliError("Duplicate Codex --json argument")
            seen_json = True
            index += 1
            continue
        if token == "--color":
            if seen_color or index + 1 >= len(argv) or argv[index + 1] != "never":
                raise CodexCliError("Invalid Codex color argument")
            seen_color = True
            index += 2
            continue
        if token == "-s":
            if sandbox is not None or index + 1 >= len(argv):
                raise CodexCliError("Duplicate or incomplete Codex sandbox argument")
            sandbox = argv[index + 1]
            if sandbox not in SAFE_SANDBOX_MODES:
                raise CodexCliError("Unsafe Codex sandbox mode")
            index += 2
            continue
        if token == "-C":
            if cwd is not None or index + 1 >= len(argv):
                raise CodexCliError("Duplicate or incomplete Codex cwd argument")
            cwd = argv[index + 1]
            if not cwd or not Path(cwd).is_absolute():
                raise CodexCliError("Codex cwd must be absolute")
            index += 2
            continue
        if token == "--skip-git-repo-check":
            if seen_skip_git:
                raise CodexCliError("Duplicate --skip-git-repo-check")
            seen_skip_git = True
            index += 1
            continue
        if token == "-m":
            if model is not None or index + 1 >= len(argv) or not argv[index + 1]:
                raise CodexCliError("Duplicate or incomplete Codex model argument")
            model = argv[index + 1]
            index += 2
            continue
        if token == "-c":
            if index + 1 >= len(argv):
                raise CodexCliError("Incomplete Codex config argument")
            override = argv[index + 1]
            allowed = set(_controlled_file_config_values())
            if override not in allowed:
                raise CodexCliError(
                    "Unapproved Codex config override"
                )
            if override in controlled_values:
                raise CodexCliError(
                    "Duplicate Codex config override"
                )
            controlled_values.append(override)
            index += 2
            continue
        raise CodexCliError("Unknown Codex exec argument")
    if index != len(argv):
        raise CodexCliError("Unexpected Codex trailing arguments")
    if not seen_json or not seen_color or sandbox is None or cwd is None:
        raise CodexCliError("Incomplete Codex exec arguments")
    expected_controlled = set(_controlled_file_config_values())
    if controlled_values and set(controlled_values) != expected_controlled:
        raise CodexCliError(
            "Incomplete controlled file-operation Codex options"
        )
    env_vars: tuple[str, ...] = ()
    if controlled_values:
        prefix = (
            f"mcp_servers.{CONTROLLED_FILE_MCP_SERVER}.env_vars="
        )
        configured = [
            value[len(prefix) :]
            for value in controlled_values
            if value.startswith(prefix)
        ]
        if len(configured) != 1:
            raise CodexCliError(
                "Controlled file-operation MCP environment is missing"
            )
        try:
            decoded = json.loads(configured[0])
        except json.JSONDecodeError:
            raise CodexCliError(
                "Controlled file-operation MCP environment is invalid"
            ) from None
        if (
            not isinstance(decoded, list)
            or any(not isinstance(item, str) for item in decoded)
            or tuple(decoded) != CONTROLLED_FILE_ENV_ORDER
        ):
            raise CodexCliError(
                "Controlled file-operation MCP environment must be the exact allowlist"
            )
        env_vars = tuple(decoded)
    return CodexExecInvocation(
        sandbox=sandbox,
        cwd=str(Path(cwd)),
        resume_id=resume_id,
        model=model,
        controlled_file_operations=bool(controlled_values),
        controlled_file_env_vars=env_vars,
    )


_CODEX_ALLOWED_ENV_KEYS = {
    key.upper()
    for key in _ENV_WHITELIST
    | {
        "CODEX_HOME",
        "DEEPSEEK_API_KEY",
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "ALL_PROXY",
        "NO_PROXY",
    }
}


def validate_codex_exec_env(
    env: dict[str, str] | None,
    *,
    expected_codex_home: str,
    require_controlled_file_environment: bool = False,
) -> None:
    if not isinstance(env, dict) or any(
        not isinstance(key, str) or not isinstance(value, str)
        for key, value in env.items()
    ):
        raise CodexCliError("Codex environment must map strings to strings")
    allowed = set(_CODEX_ALLOWED_ENV_KEYS)
    if require_controlled_file_environment:
        allowed |= CONTROLLED_FILE_ENV_KEYS
    unknown = sorted(
        key for key in env if key.upper() not in allowed
    )
    if unknown:
        raise CodexCliError(
            f"Unsupported Codex environment keys: {unknown}"
        )
    actual_home = env.get("CODEX_HOME")
    if not actual_home or not Path(actual_home).is_absolute():
        raise CodexCliError("Codex CODEX_HOME must be absolute")
    if os.path.normcase(os.path.normpath(actual_home)) != os.path.normcase(
        os.path.normpath(expected_codex_home)
    ):
        raise CodexCliError("Codex CODEX_HOME does not match provider configuration")
    normalized: set[str] = set()
    for key in env:
        upper = key.upper()
        if upper in normalized:
            raise CodexCliError(
                f"Duplicate Codex environment key: {upper}"
            )
        normalized.add(upper)
    controlled_present = {
        key
        for key in env
        if key.upper() in CONTROLLED_FILE_ENV_KEYS
    }
    if require_controlled_file_environment:
        if controlled_present != CONTROLLED_FILE_ENV_KEYS:
            raise CodexCliError(
                "Missing controlled file-operation environment"
            )
        if any(
            not env[key].strip()
            for key in CONTROLLED_FILE_ENV_KEYS
        ):
            raise CodexCliError(
                "Empty controlled file-operation environment"
            )
    elif controlled_present:
        raise CodexCliError(
            "Unexpected controlled file-operation environment"
        )


def expected_codex_config(settings: object, spec: object) -> dict[str, object]:
    """Return the only configuration accepted for write-capable execution."""
    if getattr(spec, "name", None) == "deepseek":
        return {
            "model": settings.codex_deepseek_model,
            "model_provider": "deepseek",
            "model_catalog_json": (
                settings.codex_deepseek_model_catalog
            ),
            "features": {"prefer_mxc": True},
            "model_providers": {
                "deepseek": {
                    "name": "DeepSeek",
                    "base_url": "https://api.deepseek.com/",
                    "wire_api": "responses",
                    "env_key": "DEEPSEEK_API_KEY",
                    "requires_openai_auth": False,
                }
            },
        }
    return {}


def _strict_config_equal(left: object, right: object) -> bool:
    if type(left) is not type(right):
        return False
    if isinstance(left, dict):
        return set(left) == set(right) and all(
            _strict_config_equal(left[key], right[key])
            for key in left
        )
    if isinstance(left, list):
        return len(left) == len(right) and all(
            _strict_config_equal(a, b)
            for a, b in zip(left, right)
        )
    return left == right


def validate_codex_config_bytes(
    raw: bytes,
    *,
    settings: object,
    spec: object,
) -> str:
    if len(raw) > 64 * 1024:
        raise CodexCliError("Codex config exceeds the size limit")
    try:
        parsed = tomllib.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, tomllib.TOMLDecodeError):
        raise CodexCliError("Codex config is invalid TOML") from None
    expected = expected_codex_config(settings, spec)
    if not _strict_config_equal(parsed, expected):
        raise CodexCliError(
            "Codex config contains unapproved or security-sensitive overrides"
        )
    return hashlib.sha256(raw).hexdigest()


class PinnedCodexConfig:
    """Hold the verified config file open for read-only without rename/delete sharing."""

    def __init__(self, path: Path, *, max_bytes: int = 64 * 1024):
        self.path = path
        self.sha256 = ""
        self.data = b""
        self._handle: int | None = None
        if os.name != "nt":
            raise CodexCliError("Pinned Codex config requires Windows")
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.CreateFileW.argtypes = [
            wintypes.LPCWSTR,
            wintypes.DWORD,
            wintypes.DWORD,
            ctypes.c_void_p,
            wintypes.DWORD,
            wintypes.DWORD,
            wintypes.HANDLE,
        ]
        kernel32.CreateFileW.restype = wintypes.HANDLE
        kernel32.GetFileInformationByHandle.argtypes = [
            wintypes.HANDLE,
            ctypes.c_void_p,
        ]
        kernel32.GetFileInformationByHandle.restype = wintypes.BOOL
        kernel32.GetFinalPathNameByHandleW.argtypes = [
            wintypes.HANDLE,
            wintypes.LPWSTR,
            wintypes.DWORD,
            wintypes.DWORD,
        ]
        kernel32.GetFinalPathNameByHandleW.restype = wintypes.DWORD
        kernel32.SetFilePointer.argtypes = [
            wintypes.HANDLE,
            wintypes.LONG,
            ctypes.c_void_p,
            wintypes.DWORD,
        ]
        kernel32.SetFilePointer.restype = wintypes.DWORD
        kernel32.ReadFile.argtypes = [
            wintypes.HANDLE,
            ctypes.c_void_p,
            wintypes.DWORD,
            ctypes.POINTER(wintypes.DWORD),
            ctypes.c_void_p,
        ]
        kernel32.ReadFile.restype = wintypes.BOOL
        kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
        kernel32.CloseHandle.restype = wintypes.BOOL

        invalid = ctypes.c_void_p(-1).value
        handle = kernel32.CreateFileW(
            str(path),
            0x80000000,
            0x00000001,  # FILE_SHARE_READ only
            None,
            3,
            0x00200000,  # FILE_FLAG_OPEN_REPARSE_POINT
            None,
        )
        if handle == invalid:
            raise CodexCliError(
                f"Could not open Codex config (winerror {ctypes.get_last_error()})"
            )
        self._handle = int(handle)
        try:
            class BY_HANDLE_FILE_INFORMATION(ctypes.Structure):
                _fields_ = [
                    ("dwFileAttributes", wintypes.DWORD),
                    ("ftCreationTime", wintypes.FILETIME),
                    ("ftLastAccessTime", wintypes.FILETIME),
                    ("ftLastWriteTime", wintypes.FILETIME),
                    ("dwVolumeSerialNumber", wintypes.DWORD),
                    ("nFileSizeHigh", wintypes.DWORD),
                    ("nFileSizeLow", wintypes.DWORD),
                    ("nNumberOfLinks", wintypes.DWORD),
                    ("nFileIndexHigh", wintypes.DWORD),
                    ("nFileIndexLow", wintypes.DWORD),
                ]

            info = BY_HANDLE_FILE_INFORMATION()
            if not kernel32.GetFileInformationByHandle(
                self._handle,
                ctypes.byref(info),
            ):
                raise CodexCliError("Could not inspect Codex config handle")
            if info.dwFileAttributes & 0x10:
                raise CodexCliError("Codex config path is a directory")
            if info.dwFileAttributes & 0x400:
                raise CodexCliError("Codex config must not be a reparse point")
            if info.nNumberOfLinks > 1:
                raise CodexCliError("Codex config must not have hard links")
            buffer = ctypes.create_unicode_buffer(4096)
            length = kernel32.GetFinalPathNameByHandleW(
                self._handle,
                buffer,
                len(buffer),
                0,
            )
            if length == 0 or length >= len(buffer):
                raise CodexCliError("Could not resolve Codex config path")
            final_path = buffer[:length]
            if final_path.startswith("\\\\?\\"):
                final_path = final_path[4:]
            if os.path.normcase(os.path.normpath(final_path)) != os.path.normcase(
                os.path.normpath(str(path.absolute()))
            ):
                raise CodexCliError(
                    "Codex config path resolved to an unexpected file"
                )
            if kernel32.SetFilePointer(self._handle, 0, None, 0) == 0xFFFFFFFF:
                raise CodexCliError("Could not seek Codex config")
            chunks: list[bytes] = []
            total = 0
            while True:
                chunk = ctypes.create_string_buffer(16384)
                read = wintypes.DWORD()
                if not kernel32.ReadFile(
                    self._handle,
                    chunk,
                    len(chunk),
                    ctypes.byref(read),
                    None,
                ):
                    raise CodexCliError("Could not read Codex config")
                if read.value == 0:
                    break
                total += read.value
                if total > max_bytes:
                    raise CodexCliError(
                        "Codex config exceeds the size limit"
                    )
                chunks.append(chunk.raw[: read.value])
            self.data = b"".join(chunks)
            self.sha256 = hashlib.sha256(self.data).hexdigest()
        except Exception:
            self.close()
            raise

    def close(self) -> None:
        if self._handle is not None:
            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
            kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
            kernel32.CloseHandle.restype = wintypes.BOOL
            kernel32.CloseHandle(self._handle)
            self._handle = None


def pin_validated_codex_config(
    path: str | Path,
    *,
    settings: object,
    spec: object,
    expected_sha256: str | None = None,
) -> PinnedCodexConfig:
    pinned = PinnedCodexConfig(Path(path))
    try:
        digest = validate_codex_config_bytes(
            pinned.data,
            settings=settings,
            spec=spec,
        )
        if digest != pinned.sha256:
            raise CodexCliError("Codex config hash changed while opening")
        if expected_sha256 is not None and digest != expected_sha256:
            raise CodexCliError("Codex config hash changed after validation")
        return pinned
    except Exception:
        pinned.close()
        raise
