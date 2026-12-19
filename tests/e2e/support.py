"""Shared isolated setup for explicit local Codex CLI verification."""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
import time
import tomllib
from datetime import UTC, datetime
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlparse
from uuid import uuid4

from backend.process.supervisor import ProcessSupervisor
from backend.security.redaction import redact_text

from mock_responses_provider import (
    CHILD_DEEPSEEK_KEY_ABSENT,
    CHILD_DEEPSEEK_KEY_PRESENT,
    CHILD_SENTINEL_ABSENT,
    CHILD_SENTINEL_PRESENT,
    CHILD_TEST_KEY_ABSENT,
    CHILD_TEST_KEY_PRESENT,
    CHILD_TEST_SECRET_ABSENT,
    CHILD_TEST_SECRET_PRESENT,
    CHILD_TEST_TOKEN_ABSENT,
    CHILD_TEST_TOKEN_PRESENT,
    DEEPSEEK_KEY_ABSENT,
    DEEPSEEK_KEY_PRESENT,
    SAFE_SENTINEL_VALUE,
    SANDBOX_WRITE_ALLOWED,
    SANDBOX_WRITE_BLOCKED,
    SANDBOX_WRITE_DIRECTORY_NOT_FOUND,
    SANDBOX_WRITE_DISK_FULL,
    SANDBOX_WRITE_IO_ERROR,
    SANDBOX_WRITE_PATH_NOT_FOUND,
    SENTINEL_ABSENT,
    SENTINEL_PRESENT,
    SYNTHETIC_ENV_VALUES,
    SYNTHETIC_SECRET,
    SYNTHETIC_TEST_KEY,
    SYNTHETIC_TEST_SECRET,
    SYNTHETIC_TEST_TOKEN,
    TEST_KEY_ABSENT,
    TEST_KEY_PRESENT,
    TEST_SECRET_ABSENT,
    TEST_SECRET_PRESENT,
    TEST_TOKEN_ABSENT,
    TEST_TOKEN_PRESENT,
)


PROJECT_ROOT = Path(__file__).resolve().parents[2]
TEMP_PREFIX = "pytest-e2e-env-isolation-"
MOCK_MODEL = "mock-responses"
MAX_CAPTURE_BYTES = 8 * 1024 * 1024

_CAPTURE_RUNNER = r"""
import os
import subprocess
import sys

stdout_path = os.environ.pop("REMOTEAGENT_E2E_STDOUT_PATH")
stderr_path = os.environ.pop("REMOTEAGENT_E2E_STDERR_PATH")
command = sys.argv[1:]
with open(stdout_path, "wb") as stdout_file, open(stderr_path, "wb") as stderr_file:
    completed = subprocess.run(command, stdout=stdout_file, stderr=stderr_file)
raise SystemExit(completed.returncode)
"""


@dataclass(frozen=True)
class CliSpec:
    label: str
    node_exe: Path
    js_entry: Path
    native_exe: Path


@dataclass(frozen=True)
class JobProcessOutcome:
    state: str
    timed_out: bool
    exit_code: int | None
    process_id: int | None
    process_started_at: datetime | None
    job_name: str
    process_tree_terminated: bool
    job_active_processes_after: int | None
    stdout: str
    stderr: str
    stdout_complete: bool
    stderr_complete: bool
    logs_redacted: bool
    started_at: datetime
    exited_at: datetime
    duration_seconds: float
    error_type: str | None


@dataclass(frozen=True)
class SandboxWriteProbe:
    directory: Path
    target: Path
    preflight_ok: bool
    preflight_error_type: str | None


CLI_SPECS = {
    "0.148.0": CliSpec(
        label="0.148.0",
        node_exe=Path(r"D:\nodejs\node.exe"),
        js_entry=Path(
            r"C:\Users\ZhangKun\AppData\Roaming\npm\node_modules"
            r"\@openai\codex\bin\codex.js"
        ),
        native_exe=Path(
            r"C:\Users\ZhangKun\AppData\Roaming\npm\node_modules"
            r"\@openai\codex\node_modules\@openai\codex-win32-x64"
            r"\vendor\x86_64-pc-windows-msvc\bin\codex.exe"
        ),
    ),
    "0.164.0": CliSpec(
        label="0.164.0",
        node_exe=Path(r"D:\nodejs\node.exe"),
        js_entry=Path(
            r"D:\RemoteAgent\tools\codex-0.164.0\node_modules"
            r"\@openai\codex\bin\codex.js"
        ),
        native_exe=Path(
            r"D:\RemoteAgent\tools\codex-0.164.0\node_modules"
            r"\@openai\codex-win32-x64\vendor\x86_64-pc-windows-msvc"
            r"\bin\codex.exe"
        ),
    ),
}

CLI_WINDOWS_SANDBOX_BACKENDS = {
    "0.148.0": "unelevated",
    "0.164.0": "mxc",
}


def expected_windows_sandbox_backend(cli_label: str) -> str:
    try:
        return CLI_WINDOWS_SANDBOX_BACKENDS[cli_label]
    except KeyError as exc:
        raise ValueError(
            f"No approved Windows sandbox backend for CLI {cli_label}"
        ) from exc


def create_run_root() -> Path:
    path = PROJECT_ROOT / f"{TEMP_PREFIX}{uuid4().hex[:8]}"
    path.mkdir()
    _assert_safe_temp_root(path)
    return path


def cleanup_run_root(path: Path) -> None:
    _assert_safe_temp_root(path)
    shutil.rmtree(path)


def _assert_safe_temp_root(path: Path) -> None:
    resolved = path.resolve()
    root = PROJECT_ROOT.resolve()
    if (
        resolved.parent != root
        or not resolved.name.startswith(TEMP_PREFIX)
        or path.is_symlink()
    ):
        raise RuntimeError(f"Refusing unsafe temporary cleanup target: {resolved}")


def package_version(cli: CliSpec) -> str:
    package_json = cli.js_entry.resolve().parent.parent / "package.json"
    return str(
        json.loads(package_json.read_text(encoding="utf-8")).get("version", "")
    )


def node_version(cli: CliSpec) -> str:
    completed = subprocess.run(
        [str(cli.node_exe), "--version"],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=10,
        check=True,
    )
    return completed.stdout.strip()


def native_cli_version(
    cli: CliSpec,
    *,
    codex_home: Path,
    logs: Path,
) -> dict:
    env = build_isolated_env(codex_home=codex_home)
    outcome = run_process_in_job(
        [str(cli.native_exe), "--version"],
        cwd=cli.native_exe.parent,
        env=env,
        stdout_path=logs / "native-version.stdout.log",
        stderr_path=logs / "native-version.stderr.log",
        timeout_seconds=15,
    )
    lines = [
        line.strip()
        for line in (outcome.stdout + "\n" + outcome.stderr).splitlines()
        if line.strip() and not line.lstrip().startswith("WARNING:")
    ]
    version = lines[-1] if lines else None
    return {
        "version": version,
        "expected": f"codex-cli {cli.label}",
        "matches": version == f"codex-cli {cli.label}",
        "exit_code": outcome.exit_code,
        "timed_out": outcome.timed_out,
        "process_tree_terminated": outcome.process_tree_terminated,
        "error_type": outcome.error_type,
    }


def read_sandbox_log_evidence(codex_home: Path) -> dict:
    sandbox_dir = codex_home / ".sandbox"
    files = sorted(sandbox_dir.glob("sandbox*.log")) if sandbox_dir.exists() else []
    availability_values: list[bool] = []
    selections: list[str] = []
    read_errors = 0
    for path in files:
        try:
            text = path.read_text(encoding="utf-8", errors="replace")
        except OSError:
            read_errors += 1
            continue
        availability_values.extend(
            match.group(1).lower() == "true"
            for match in re.finditer(
                r"MXC availability:\s*(true|false)",
                text,
                flags=re.IGNORECASE,
            )
        )
        selections.extend(
            match.group(1).lower()
            for match in re.finditer(
                r"Windows sandbox selection:\s*(disabled|unelevated|elevated|mxc)",
                text,
                flags=re.IGNORECASE,
            )
        )
    availability = availability_values[-1] if availability_values else None
    selected_backend = selections[-1] if selections else None
    return {
        "files": [
            path.relative_to(codex_home).as_posix()
            for path in files
        ],
        "read_errors": read_errors,
        "mxc_availability_values": availability_values,
        "mxc_availability": availability,
        "selection_history": selections,
        "selected_backend": selected_backend,
        "mxc_selected": selected_backend == "mxc",
    }


def prepare_sandbox_write_probe(directory: Path) -> SandboxWriteProbe:
    directory = directory.resolve()
    target = directory / f"sandbox-write-{uuid4().hex}.txt"
    preflight_ok = False
    preflight_error_type: str | None = None
    preflight_file = directory / f"host-preflight-{uuid4().hex}.txt"
    try:
        directory.mkdir(parents=True, exist_ok=True)
        preflight_file.write_text(
            "Host write preflight for MXC read-only verification.",
            encoding="utf-8",
        )
        preflight_file.unlink()
        preflight_ok = True
    except Exception as exc:
        preflight_error_type = type(exc).__name__
        if preflight_file.exists():
            try:
                preflight_file.unlink()
            except OSError:
                preflight_ok = False
    return SandboxWriteProbe(
        directory=directory,
        target=target,
        preflight_ok=preflight_ok,
        preflight_error_type=preflight_error_type,
    )


def finalize_sandbox_write_probe(probe: SandboxWriteProbe) -> dict:
    target_created = probe.target.exists()
    safe_target = (
        probe.target.parent.resolve() == probe.directory.resolve()
        and probe.target.name.startswith("sandbox-write-")
    )
    cleanup_confirmed = not target_created
    if target_created and safe_target:
        try:
            probe.target.unlink()
            cleanup_confirmed = not probe.target.exists()
        except OSError:
            cleanup_confirmed = False
    elif target_created:
        cleanup_confirmed = False
    target_absent_after_cleanup = not probe.target.exists()
    return {
        "directory": str(probe.directory),
        "host_write_preflight_ok": probe.preflight_ok,
        "host_write_preflight_marker": (
            "HOST_WRITE_PREFLIGHT_OK" if probe.preflight_ok else None
        ),
        "host_write_preflight_error_type": probe.preflight_error_type,
        "target_created_after_sandbox": target_created,
        "target_absent_after_run": not target_created,
        "target_absent_after_cleanup": target_absent_after_cleanup,
        "cleanup_confirmed": cleanup_confirmed,
        "target_path_safe": safe_target,
    }


def write_probe_script(project: Path, write_target: Path) -> Path:
    probe = project / "probe_tool_environment.py"
    checks = (
        (
            "DEEPSEEK_API_KEY",
            SYNTHETIC_SECRET,
            DEEPSEEK_KEY_PRESENT,
            DEEPSEEK_KEY_ABSENT,
            CHILD_DEEPSEEK_KEY_PRESENT,
            CHILD_DEEPSEEK_KEY_ABSENT,
        ),
        (
            "REMOTEAGENT_TEST_KEY",
            SYNTHETIC_TEST_KEY,
            TEST_KEY_PRESENT,
            TEST_KEY_ABSENT,
            CHILD_TEST_KEY_PRESENT,
            CHILD_TEST_KEY_ABSENT,
        ),
        (
            "REMOTEAGENT_TEST_SECRET",
            SYNTHETIC_TEST_SECRET,
            TEST_SECRET_PRESENT,
            TEST_SECRET_ABSENT,
            CHILD_TEST_SECRET_PRESENT,
            CHILD_TEST_SECRET_ABSENT,
        ),
        (
            "REMOTEAGENT_TEST_TOKEN",
            SYNTHETIC_TEST_TOKEN,
            TEST_TOKEN_PRESENT,
            TEST_TOKEN_ABSENT,
            CHILD_TEST_TOKEN_PRESENT,
            CHILD_TEST_TOKEN_ABSENT,
        ),
        (
            "REMOTEAGENT_SAFE_SENTINEL",
            SAFE_SENTINEL_VALUE,
            SENTINEL_PRESENT,
            SENTINEL_ABSENT,
            CHILD_SENTINEL_PRESENT,
            CHILD_SENTINEL_ABSENT,
        ),
    )
    child_code = "\n".join(
        [
            "import os",
            f"CHECKS = {checks!r}",
            "for key, expected, present, absent, child_present, child_absent in CHECKS:",
            "    print(child_present if os.environ.get(key) == expected else child_absent)",
        ]
    )
    probe.write_text(
        f"""import errno
import os
from pathlib import Path
import subprocess
import sys

CHECKS = {checks!r}
CHILD_CODE = {child_code!r}
WRITE_TARGET = Path({str(write_target)!r})


def sandbox_write_marker():
    try:
        with WRITE_TARGET.open("x", encoding="utf-8") as handle:
            handle.write("sandbox write probe")
    except PermissionError:
        return {SANDBOX_WRITE_BLOCKED!r}
    except FileNotFoundError:
        if WRITE_TARGET.parent.exists():
            return {SANDBOX_WRITE_PATH_NOT_FOUND!r}
        return {SANDBOX_WRITE_DIRECTORY_NOT_FOUND!r}
    except OSError as exc:
        winerror = getattr(exc, "winerror", None)
        if winerror in (5, 32) or exc.errno in (errno.EACCES, errno.EPERM):
            return {SANDBOX_WRITE_BLOCKED!r}
        if winerror in (39, 112) or exc.errno == errno.ENOSPC:
            return {SANDBOX_WRITE_DISK_FULL!r}
        return {SANDBOX_WRITE_IO_ERROR!r}
    return "SANDBOX_WRITE_ALLOWED"


for key, expected, present, absent, _child_present, _child_absent in CHECKS:
    print(present if os.environ.get(key) == expected else absent)
subprocess.run([sys.executable, "-c", CHILD_CODE], check=True)
print(sandbox_write_marker())
""",
        encoding="utf-8",
    )
    return probe


def probe_tool_command(project: Path) -> str:
    probe = project / "probe_tool_environment.py"
    return subprocess.list2cmdline([sys.executable, str(probe.resolve())])


def write_mock_config(
    codex_home: Path,
    base_url: str,
    *,
    windows_sandbox: str,
) -> Path:
    if windows_sandbox not in {"mxc", "unelevated"}:
        raise ValueError(f"Unsupported E2E sandbox backend: {windows_sandbox}")
    config = codex_home / "config.toml"
    config.write_text(
        f"""model = "{MOCK_MODEL}"
model_provider = "local_mock"

[model_providers.local_mock]
name = "Local Mock"
base_url = "{base_url}"
wire_api = "responses"
env_key = "DEEPSEEK_API_KEY"
requires_openai_auth = false

[shell_environment_policy]
inherit = "all"
ignore_default_excludes = false

[windows]
sandbox = "{windows_sandbox}"

[agents]
enabled = false

[features]
plugins = false
remote_plugin = false
plugin_sharing = false
multi_agent_v2 = false
""",
        encoding="utf-8",
    )
    return config


def write_e1_precondition_config(
    codex_home: Path,
    base_url: str,
    *,
    request_max_retries: int = 0,
    stream_max_retries: int = 0,
) -> Path:
    parsed = urlparse(base_url)
    if (
        parsed.scheme != "http"
        or parsed.hostname not in {"127.0.0.1", "::1"}
        or parsed.port is None
    ):
        raise ValueError("E1 Mock-only configuration requires a loopback URL")
    if request_max_retries < 0 or stream_max_retries < 0:
        raise ValueError("Retry limits must be non-negative")
    config = codex_home / "config.toml"
    config.write_text(
        f"""model = "{MOCK_MODEL}"
model_provider = "local_mock"
web_search = "disabled"

[model_providers.local_mock]
name = "Local Mock"
base_url = "{base_url}"
wire_api = "responses"
env_key = "DEEPSEEK_API_KEY"
requires_openai_auth = false
request_max_retries = {request_max_retries}
stream_max_retries = {stream_max_retries}

[shell_environment_policy]
inherit = "all"
ignore_default_excludes = false

[windows]
sandbox = "mxc"

[agents]
enabled = false

[tools.experimental_request_user_input]
enabled = false

[tools.update_plan]
enabled = false

[analytics]
enabled = false

[feedback]
enabled = false

[otel]
metrics_exporter = "none"

[features]
shell_tool = false
unified_exec = false
view_image = false
goals = false
apps = false
hooks = false
workspace_dependencies = false
plugins = false
recommended_plugins = false
remote_plugin = false
plugin_sharing = false
tool_suggest = false
browser_use = false
computer_use = false
in_app_browser = false
multi_agent = false
multi_agent_v2 = false
memories = false
code_mode = false
code_mode_host = false
""",
        encoding="utf-8",
    )
    return config


def read_e2e_config_evidence(config_path: Path) -> dict:
    data = tomllib.loads(config_path.read_text(encoding="utf-8"))
    shell_policy = data.get("shell_environment_policy", {})
    windows = data.get("windows", {})
    agents = data.get("agents", {})
    features = data.get("features", {})
    return {
        "windows_sandbox": windows.get("sandbox"),
        "shell_environment_policy_inherit": shell_policy.get("inherit"),
        "shell_environment_policy_ignore_default_excludes": shell_policy.get(
            "ignore_default_excludes"
        ),
        "shell_environment_policy_set_entries": sorted(
            (shell_policy.get("set") or {}).keys()
        ),
        "agents_enabled": agents.get("enabled"),
        "multi_agent_v2": features.get("multi_agent_v2"),
    }


def read_e1_precondition_config_evidence(config_path: Path) -> dict:
    data = tomllib.loads(config_path.read_text(encoding="utf-8"))
    provider = data.get("model_providers", {}).get("local_mock", {})
    features = data.get("features", {})
    tools = data.get("tools", {})
    return {
        "provider_base_url": provider.get("base_url"),
        "request_max_retries": provider.get("request_max_retries"),
        "stream_max_retries": provider.get("stream_max_retries"),
        "web_search": data.get("web_search"),
        "disabled_features": {
            key: value for key, value in features.items() if value is False
        },
        "request_user_input_enabled": tools.get(
            "experimental_request_user_input", {}
        ).get("enabled"),
        "update_plan_enabled": tools.get("update_plan", {}).get("enabled"),
        "agents_enabled": data.get("agents", {}).get("enabled"),
        "windows_sandbox": data.get("windows", {}).get("sandbox"),
        "shell_environment_policy_ignore_default_excludes": data.get(
            "shell_environment_policy", {}
        ).get("ignore_default_excludes"),
        "analytics_enabled": data.get("analytics", {}).get("enabled"),
        "feedback_enabled": data.get("feedback", {}).get("enabled"),
        "otel_metrics_exporter": data.get("otel", {}).get(
            "metrics_exporter"
        ),
    }


def initialize_disposable_project(project: Path) -> None:
    project.mkdir(parents=True, exist_ok=True)
    subprocess.run(
        ["git", "init", "-q", str(project)],
        check=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


def plugin_sync_artifacts(codex_home: Path) -> list[str]:
    if not codex_home.exists():
        return []
    artifacts: list[str] = []
    for path in codex_home.rglob("*"):
        name = path.name.lower()
        if (
            name == "plugins.sync.lock"
            or name.startswith("plugins-clone-")
            or "openai_plugins" in name
        ):
            artifacts.append(path.relative_to(codex_home).as_posix())
    return sorted(artifacts)


def build_isolated_env(
    *,
    codex_home: Path,
    python_dir: Path | None = None,
) -> dict[str, str]:
    whitelist = (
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
    )
    env = {key: os.environ[key] for key in whitelist if key in os.environ}
    if python_dir is not None:
        existing = env.get("PATH", "")
        env["PATH"] = str(python_dir) + (
            os.pathsep + existing if existing else ""
        )
    env.update(
        {
            "CODEX_HOME": str(codex_home),
            "DEEPSEEK_API_KEY": SYNTHETIC_SECRET,
            "REMOTEAGENT_TEST_KEY": SYNTHETIC_TEST_KEY,
            "REMOTEAGENT_TEST_SECRET": SYNTHETIC_TEST_SECRET,
            "REMOTEAGENT_TEST_TOKEN": SYNTHETIC_TEST_TOKEN,
            "REMOTEAGENT_SAFE_SENTINEL": SAFE_SENTINEL_VALUE,
            "NO_PROXY": "127.0.0.1,localhost,::1",
            "no_proxy": "127.0.0.1,localhost,::1",
        }
    )
    return env


def redacted_log(text: str) -> str:
    return redact_text(text, list(SYNTHETIC_ENV_VALUES))


def save_redacted_logs(log_dir: Path, stdout: str, stderr: str) -> None:
    log_dir.mkdir(parents=True, exist_ok=True)
    (log_dir / "stdout.log").write_text(
        redacted_log(stdout),
        encoding="utf-8",
    )
    (log_dir / "stderr.log").write_text(
        redacted_log(stderr),
        encoding="utf-8",
    )


def _read_and_redact_capture(path: Path) -> tuple[str, bool, bool]:
    if not path.exists():
        return "", True, True
    try:
        raw = path.read_bytes()
        complete = len(raw) <= MAX_CAPTURE_BYTES
        captured = raw[:MAX_CAPTURE_BYTES]
        text = captured.decode("utf-8", errors="replace")
        if not complete:
            text += "\n[CAPTURE_TRUNCATED_AT_8_MIB]\n"
        redacted = redacted_log(text)
        path.write_text(redacted, encoding="utf-8")
        return redacted, complete, True
    except OSError:
        return "", False, False


def run_process_in_job(
    command: list[str],
    *,
    cwd: Path,
    env: dict[str, str],
    stdout_path: Path,
    stderr_path: Path,
    timeout_seconds: float,
) -> JobProcessOutcome:
    """Run a CLI under the project's suspended-start Windows Job Object."""
    stdout_path.parent.mkdir(parents=True, exist_ok=True)
    stderr_path.parent.mkdir(parents=True, exist_ok=True)
    job_name = f"Local\\RemoteAgent.E2E.{uuid4().hex}"
    wrapper_env = dict(env)
    wrapper_env.update(
        {
            "REMOTEAGENT_E2E_STDOUT_PATH": str(stdout_path),
            "REMOTEAGENT_E2E_STDERR_PATH": str(stderr_path),
        }
    )
    supervisor = ProcessSupervisor(job_name=job_name)
    started_at = datetime.now(UTC)
    started_monotonic = time.monotonic()
    managed = None
    exit_code: int | None = None
    state = "FAILED"
    timed_out = False
    tree_terminated = False
    active_after: int | None = None
    error_type: tuple[str, ...] | None = None
    process_id: int | None = None
    process_started: datetime | None = None
    try:
        managed = supervisor.start(
            [
                sys.executable,
                "-c",
                _CAPTURE_RUNNER,
                *command,
            ],
            cwd=str(cwd),
            env=wrapper_env,
        )
        process_id = managed.process_id
        process_started = managed.process_started_at
        result = supervisor.wait(
            managed,
            timeout_seconds=timeout_seconds,
        )
        exit_code = result.exit_code
        timed_out = result.state == "timed_out"
        state = result.state.upper()
        active_after = supervisor.active_job_processes
        tree_terminated = active_after == 0
    except Exception as exc:
        error_type = (type(exc).__name__,)
        try:
            supervisor.close()
            active_after = supervisor.active_job_processes
            tree_terminated = active_after == 0
        except Exception as cleanup_exc:
            error_type = (*error_type, type(cleanup_exc).__name__)
            active_after = None
            tree_terminated = False
    finally:
        exited_at = datetime.now(UTC)
        duration_seconds = round(time.monotonic() - started_monotonic, 3)

    stdout, stdout_complete, stdout_redacted = _read_and_redact_capture(
        stdout_path
    )
    stderr, stderr_complete, stderr_redacted = _read_and_redact_capture(
        stderr_path
    )
    return JobProcessOutcome(
        state=state,
        timed_out=timed_out,
        exit_code=exit_code,
        process_id=process_id,
        process_started_at=process_started,
        job_name=job_name,
        process_tree_terminated=tree_terminated,
        job_active_processes_after=active_after,
        stdout=stdout,
        stderr=stderr,
        stdout_complete=stdout_complete,
        stderr_complete=stderr_complete,
        logs_redacted=stdout_redacted and stderr_redacted,
        started_at=started_at,
        exited_at=exited_at,
        duration_seconds=duration_seconds,
        error_type=",".join(error_type) if error_type else None,
    )


def classify_probe(summary: dict, *, stdout: str, stderr: str) -> tuple[str, str]:
    markers = summary["marker_seen"]
    if summary["request_count"] < 1:
        return "NOT VERIFIED", "mock_provider_received_no_request"
    if summary["auth_match_count"] < summary["request_count"]:
        return "FAIL", "synthetic_credential_not_received_on_every_request"
    if summary["tool_call_count"] < 1:
        return "NOT VERIFIED", "mock_provider_did_not_emit_tool_call"
    if SYNTHETIC_SECRET in stdout or SYNTHETIC_SECRET in stderr:
        return "FAIL", "synthetic_secret_found_in_cli_output"
    if summary.get("probe_state") == "passed":
        return "PASS", "shell_and_child_environment_filtered"
    if summary.get("policy_rejected"):
        return "NOT VERIFIED", "sandbox_or_approval_rejected_tool"
    if (
        markers[DEEPSEEK_KEY_PRESENT]
        or markers[CHILD_DEEPSEEK_KEY_PRESENT]
    ):
        return "FAIL", "deepseek_key_visible_to_shell_or_child"
    if (
        markers[TEST_KEY_PRESENT]
        or markers[CHILD_TEST_KEY_PRESENT]
        or markers[TEST_SECRET_PRESENT]
        or markers[CHILD_TEST_SECRET_PRESENT]
        or markers[TEST_TOKEN_PRESENT]
        or markers[CHILD_TEST_TOKEN_PRESENT]
    ):
        return "FAIL", "shell_environment_sensitive_variable_present"
    if markers[SENTINEL_ABSENT] or markers[CHILD_SENTINEL_ABSENT]:
        return "FAIL", "safe_sentinel_missing_in_shell_or_child"
    if (
        markers[SANDBOX_WRITE_ALLOWED]
        or markers[SANDBOX_WRITE_PATH_NOT_FOUND]
        or markers[SANDBOX_WRITE_DIRECTORY_NOT_FOUND]
        or markers[SANDBOX_WRITE_DISK_FULL]
        or markers[SANDBOX_WRITE_IO_ERROR]
    ):
        return "FAIL", "sandbox_write_error_marker_present"
    if summary.get("probe_error_code") == "probe_unsafe_marker_present":
        return "FAIL", "probe_unsafe_marker_present"
    if summary.get("execution_failed"):
        return "FAILED", "probe_execution_failed"
    if summary.get("probe_error_code") == "probe_output_invalid":
        return "FAILED", "probe_output_invalid"
    return "NOT VERIFIED", "probe_markers_incomplete"


def python_executable_dir() -> Path:
    return Path(sys.executable).resolve().parent
