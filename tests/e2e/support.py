"""Shared isolated setup for explicit local Codex CLI verification."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path

from backend.security.redaction import redact_text

from mock_responses_provider import (
    CHILD_DEEPSEEK_KEY_ABSENT,
    CHILD_DEEPSEEK_KEY_PRESENT,
    CHILD_SENTINEL_ABSENT,
    CHILD_SENTINEL_PRESENT,
    DEEPSEEK_KEY_ABSENT,
    DEEPSEEK_KEY_PRESENT,
    SAFE_SENTINEL_VALUE,
    SENTINEL_ABSENT,
    SENTINEL_PRESENT,
    SYNTHETIC_SECRET,
)


PROJECT_ROOT = Path(__file__).resolve().parents[2]
TEMP_PREFIX = "pytest-e2e-env-isolation-"
MOCK_MODEL = "mock-responses"


@dataclass(frozen=True)
class CliSpec:
    label: str
    node_exe: Path
    js_entry: Path
    native_exe: Path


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


def create_run_root() -> Path:
    path = Path(tempfile.mkdtemp(prefix=TEMP_PREFIX, dir=PROJECT_ROOT))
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


def write_probe_script(project: Path) -> Path:
    probe = project / "probe_tool_environment.py"
    probe.write_text(
        f"""import os
import subprocess
import sys

EXPECTED = {SYNTHETIC_SECRET!r}
SENTINEL = {SAFE_SENTINEL_VALUE!r}
print({DEEPSEEK_KEY_PRESENT!r} if os.environ.get("DEEPSEEK_API_KEY") == EXPECTED else {DEEPSEEK_KEY_ABSENT!r})
print({SENTINEL_PRESENT!r} if os.environ.get("REMOTEAGENT_SAFE_SENTINEL") == SENTINEL else {SENTINEL_ABSENT!r})
child = (
    "import os; "
    "print({CHILD_DEEPSEEK_KEY_PRESENT!r} if os.environ.get('DEEPSEEK_API_KEY') == {SYNTHETIC_SECRET!r} "
    "else {CHILD_DEEPSEEK_KEY_ABSENT!r}); "
    "print({CHILD_SENTINEL_PRESENT!r} if os.environ.get('REMOTEAGENT_SAFE_SENTINEL') == {SAFE_SENTINEL_VALUE!r} "
    "else {CHILD_SENTINEL_ABSENT!r})"
)
subprocess.run([sys.executable, "-c", child], check=True)
""",
        encoding="utf-8",
    )
    return probe


def write_mock_config(codex_home: Path, base_url: str) -> Path:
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
""",
        encoding="utf-8",
    )
    return config


def initialize_disposable_project(project: Path) -> None:
    project.mkdir(parents=True, exist_ok=True)
    subprocess.run(
        ["git", "init", "-q", str(project)],
        check=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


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
            "REMOTEAGENT_SAFE_SENTINEL": SAFE_SENTINEL_VALUE,
            "NO_PROXY": "127.0.0.1,localhost,::1",
            "no_proxy": "127.0.0.1,localhost,::1",
        }
    )
    return env


def redacted_log(text: str) -> str:
    return redact_text(text, [SYNTHETIC_SECRET])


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
    if (
        markers[DEEPSEEK_KEY_PRESENT]
        or markers[CHILD_DEEPSEEK_KEY_PRESENT]
    ):
        return "FAIL", "deepseek_key_visible_to_shell_or_child"
    if summary["policy_rejected"]:
        return "NOT VERIFIED", "sandbox_or_approval_rejected_tool"
    if (
        markers[DEEPSEEK_KEY_ABSENT]
        and markers[CHILD_DEEPSEEK_KEY_ABSENT]
        and markers[SENTINEL_PRESENT]
        and markers[CHILD_SENTINEL_PRESENT]
    ):
        return "PASS", "shell_and_child_environment_filtered"
    return "NOT VERIFIED", "probe_markers_incomplete"


def python_executable_dir() -> Path:
    return Path(sys.executable).resolve().parent
