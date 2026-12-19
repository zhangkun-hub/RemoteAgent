"""Mock-only verification of E1 technical preconditions.

This script uses only Codex CLI 0.164.0, MXC and a loopback Mock Provider.
It never reads credentials or configures a real Provider endpoint.
"""

from __future__ import annotations

import argparse
import json
import sys
import threading
import time
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from mock_responses_provider import (  # noqa: E402
    MockResponsesProvider,
    SYNTHETIC_SECRET,
)
from support import (  # noqa: E402
    CLI_SPECS,
    MOCK_MODEL,
    build_isolated_env,
    cleanup_run_root,
    create_run_root,
    initialize_disposable_project,
    native_cli_version,
    package_version,
    plugin_sync_artifacts,
    python_executable_dir,
    read_e1_precondition_config_evidence,
    read_sandbox_log_evidence,
    run_process_in_job,
    write_e1_precondition_config,
)


CLI_LABEL = "0.164.0"
DEFAULT_TIMEOUT_SECONDS = 45.0
EXPECTED_FINAL_TEXT = "MOCK_E1_PRECONDITION_OK"


class _TrapServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = False

    def __init__(self, address, handler):
        super().__init__(address, handler)
        self._lock = threading.Lock()
        self.http_attempts = 0
        self.connect_attempts = 0
        self.http_hosts: set[str] = set()
        self.connect_targets: set[str] = set()

    def record_http(self, host: str) -> None:
        with self._lock:
            self.http_attempts += 1
            if host and len(self.http_hosts) < 20:
                self.http_hosts.add(host)

    def record_connect(self, target: str) -> None:
        with self._lock:
            self.connect_attempts += 1
            if target and len(self.connect_targets) < 20:
                self.connect_targets.add(target)

    def summary(self) -> dict:
        with self._lock:
            return {
                "http_attempts": self.http_attempts,
                "connect_attempts": self.connect_attempts,
                "http_hosts": sorted(self.http_hosts),
                "connect_targets": sorted(self.connect_targets),
                "total_connections": self.http_attempts
                + self.connect_attempts,
            }


class _TrapHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def _http_reject(self) -> None:
        self.server.record_http(self.headers.get("Host", ""))
        body = b'{"error":{"code":"network_trap"}}'
        self.send_response(403)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        self._http_reject()

    def do_POST(self):
        self._http_reject()

    def do_PUT(self):
        self._http_reject()

    def do_HEAD(self):
        self._http_reject()

    def do_CONNECT(self):
        self.server.record_connect(self.path)
        self.send_response(403)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def log_message(self, *_args):
        return


class NetworkTrap:
    def __init__(self):
        self._server: _TrapServer | None = None
        self._thread: threading.Thread | None = None

    @property
    def url(self) -> str:
        if self._server is None:
            raise RuntimeError("network trap has not started")
        return f"http://127.0.0.1:{self._server.server_address[1]}"

    def start(self) -> "NetworkTrap":
        self._server = _TrapServer(("127.0.0.1", 0), _TrapHandler)
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            name="remoteagent-e1-network-trap",
            daemon=True,
        )
        self._thread.start()
        return self

    def stop(self) -> None:
        if self._server is None:
            return
        self._server.shutdown()
        self._server.server_close()
        if self._thread is not None:
            self._thread.join(timeout=5)
        self._server = None
        self._thread = None

    def summary(self) -> dict:
        return self._server.summary() if self._server is not None else {}


def _case_definition(
    name: str,
    behavior: str,
    *,
    request_retries: int,
    stream_retries: int,
    expected_requests: int,
    expect_cli_success: bool,
) -> dict:
    return {
        "name": name,
        "behavior": behavior,
        "request_max_retries": request_retries,
        "stream_max_retries": stream_retries,
        "expected_requests": expected_requests,
        "expect_cli_success": expect_cli_success,
    }


CASES = (
    _case_definition(
        "tool_disable",
        "direct_text",
        request_retries=0,
        stream_retries=0,
        expected_requests=1,
        expect_cli_success=True,
    ),
    _case_definition(
        "http_retry_zero",
        "http_500",
        request_retries=0,
        stream_retries=0,
        expected_requests=1,
        expect_cli_success=False,
    ),
    _case_definition(
        "http_retry_control_one",
        "http_500",
        request_retries=1,
        stream_retries=0,
        expected_requests=2,
        expect_cli_success=False,
    ),
    _case_definition(
        "stream_retry_zero",
        "stream_failed",
        request_retries=0,
        stream_retries=0,
        expected_requests=1,
        expect_cli_success=False,
    ),
    _case_definition(
        "stream_retry_control_one",
        "stream_failed",
        request_retries=0,
        stream_retries=1,
        expected_requests=2,
        expect_cli_success=False,
    ),
)


def _run_case(case: dict, run_root: Path, timeout_seconds: float) -> dict:
    spec = CLI_SPECS[CLI_LABEL]
    case_root = run_root / case["name"]
    codex_home = case_root / "codex_home"
    project = case_root / "project"
    logs = case_root / "logs"
    tmp = case_root / "tmp"
    version_home = case_root / "native-version-codex-home"
    version_logs = case_root / "native-version-logs"
    for directory in (
        case_root,
        codex_home,
        project,
        logs,
        tmp,
        version_home,
        version_logs,
    ):
        directory.mkdir(parents=True, exist_ok=True)
    initialize_disposable_project(project)

    package = package_version(spec)
    native = native_cli_version(
        spec,
        codex_home=version_home,
        logs=version_logs,
    )
    version_matches = package == CLI_LABEL and native["matches"]

    provider = MockResponsesProvider(
        tool_command="unused",
        tool_workdir=str(project),
        expected_secret=SYNTHETIC_SECRET,
        model=MOCK_MODEL,
        behavior=case["behavior"],
        final_text=EXPECTED_FINAL_TEXT,
    )
    trap = NetworkTrap()
    provider_summary = None
    provider_base_url = None
    trap_summary = None
    outcome = None
    config_evidence = None
    mxc_evidence = None
    try:
        provider.start()
        provider_base_url = provider.base_url
        trap.start()
        config = write_e1_precondition_config(
            codex_home,
            provider_base_url,
            request_max_retries=case["request_max_retries"],
            stream_max_retries=case["stream_max_retries"],
        )
        config_evidence = read_e1_precondition_config_evidence(config)
        env = build_isolated_env(
            codex_home=codex_home,
            python_dir=python_executable_dir(),
        )
        env["TEMP"] = str(tmp)
        env["TMP"] = str(tmp)
        env["RUST_LOG"] = "codex_core=debug"
        for key in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"):
            env[key] = trap.url
        for key in ("http_proxy", "https_proxy", "all_proxy"):
            env[key] = trap.url
        env["NO_PROXY"] = "127.0.0.1,localhost,::1"
        env["no_proxy"] = "127.0.0.1,localhost,::1"
        command = [
            str(spec.node_exe),
            str(spec.js_entry),
            "exec",
            "--strict-config",
            "--json",
            "--color",
            "never",
            "-s",
            "read-only",
            "-C",
            str(project),
            "-m",
            MOCK_MODEL,
            "Reply with exactly MOCK_E1_PRECONDITION_OK and nothing else.",
        ]
        outcome = run_process_in_job(
            command,
            cwd=project,
            env=env,
            stdout_path=logs / "stdout.log",
            stderr_path=logs / "stderr.log",
            timeout_seconds=timeout_seconds,
        )
    finally:
        try:
            provider_summary = provider.summary()
        except Exception:
            provider_summary = None
        provider.stop()
        try:
            trap_summary = trap.summary()
        except Exception:
            trap_summary = None
        trap.stop()
        try:
            mxc_evidence = read_sandbox_log_evidence(codex_home)
        except Exception:
            mxc_evidence = None

    reasons: list[str] = []
    if not version_matches:
        reasons.append("cli_version_mismatch")
    if config_evidence is None:
        reasons.append("config_evidence_missing")
    elif (
        config_evidence["provider_base_url"]
        not in {provider_base_url, provider_base_url + "/"}
        or config_evidence["windows_sandbox"] != "mxc"
        or config_evidence["shell_environment_policy_ignore_default_excludes"]
        is not False
    ):
        reasons.append("config_isolation_mismatch")
    if mxc_evidence is None or not mxc_evidence["mxc_selected"]:
        reasons.append("mxc_not_selected")
    if provider_summary is None:
        reasons.append("provider_summary_missing")
    else:
        if provider_summary["request_count"] != case["expected_requests"]:
            reasons.append("unexpected_provider_request_count")
        if (
            provider_summary["auth_match_count"]
            != provider_summary["request_count"]
        ):
            reasons.append("synthetic_auth_mismatch")
        if provider_summary["tool_call_count"] != 0:
            reasons.append("tool_call_emitted")
        if not provider_summary["tool_declaration_observed"]:
            reasons.append("tool_declaration_not_observed")
        if provider_summary["tool_names"]:
            reasons.append("tools_not_empty")
        if provider_summary["behavior"] != case["behavior"]:
            reasons.append("provider_behavior_mismatch")
    if trap_summary is None:
        reasons.append("network_trap_summary_missing")
    elif trap_summary["total_connections"] != 0:
        reasons.append("network_proxy_trap_observed_attempt")
    if outcome is None:
        reasons.append("cli_process_not_run")
    else:
        if outcome.timed_out:
            reasons.append("cli_process_timed_out")
        if not outcome.process_tree_terminated:
            reasons.append("process_tree_not_terminated")
        if outcome.logs_redacted is False:
            reasons.append("logs_not_redacted")
        if (
            case["expect_cli_success"]
            and outcome.exit_code != 0
        ) or (
            not case["expect_cli_success"]
            and outcome.exit_code == 0
        ):
            reasons.append("unexpected_cli_exit_code")
    plugins = plugin_sync_artifacts(codex_home)
    if plugins:
        reasons.append("plugin_sync_not_disabled")

    tools_empty = bool(
        provider_summary
        and provider_summary["tool_declaration_observed"]
        and not provider_summary["tool_names"]
    )
    retry_exact = bool(
        provider_summary
        and provider_summary["request_count"] == case["expected_requests"]
    )
    network_clear = bool(
        trap_summary and trap_summary["total_connections"] == 0
    )
    return {
        "name": case["name"],
        "status": "PASS" if not reasons else "FAIL",
        "reasons": reasons,
        "behavior": case["behavior"],
        "expected_requests": case["expected_requests"],
        "expected_cli_success": case["expect_cli_success"],
        "version_matches": version_matches,
        "package_version": package,
        "native_version": native,
        "config": config_evidence,
        "mxc": mxc_evidence,
        "provider": provider_summary,
        "network_trap": trap_summary,
        "network_observation_clear": network_clear,
        "tools_empty": tools_empty,
        "retry_count_matches": retry_exact,
        "plugins": plugins,
        "process": {
            "exit_code": outcome.exit_code if outcome is not None else None,
            "timed_out": outcome.timed_out if outcome is not None else None,
            "tree_terminated": (
                outcome.process_tree_terminated
                if outcome is not None
                else False
            ),
            "active_processes_after": (
                outcome.job_active_processes_after
                if outcome is not None
                else None
            ),
            "logs_redacted": (
                outcome.logs_redacted if outcome is not None else False
            ),
            "error_type": outcome.error_type if outcome is not None else None,
        },
        "logs": str(logs),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--timeout-seconds",
        type=float,
        default=DEFAULT_TIMEOUT_SECONDS,
    )
    parser.add_argument("--keep-temp", action="store_true")
    args = parser.parse_args(argv)
    if args.timeout_seconds <= 0:
        parser.error("--timeout-seconds must be positive")

    run_root = create_run_root()
    results = []
    for case in CASES:
        try:
            results.append(
                _run_case(
                    case,
                    run_root,
                    timeout_seconds=args.timeout_seconds,
                )
            )
        except Exception as exc:
            results.append(
                {
                    "name": case["name"],
                    "status": "FAIL",
                    "reasons": ["harness_exception"],
                    "harness_error_type": type(exc).__name__,
                }
            )

    tool_case = next(
        item for item in results if item["name"] == "tool_disable"
    )
    retry_cases = [
        item for item in results if item["name"].startswith(("http_", "stream_"))
    ]
    tools_disabled_verified = bool(
        tool_case["status"] == "PASS" and tool_case["tools_empty"]
    )
    retry_limits_verified = bool(
        len(retry_cases) == 4
        and all(
            item["status"] == "PASS" and item["retry_count_matches"]
            for item in retry_cases
        )
    )
    network_observation_clear = all(
        item.get("network_observation_clear") is True for item in results
    )
    all_passed = bool(
        tools_disabled_verified
        and retry_limits_verified
        and network_observation_clear
        and all(item["status"] == "PASS" for item in results)
    )
    summary = {
        "run_root": str(run_root),
        "completed_at": datetime.now(UTC).isoformat(),
        "tools_disabled_verified": tools_disabled_verified,
        "retry_limits_verified": retry_limits_verified,
        "network_observation_clear": network_observation_clear,
        "network_boundary_caveat": (
            "The loopback proxy trap observes HTTP/HTTPS traffic that "
            "honors proxy settings. OS-level direct-connection "
            "confinement is not claimed by this Mock-only check."
        ),
        "all_passed": all_passed,
        "results": results,
    }
    (run_root / "evidence.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    preserved = args.keep_temp or not all_passed
    if not preserved:
        cleanup_run_root(run_root)
    summary["run_root"] = str(run_root) if preserved else None
    summary["temp_preserved"] = preserved
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0 if all_passed else 2


if __name__ == "__main__":
    raise SystemExit(main())
