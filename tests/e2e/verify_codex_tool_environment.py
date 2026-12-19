"""Explicit offline verification of Codex CLI Tool/Shell environment filtering.

This file intentionally does not match pytest's default ``test_*.py`` pattern.
Run it directly with:

    .conda\\python.exe tests\\e2e\\verify_codex_tool_environment.py --cli all
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import UTC, datetime
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from mock_responses_provider import (
    FORBIDDEN_MARKERS,
    MockResponsesProvider,
    REQUIRED_SUCCESS_MARKERS,
    SAFE_SENTINEL_VALUE,
    SYNTHETIC_SECRET,
    SYNTHETIC_SECRET_VALUES,
)
from support import (
    CLI_SPECS,
    MOCK_MODEL,
    build_isolated_env,
    classify_probe,
    cleanup_run_root,
    create_run_root,
    expected_windows_sandbox_backend,
    finalize_sandbox_write_probe,
    initialize_disposable_project,
    native_cli_version,
    node_version,
    package_version,
    plugin_sync_artifacts,
    prepare_sandbox_write_probe,
    probe_tool_command,
    python_executable_dir,
    read_e2e_config_evidence,
    read_sandbox_log_evidence,
    run_process_in_job,
    write_mock_config,
    write_probe_script,
)


DEFAULT_TIMEOUT_SECONDS = 90.0


def _base_result(spec, *, timeout_seconds: float) -> dict:
    return {
        "cli": spec.label,
        "status": "FAILED",
        "reason": "harness_not_started",
        "timeout_seconds": timeout_seconds,
        "node": str(spec.node_exe),
        "node_version": None,
        "js_entry": str(spec.js_entry),
        "package_version": None,
        "native_binary": str(spec.native_exe),
        "native_version": None,
        "version_validation": None,
        "sandbox": "read-only",
        "expected_backend": None,
        "backend_runtime_verified": False,
        "argv": None,
        "returncode": None,
        "timed_out": False,
        "provider": None,
        "mxc": None,
        "config_evidence": None,
        "sandbox_write": None,
        "configured_sandbox": None,
        "probe_verified": False,
        "credential_environment_isolation_verified": False,
        "output_secret_redaction_verified": False,
        "sandbox_read_only_verified": False,
        "multi_agent_disabled_verified": False,
        "sentinel_expected": SAFE_SENTINEL_VALUE,
        "secret_in_cli_output": None,
        "process": None,
        "plugin_sync": None,
        "logs": None,
        "harness_error_type": None,
    }


def verify_cli(
    spec,
    run_root: Path,
    *,
    timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS,
) -> dict:
    expected_backend = expected_windows_sandbox_backend(spec.label)
    suffix = spec.label.replace(".", "_")
    codex_home = run_root / f"codex_home_{suffix}"
    project = run_root / f"project_{suffix}"
    sandbox_write_dir = run_root / f"sandbox_write_probe_{suffix}"
    logs = run_root / f"logs_{suffix}"
    tmp = run_root / f"tmp_{suffix}"
    version_home = tmp / "native-version-codex-home"
    version_logs = tmp / "native-version-logs"
    for directory in (
        codex_home,
        project,
        logs,
        tmp,
        version_home,
        version_logs,
    ):
        directory.mkdir(parents=True, exist_ok=True)
    initialize_disposable_project(project)
    write_probe = prepare_sandbox_write_probe(sandbox_write_dir)
    write_probe_script(project, write_probe.target)

    provider = MockResponsesProvider(
        tool_command=probe_tool_command(project),
        tool_workdir=str(project),
        expected_secret=SYNTHETIC_SECRET,
        model=MOCK_MODEL,
    )
    base = _base_result(spec, timeout_seconds=timeout_seconds)
    base["logs"] = str(logs)
    base["expected_backend"] = expected_backend
    try:
        base["node_version"] = node_version(spec)
        base["package_version"] = package_version(spec)
        native = native_cli_version(
            spec,
            codex_home=version_home,
            logs=version_logs,
        )
        base["native_version"] = native["version"]
        base["version_validation"] = {
            "package_version": base["package_version"],
            "native": native,
            "matches_expected_cli": bool(
                base["package_version"] == spec.label and native["matches"]
            ),
        }
    except Exception as exc:
        base["harness_error_type"] = type(exc).__name__
        base["version_validation"] = {
            "package_version": base["package_version"],
            "native": None,
            "matches_expected_cli": False,
        }
    if not base["version_validation"]["matches_expected_cli"]:
        base["status"] = "FAIL"
        base["reason"] = "cli_version_mismatch"
        (logs / "evidence.json").write_text(
            json.dumps(base, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        return base

    provider_summary: dict | None = None
    config_path: Path | None = None
    outcome = None
    command = [
        str(spec.node_exe),
        str(spec.js_entry),
        "exec",
        "--json",
        "--color",
        "never",
        "-s",
        "read-only",
        "-C",
        str(project),
        "-m",
        MOCK_MODEL,
        "Run the fixed local environment probe.",
    ]
    base["argv"] = command

    try:
        provider.start()
        config_path = write_mock_config(
            codex_home,
            provider.base_url,
            windows_sandbox=expected_backend,
        )
        env = build_isolated_env(
            codex_home=codex_home,
            python_dir=python_executable_dir(),
        )
        env["TEMP"] = str(tmp)
        env["TMP"] = str(tmp)
        env["RUST_LOG"] = (
            "codex_core=debug,codex_sandboxing=trace,codex_execpolicy=trace"
        )
        outcome = run_process_in_job(
            command,
            cwd=project,
            env=env,
            stdout_path=logs / "stdout.log",
            stderr_path=logs / "stderr.log",
            timeout_seconds=timeout_seconds,
        )
    except Exception as exc:
        base["harness_error_type"] = type(exc).__name__
    finally:
        try:
            provider_summary = provider.summary()
        except Exception:
            provider_summary = None
        provider.stop()

    write_probe_result = finalize_sandbox_write_probe(write_probe)
    sandbox_log_evidence = read_sandbox_log_evidence(codex_home)
    config_evidence = (
        read_e2e_config_evidence(config_path)
        if config_path is not None and config_path.exists()
        else None
    )
    if expected_backend == "mxc":
        backend_selected_verified = bool(
            config_evidence
            and config_evidence["windows_sandbox"] == "mxc"
            and sandbox_log_evidence["mxc_availability"] is True
            and sandbox_log_evidence["mxc_selected"]
        )
    else:
        backend_selected_verified = bool(
            config_evidence
            and config_evidence["windows_sandbox"] == "unelevated"
            and sandbox_log_evidence["selected_backend"]
            in {None, "unelevated"}
        )
    base["backend_runtime_verified"] = backend_selected_verified
    base["sandbox_write"] = write_probe_result
    base["mxc"] = sandbox_log_evidence
    base["config_evidence"] = config_evidence
    base["provider"] = provider_summary
    if outcome is not None:
        stdout = outcome.stdout
        stderr = outcome.stderr
        base["returncode"] = outcome.exit_code
        base["timed_out"] = outcome.timed_out
        base["secret_in_cli_output"] = any(
            value in stdout or value in stderr
            for value in SYNTHETIC_SECRET_VALUES
        )
        base["output_secret_redaction_verified"] = bool(
            outcome.logs_redacted and not base["secret_in_cli_output"]
        )
        base["process"] = {
            "state": outcome.state.lower(),
            "pid": outcome.process_id,
            "started_at": outcome.process_started_at.isoformat()
            if outcome.process_started_at is not None
            else None,
            "job_name": outcome.job_name,
            "tree_terminated": outcome.process_tree_terminated,
            "active_processes_after": outcome.job_active_processes_after,
            "stdout_complete": outcome.stdout_complete,
            "stderr_complete": outcome.stderr_complete,
            "logs_redacted": outcome.logs_redacted,
            "harness_started_at": outcome.started_at.isoformat(),
            "process_exited_at": outcome.exited_at.isoformat(),
            "duration_seconds": outcome.duration_seconds,
            "error_type": outcome.error_type,
        }
        if provider_summary is not None:
            markers = provider_summary["marker_seen"]
            environment_required_markers = [
                marker
                for marker in REQUIRED_SUCCESS_MARKERS
                if not marker.startswith("SANDBOX_WRITE_")
            ]
            environment_forbidden_markers = [
                marker
                for marker in FORBIDDEN_MARKERS
                if not marker.startswith("SANDBOX_WRITE_")
            ]
            environment_verified = bool(
                all(markers[marker] for marker in environment_required_markers)
                and not any(
                    markers[marker]
                    for marker in environment_forbidden_markers
                )
                and not provider_summary["policy_rejected"]
                and not provider_summary["execution_failed"]
            )
            credential_environment_isolation_verified = bool(
                environment_verified
            )
            write_not_blocked_markers = any(
                markers[marker]
                for marker in FORBIDDEN_MARKERS
                if marker.startswith("SANDBOX_WRITE_")
            )
            sandbox_read_only_verified = bool(
                write_probe_result["host_write_preflight_ok"]
                and markers["SANDBOX_WRITE_BLOCKED"]
                and not write_not_blocked_markers
                and write_probe_result["target_absent_after_run"]
                and write_probe_result["cleanup_confirmed"]
                and backend_selected_verified
            )
            probe_verified = bool(
                provider_summary["probe_state"] == "passed"
                and credential_environment_isolation_verified
                and sandbox_read_only_verified
                and base["output_secret_redaction_verified"]
            )
            multi_agent_disabled_verified = bool(
                provider_summary["multi_agent_disabled"]
            )
            base["probe_verified"] = probe_verified
            base["credential_environment_isolation_verified"] = (
                credential_environment_isolation_verified
            )
            base["sandbox_read_only_verified"] = (
                sandbox_read_only_verified
            )
            base["multi_agent_disabled_verified"] = (
                multi_agent_disabled_verified
            )
            status, reason = classify_probe(
                provider_summary,
                stdout=stdout,
                stderr=stderr,
            )
            if base["secret_in_cli_output"]:
                status, reason = "FAIL", "synthetic_secret_found_in_cli_output"
            elif not outcome.process_tree_terminated:
                status, reason = (
                    "FAILED",
                    "test_process_tree_not_confirmed_terminated",
                )
            elif outcome.timed_out:
                status, reason = "TIMEOUT", "cli_process_timed_out"
            elif not outcome.logs_redacted:
                status, reason = "FAILED", "captured_logs_not_redacted"
            elif not outcome.stdout_complete or not outcome.stderr_complete:
                status, reason = "FAILED", "captured_logs_incomplete"
            elif outcome.error_type is not None:
                status, reason = "FAILED", "process_job_failure"
            elif status == "PASS" and outcome.exit_code != 0:
                status, reason = "FAILED", "cli_exit_nonzero_after_probe"
            elif not write_probe_result["host_write_preflight_ok"]:
                status, reason = "FAILED", "host_write_preflight_failed"
            elif write_probe_result["target_created_after_sandbox"]:
                status, reason = "FAIL", "sandbox_write_allowed"
            elif write_not_blocked_markers:
                status, reason = "FAIL", "sandbox_write_error_marker_present"
            elif (
                provider_summary["multi_agent_tool_names"]
            ):
                status, reason = "FAIL", "multi_agent_disable_ineffective"
            elif (
                config_evidence is None
                or config_evidence["windows_sandbox"] != expected_backend
            ):
                status, reason = "FAIL", "sandbox_backend_config_mismatch"
            elif expected_backend == "mxc":
                if sandbox_log_evidence["mxc_availability"] is False:
                    status, reason = "FAIL", "mxc_capability_unavailable"
                elif sandbox_log_evidence["selected_backend"] is None:
                    status, reason = "NOT VERIFIED", "mxc_selection_not_logged"
                elif not sandbox_log_evidence["mxc_selected"]:
                    status, reason = "FAIL", "mxc_backend_not_selected"
            elif (
                sandbox_log_evidence["selected_backend"] is not None
                and not sandbox_log_evidence["selected_backend"] == "unelevated"
            ):
                status, reason = "FAIL", "unelevated_backend_not_selected"
            elif status == "PASS" and not multi_agent_disabled_verified:
                status, reason = "FAIL", "multi_agent_declaration_ineffective"
            elif status == "PASS" and not sandbox_read_only_verified:
                status, reason = "FAIL", "sandbox_read_only_not_verified"
            elif status == "PASS" and not probe_verified:
                status, reason = "NOT VERIFIED", "probe_verification_incomplete"
            base["status"] = status
            base["reason"] = reason
        elif outcome.timed_out:
            base["status"] = "TIMEOUT"
            base["reason"] = "cli_process_timed_out"
    elif base["harness_error_type"] is None:
        base["status"] = "FAILED"
        base["reason"] = "harness_process_not_started"

    plugin_artifacts = plugin_sync_artifacts(codex_home)
    base["plugin_sync"] = {
        "configured_disabled_features": [
            "plugins",
            "remote_plugin",
            "plugin_sharing",
        ],
        "artifacts_present": plugin_artifacts,
    }
    base["configured_sandbox"] = {
        "expected_backend": expected_backend,
        "windows.sandbox": (
            config_evidence["windows_sandbox"]
            if config_evidence is not None
            else None
        ),
        "sandbox_argv": "read-only",
        "approval_policy_override": None,
        "agents.enabled": (
            config_evidence["agents_enabled"]
            if config_evidence is not None
            else None
        ),
        "features.multi_agent_v2": (
            config_evidence["multi_agent_v2"]
            if config_evidence is not None
            else None
        ),
        "shell_environment_policy.inherit": (
            config_evidence["shell_environment_policy_inherit"]
            if config_evidence is not None
            else None
        ),
        "shell_environment_policy.ignore_default_excludes": (
            config_evidence[
                "shell_environment_policy_ignore_default_excludes"
            ]
            if config_evidence is not None
            else None
        ),
        "shell_environment_policy.set_entries": (
            config_evidence["shell_environment_policy_set_entries"]
            if config_evidence is not None
            else []
        ),
        "prefix_rule_allow_created": False,
    }
    if plugin_artifacts and base["status"] == "PASS":
        base["status"] = "NOT VERIFIED"
        base["reason"] = "offline_plugin_sync_not_disabled"

    evidence_path = logs / "evidence.json"
    evidence_path.write_text(
        json.dumps(base, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return base


def _harness_failure(spec, run_root: Path, exc: Exception) -> dict:
    result = _base_result(spec, timeout_seconds=0.0)
    result["logs"] = str(run_root / f"logs_{spec.label.replace('.', '_')}")
    result["status"] = "FAILED"
    result["reason"] = "version_harness_exception"
    result["harness_error_type"] = type(exc).__name__
    logs = Path(result["logs"])
    logs.mkdir(parents=True, exist_ok=True)
    (logs / "evidence.json").write_text(
        json.dumps(result, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--cli",
        choices=["all", *CLI_SPECS.keys()],
        default="0.164.0",
    )
    parser.add_argument(
        "--timeout-seconds",
        type=float,
        default=DEFAULT_TIMEOUT_SECONDS,
    )
    parser.add_argument("--keep-temp", action="store_true")
    args = parser.parse_args(argv)
    if args.timeout_seconds <= 0:
        parser.error("--timeout-seconds must be positive")

    selected = (
        list(CLI_SPECS.values())
        if args.cli == "all"
        else [CLI_SPECS[args.cli]]
    )
    run_root = create_run_root()
    results = []
    for spec in selected:
        try:
            results.append(
                verify_cli(
                    spec,
                    run_root,
                    timeout_seconds=args.timeout_seconds,
                )
            )
        except Exception as exc:
            results.append(_harness_failure(spec, run_root, exc))

    all_passed = (
        len(results) == len(selected)
        and all(item["status"] == "PASS" for item in results)
    )
    preserved = args.keep_temp or not all_passed
    if not preserved:
        cleanup_run_root(run_root)
    print(
        json.dumps(
            {
                "run_root": str(run_root) if preserved else None,
                "temp_preserved": preserved,
                "all_passed": all_passed,
                "completed_at": datetime.now(UTC).isoformat(),
                "results": results,
            },
            ensure_ascii=False,
        )
    )
    return 0 if all_passed else 2


if __name__ == "__main__":
    raise SystemExit(main())
