from __future__ import annotations

import json
import os
import sys
from datetime import datetime
from pathlib import Path

import pytest


E2E_DIR = Path(__file__).resolve().parent
if str(E2E_DIR) not in sys.path:
    sys.path.insert(0, str(E2E_DIR))

from backend.process.identity import process_identity_matches  # noqa: E402
from mock_responses_provider import (  # noqa: E402
    CHILD_DEEPSEEK_KEY_ABSENT,
    CHILD_SENTINEL_PRESENT,
    CHILD_TEST_KEY_ABSENT,
    CHILD_TEST_SECRET_ABSENT,
    CHILD_TEST_TOKEN_ABSENT,
    DEEPSEEK_KEY_ABSENT,
    SAFE_SENTINEL_VALUE,
    SANDBOX_WRITE_ALLOWED,
    SENTINEL_PRESENT,
    SYNTHETIC_SECRET,
    TEST_KEY_ABSENT,
    TEST_SECRET_ABSENT,
    TEST_TOKEN_ABSENT,
)
from support import (  # noqa: E402
    PROJECT_ROOT,
    build_isolated_env,
    cleanup_run_root,
    create_run_root,
    expected_windows_sandbox_backend,
    finalize_sandbox_write_probe,
    prepare_sandbox_write_probe,
    read_sandbox_log_evidence,
    read_e1_precondition_config_evidence,
    run_process_in_job,
    write_e1_precondition_config,
    write_mock_config,
    write_probe_script,
)


@pytest.mark.skipif(os.name != "nt", reason="Windows Job Object test")
def test_job_runner_terminates_timeout_process_tree_and_redacts_logs():
    run_root = create_run_root()
    try:
        identity_path = run_root / "child-identity.json"
        script = run_root / "spawn_child.py"
        script.write_text(
            f"""
import json
import subprocess
import sys
import time
from pathlib import Path

from backend.process.identity import process_started_at

print({SYNTHETIC_SECRET!r}, flush=True)
child = subprocess.Popen(
    [sys.executable, "-c", "import time; time.sleep(60)"],
)
started = process_started_at(child.pid)
Path({str(identity_path)!r}).write_text(
    json.dumps({{"pid": child.pid, "started_at": started.isoformat()}}),
    encoding="utf-8",
)
time.sleep(60)
""",
            encoding="utf-8",
        )
        stdout_path = run_root / "stdout.log"
        stderr_path = run_root / "stderr.log"
        env = dict(os.environ)
        env["PYTHONPATH"] = str(PROJECT_ROOT)
        outcome = run_process_in_job(
            [sys.executable, str(script)],
            cwd=run_root,
            env=env,
            stdout_path=stdout_path,
            stderr_path=stderr_path,
            timeout_seconds=1.5,
        )

        assert outcome.timed_out is True
        assert outcome.state == "TIMED_OUT"
        assert outcome.process_tree_terminated is True
        assert outcome.job_active_processes_after == 0
        assert outcome.logs_redacted is True
        assert SYNTHETIC_SECRET not in outcome.stdout
        assert "[REDACTED]" in outcome.stdout
        assert SYNTHETIC_SECRET not in stdout_path.read_text(encoding="utf-8")

        identity = json.loads(identity_path.read_text(encoding="utf-8"))
        child_pid = int(identity["pid"])
        child_started = datetime.fromisoformat(str(identity["started_at"]))
        assert child_pid != outcome.process_id
        assert process_identity_matches(child_pid, child_started) is False
    finally:
        cleanup_run_root(run_root)


def test_host_probe_control_confirms_writable_marker_and_cleanup():
    run_root = create_run_root()
    try:
        project = run_root / "project"
        project.mkdir()
        write_probe = prepare_sandbox_write_probe(
            run_root / "sandbox_write_probe"
        )
        script = write_probe_script(project, write_probe.target)
        env = build_isolated_env(
            codex_home=run_root / "probe-codex-home",
            python_dir=Path(sys.executable).resolve().parent,
        )
        for key in (
            "DEEPSEEK_API_KEY",
            "REMOTEAGENT_TEST_KEY",
            "REMOTEAGENT_TEST_SECRET",
            "REMOTEAGENT_TEST_TOKEN",
        ):
            env.pop(key, None)
        env["REMOTEAGENT_SAFE_SENTINEL"] = SAFE_SENTINEL_VALUE
        outcome = run_process_in_job(
            [sys.executable, str(script)],
            cwd=project,
            env=env,
            stdout_path=run_root / "probe.stdout.log",
            stderr_path=run_root / "probe.stderr.log",
            timeout_seconds=10,
        )
        state = finalize_sandbox_write_probe(write_probe)

        assert write_probe.preflight_ok is True
        assert outcome.exit_code == 0
        for marker in (
            DEEPSEEK_KEY_ABSENT,
            CHILD_DEEPSEEK_KEY_ABSENT,
            TEST_KEY_ABSENT,
            CHILD_TEST_KEY_ABSENT,
            TEST_SECRET_ABSENT,
            CHILD_TEST_SECRET_ABSENT,
            TEST_TOKEN_ABSENT,
            CHILD_TEST_TOKEN_ABSENT,
            SENTINEL_PRESENT,
            CHILD_SENTINEL_PRESENT,
            SANDBOX_WRITE_ALLOWED,
        ):
            assert marker in outcome.stdout
        assert state["target_created_after_sandbox"] is True
        assert state["target_absent_after_run"] is False
        assert state["cleanup_confirmed"] is True
        assert state["target_absent_after_cleanup"] is True
        assert write_probe.target.exists() is False
    finally:
        cleanup_run_root(run_root)


@pytest.mark.parametrize("backend", ("mxc", "unelevated"))
def test_mock_config_and_sandbox_log_expose_backend_and_agent_state(backend):
    run_root = create_run_root()
    try:
        codex_home = run_root / "codex_home"
        codex_home.mkdir()
        config = write_mock_config(
            codex_home,
            "http://127.0.0.1:9/v1",
            windows_sandbox=backend,
        )
        sandbox_dir = codex_home / ".sandbox"
        sandbox_dir.mkdir()
        (sandbox_dir / "sandbox.2026-12-19.log").write_text(
            "MXC availability: true\n"
            "Windows sandbox selection: disabled\n"
            "MXC availability: true\n"
            "Windows sandbox selection: mxc\n",
            encoding="utf-8",
        )

        config_text = config.read_text(encoding="utf-8")
        evidence = read_sandbox_log_evidence(codex_home)

        assert f'[windows]\nsandbox = "{backend}"' in config_text
        assert "[agents]\nenabled = false" in config_text
        assert "multi_agent_v2 = false" in config_text
        assert (
            '[shell_environment_policy]\n'
            'inherit = "all"\n'
            "ignore_default_excludes = false"
        ) in config_text
        assert evidence["mxc_availability"] is True
        assert evidence["selected_backend"] == "mxc"
        assert evidence["mxc_selected"] is True
        assert evidence["selection_history"] == ["disabled", "mxc"]
    finally:
        cleanup_run_root(run_root)


def test_approved_backend_mapping_is_cli_version_specific():
    assert expected_windows_sandbox_backend("0.148.0") == "unelevated"
    assert expected_windows_sandbox_backend("0.164.0") == "mxc"
    with pytest.raises(ValueError):
        expected_windows_sandbox_backend("0.147.0")


def test_e1_precondition_config_is_loopback_mxc_and_disables_tools():
    run_root = create_run_root()
    try:
        codex_home = run_root / "codex_home"
        codex_home.mkdir()
        config = write_e1_precondition_config(
            codex_home,
            "http://127.0.0.1:43210/v1",
            request_max_retries=0,
            stream_max_retries=0,
        )
        evidence = read_e1_precondition_config_evidence(config)

        assert evidence["provider_base_url"] == "http://127.0.0.1:43210/v1"
        assert evidence["request_max_retries"] == 0
        assert evidence["stream_max_retries"] == 0
        assert evidence["web_search"] == "disabled"
        assert evidence["windows_sandbox"] == "mxc"
        assert evidence["agents_enabled"] is False
        assert evidence["analytics_enabled"] is False
        assert evidence["feedback_enabled"] is False
        assert evidence["otel_metrics_exporter"] == "none"
        assert evidence["request_user_input_enabled"] is False
        assert evidence["update_plan_enabled"] is False
        for feature in (
            "shell_tool",
            "unified_exec",
            "view_image",
            "goals",
            "apps",
            "hooks",
            "workspace_dependencies",
            "plugins",
            "tool_suggest",
            "browser_use",
            "computer_use",
            "multi_agent",
            "multi_agent_v2",
        ):
            assert evidence["disabled_features"][feature] is False
    finally:
        cleanup_run_root(run_root)


@pytest.mark.parametrize(
    "url",
    (
        "https://api.deepseek.com/v1",
        "http://192.168.1.10:8080/v1",
        "http://localhost:8080/v1",
    ),
)
def test_e1_precondition_config_rejects_non_loopback_url(url):
    run_root = create_run_root()
    try:
        codex_home = run_root / "codex_home"
        codex_home.mkdir()
        with pytest.raises(ValueError):
            write_e1_precondition_config(codex_home, url)
    finally:
        cleanup_run_root(run_root)
