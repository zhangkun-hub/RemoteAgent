from __future__ import annotations

import inspect
import json
import os
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path


E2E_DIR = Path(__file__).resolve().parent
if str(E2E_DIR) not in sys.path:
    sys.path.insert(0, str(E2E_DIR))

from support import cleanup_run_root, create_run_root  # noqa: E402
from verify_remoteagent_real_codex_e2e import cleanup_layout, create_run_layout  # noqa: E402
from verify_remoteagent_real_provider_e1 import (  # noqa: E402
    EXPECTED_MARKER,
    ExternalRequestAudit,
    InternalLaunchAuthorizationServer,
    ProviderPrice,
    RealE1Plan,
    WorkerLeakScanner,
    evaluate_cost_status,
    evaluate_completion_records,
    evaluate_real_e1_result,
    prepare_real_e1_plan,
    provider_price_from_strings,
    read_real_e1_config_evidence,
    real_e1_run_passed,
    real_provider_environment,
    request_worker_leak_scan,
    run_real_provider_e1,
    validate_external_request_audit,
    write_real_e1_config,
)


def _safe_child_environment() -> dict[str, str]:
    keys = (
        "PATH",
        "PATHEXT",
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
    env = {key: os.environ[key] for key in keys if key in os.environ}
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    return env


def _internal_request(
    *,
    layout,
    server: InternalLaunchAuthorizationServer,
    role: str,
    process_id: int,
) -> dict:
    return {
        "token": server.token,
        "run_id": layout.run_id,
        "role": role,
        "claimed_process_id": process_id,
        "database": str(layout.database),
        "project": str(layout.project_root),
        "codex_home": str(layout.codex_home),
        "worker_id": layout.worker_id,
        "pipe_name": layout.pipe_name,
        "spool": str(layout.spool),
        "logs": str(layout.logs),
    }


def _add_child_production_environment(env: dict, layout) -> None:
    env.update(
        {
            "REMOTE_AGENT_DATABASE_URL": (
                "sqlite:///" + str(layout.database).replace("\\", "/")
            ),
            "REMOTE_AGENT_ALLOWED_PROJECT_ROOTS": json.dumps(
                [str(layout.project_root)]
            ),
            "REMOTE_AGENT_CODEX_DEEPSEEK_HOME": str(layout.codex_home),
            "REMOTE_AGENT_WORKER_ID": layout.worker_id,
            "REMOTE_AGENT_SUPERVISOR_PIPE_NAME": layout.pipe_name,
            "REMOTE_AGENT_SUPERVISOR_SPOOL_DIR": str(layout.spool),
            "REMOTE_AGENT_LOG_FILE": str(layout.logs / "worker.log"),
        }
    )


def _result_fixture() -> dict:
    return {
        "final_api_task": {"status": "succeeded"},
        "database_evidence": {
            "task": {
                "status": "succeeded",
                "result_summary": EXPECTED_MARKER,
            },
            "agent_session": {"native_session_id": "native-e1"},
            "worker": {
                "status": "idle",
                "current_task_id": None,
            },
            "stop_confirmed_matches": True,
            "job_active_processes_after": 0,
            "process_started_pid_alive_after": False,
        },
        "event_validation": {"passed": True},
        "config_evidence": {"passed": True},
        "request_audit": {
            "status": "UNVERIFIED",
            "wire_tools_status": "UNVERIFIED",
        },
        "cost_evidence": {"cost_status": "COST_VERIFIED"},
        "project_unchanged": True,
    }


def test_real_e1_plan_requires_declared_model_one_request_and_cost_cap():
    plan = prepare_real_e1_plan(
        model="deepseek-flash",
        max_real_requests=1,
        max_cost_usd="0.10",
        allow_streaming=True,
    )
    assert isinstance(plan, RealE1Plan)
    assert plan.provider == "deepseek"
    assert plan.max_real_requests == 1
    assert plan.max_cost_usd == Decimal("0.10")
    assert plan.request_max_retries == 0
    assert plan.stream_max_retries == 0


def test_real_e1_plan_rejects_unbounded_unknown_or_missing_values():
    for kwargs in (
        {
            "model": "deepseek-flash",
            "max_real_requests": 2,
            "max_cost_usd": "0.10",
            "allow_streaming": True,
        },
        {
            "model": "deepseek-flash",
            "max_real_requests": 1,
            "max_cost_usd": "0",
            "allow_streaming": True,
        },
        {
            "model": "deepseek-flash",
            "max_real_requests": 1,
            "max_cost_usd": "0.10",
            "allow_streaming": False,
        },
        {
            "model": "unknown-model",
            "max_real_requests": 1,
            "max_cost_usd": "0.10",
            "allow_streaming": True,
        },
    ):
        try:
            prepare_real_e1_plan(**kwargs)
        except ValueError:
            pass
        else:
            raise AssertionError(f"Unsafe real E1 plan was accepted: {kwargs}")


def test_real_e1_is_dry_run_without_explicit_execution_flag():
    called = False

    def layout_factory():
        nonlocal called
        called = True
        raise AssertionError("Dry-run must not create a run layout")

    result = run_real_provider_e1(
        model="deepseek-flash",
        max_real_requests=1,
        max_cost_usd="0.10",
        allow_streaming=True,
        execute_real_e1=False,
        layout_factory=layout_factory,
    )
    assert result["status"] == "DRY_RUN"
    assert result["real_provider_execution_attempted"] is False
    assert result["real_provider_request_observed"] is False
    assert result["execution_authorized"] is False
    assert called is False
    assert "observed_request_count" not in inspect.signature(
        run_real_provider_e1
    ).parameters


def test_internal_worker_and_api_cli_arguments_reject_standalone_calls():
    script = E2E_DIR / "verify_remoteagent_real_provider_e1.py"
    for arguments in (
        ["--worker-process"],
        ["--api-process", "--port", "45678"],
        ["--supervisor-process"],
    ):
        completed = subprocess.run(
            [sys.executable, str(script), *arguments],
            cwd=script.parents[2],
            env=_safe_child_environment(),
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=15,
        )
        assert completed.returncode != 0
        assert "Missing internal launch authorization" in (
            completed.stdout + completed.stderr
        )


def test_internal_authorization_rejects_fake_expired_and_mismatched_requests():
    layout = create_run_layout()
    server = InternalLaunchAuthorizationServer(layout)
    try:
        request = _internal_request(
            layout=layout,
            server=server,
            role="worker",
            process_id=1234,
        )
        server.validate_request(
            request,
            expected_role="worker",
            expected_pid=1234,
        )

        forged = {**request, "token": "forged"}
        try:
            server.validate_request(
                forged,
                expected_role="worker",
                expected_pid=1234,
            )
        except RuntimeError:
            pass
        else:
            raise AssertionError("Forged launch token was accepted")

        for field, value in (
            ("run_id", "other-run"),
            ("database", str(layout.database) + ".other"),
            ("codex_home", str(layout.codex_home) + "-other"),
            ("spool", str(layout.spool) + "-other"),
            ("logs", str(layout.logs) + "-other"),
        ):
            mismatched = {**request, field: value}
            try:
                server.validate_request(
                    mismatched,
                    expected_role="worker",
                    expected_pid=1234,
                )
            except RuntimeError:
                pass
            else:
                raise AssertionError(f"Mismatched {field} was accepted")

        try:
            server.validate_request(
                request,
                expected_role="worker",
                expected_pid=1234,
                now=server.expires_at,
            )
        except RuntimeError:
            pass
        else:
            raise AssertionError("Expired launch authorization was accepted")
    finally:
        server.close()
        cleanup_layout(layout)


def test_parent_lease_close_terminates_authorized_child():
    layout = create_run_layout()
    server = InternalLaunchAuthorizationServer(layout)
    child = None
    try:
        env = _safe_child_environment()
        _add_child_production_environment(env, layout)
        env.update(server.child_environment("worker"))
        code = (
            "import sys,time;"
            f"sys.path.insert(0, {str(E2E_DIR)!r});"
            "from verify_remoteagent_real_provider_e1 import "
            "perform_internal_authorization;"
            "perform_internal_authorization('worker', "
            "extra_request_fields={'leak_scan_port': 45679});"
            "print('authorized', flush=True);"
            "time.sleep(30)"
        )
        child = subprocess.Popen(
            [sys.executable, "-c", code],
            cwd=Path(__file__).resolve().parents[2],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        server.authorize_child(
            role="worker",
            process_id=child.pid,
        )
        assert child.stdout.readline().strip() == "authorized"
        server.close()
        stdout, stderr = child.communicate(timeout=5)
        assert child.returncode == 73, stderr
        assert stdout == ""
    finally:
        if child is not None and child.poll() is None:
            child.kill()
            child.wait(timeout=5)
        server.close()
        cleanup_layout(layout)


def test_child_rejects_actual_spool_path_that_differs_from_authorization():
    layout = create_run_layout()
    server = InternalLaunchAuthorizationServer(layout)
    child = None
    try:
        env = _safe_child_environment()
        _add_child_production_environment(env, layout)
        env.update(server.child_environment("worker"))
        env["REMOTE_AGENT_SUPERVISOR_SPOOL_DIR"] = str(
            layout.spool
        ) + "-different"
        code = (
            "import sys;"
            f"sys.path.insert(0, {str(E2E_DIR)!r});"
            "from verify_remoteagent_real_provider_e1 import "
            "perform_internal_authorization;"
            "perform_internal_authorization('worker', "
            "extra_request_fields={'leak_scan_port': 45679})"
        )
        child = subprocess.run(
            [sys.executable, "-c", code],
            cwd=Path(__file__).resolve().parents[2],
            env=env,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=15,
        )
        assert child.returncode != 0
        assert "does not match authorization" in (
            child.stdout + child.stderr
        )
    finally:
        server.close()
        cleanup_layout(layout)


def test_parent_can_authorize_a_real_offline_child_handshake():
    layout = create_run_layout()
    server = InternalLaunchAuthorizationServer(layout)
    child = None
    second_child = None
    try:
        request = _internal_request(
            layout=layout,
            server=server,
            role="worker",
            process_id=1234,
        )
        server.validate_request(
            request,
            expected_role="worker",
            expected_pid=1234,
        )
        env = _safe_child_environment()
        _add_child_production_environment(env, layout)
        env.update(server.child_environment("worker"))
        code = (
            "import sys;"
            f"sys.path.insert(0, {str(E2E_DIR)!r});"
            "from verify_remoteagent_real_provider_e1 import "
            "perform_internal_authorization;"
            "perform_internal_authorization('worker', "
            "extra_request_fields={'leak_scan_port': 45679});"
            "import os;"
            "print('authorized' if not any("
            "name.startswith('REMOTEAGENT_E1_INTERNAL_') "
            "for name in os.environ) else 'leaked')"
        )
        child = subprocess.Popen(
            [sys.executable, "-c", code],
            cwd=Path(__file__).resolve().parents[2],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        server.authorize_child(
            role="worker",
            process_id=child.pid,
        )
        stdout, stderr = child.communicate(timeout=15)
        assert child.returncode == 0, stderr
        assert stdout.strip() == "authorized"

        second_child = subprocess.Popen(
            [sys.executable, "-c", code],
            cwd=Path(__file__).resolve().parents[2],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        try:
            server.authorize_child(
                role="worker",
                process_id=second_child.pid,
            )
        except RuntimeError as exc:
            assert "already used" in str(exc)
        else:
            raise AssertionError("One-time launch authorization was reused")
        stdout, stderr = second_child.communicate(timeout=15)
        assert second_child.returncode != 0
        assert "Internal launch authorization failed" in stderr
    finally:
        if child is not None and child.poll() is None:
            child.kill()
            child.wait(timeout=5)
        if second_child is not None and second_child.poll() is None:
            second_child.kill()
            second_child.wait(timeout=5)
        server.close()
        cleanup_layout(layout)


def test_request_audit_requires_structured_matching_single_request():
    plan = prepare_real_e1_plan(
        model="deepseek-flash",
        max_real_requests=1,
        max_cost_usd="0.10",
        allow_streaming=True,
    )
    generated = datetime(2026, 1, 1, tzinfo=UTC)
    common = {
        "run_id": "run-1",
        "provider": "deepseek",
        "endpoint": "https://api.deepseek.com/",
        "model": "deepseek-flash",
        "source": "approved-network-proxy-v1",
        "generated_at": generated,
    }
    valid = ExternalRequestAudit(
        **common,
        request_count=1,
        tools=[],
    )
    verified = validate_external_request_audit(
        valid,
        plan=plan,
        run_id="run-1",
        window_start=generated - timedelta(seconds=1),
        window_end=generated + timedelta(seconds=1),
    )
    assert verified["status"] == "UNVERIFIED"
    assert verified["schema_status"] == "VALID"
    assert verified["authenticity_status"] == "UNVERIFIED"
    assert verified["wire_tools_status"] == "UNVERIFIED"
    assert verified["passed"] is False

    unverified = validate_external_request_audit(
        None,
        plan=plan,
        run_id="run-1",
        window_start=generated - timedelta(seconds=1),
        window_end=generated + timedelta(seconds=1),
    )
    assert unverified["status"] == "UNVERIFIED"
    assert unverified["passed"] is False

    unobserved_tools = validate_external_request_audit(
        ExternalRequestAudit(
            **common,
            request_count=1,
            tools=None,
        ),
        plan=plan,
        run_id="run-1",
        window_start=generated - timedelta(seconds=1),
        window_end=generated + timedelta(seconds=1),
    )
    assert unobserved_tools["status"] == "UNVERIFIED"
    assert unobserved_tools["schema_status"] == "VALID"
    assert unobserved_tools["wire_tools_status"] == "UNVERIFIED"
    assert unobserved_tools["passed"] is False

    unexpected_tools = validate_external_request_audit(
        ExternalRequestAudit(
            **common,
            request_count=1,
            tools=["exec_command"],
        ),
        plan=plan,
        run_id="run-1",
        window_start=generated - timedelta(seconds=1),
        window_end=generated + timedelta(seconds=1),
    )
    assert unexpected_tools["status"] == "UNVERIFIED"
    assert unexpected_tools["wire_tools_status"] == "FAILED"
    assert unexpected_tools["passed"] is False

    for count in (0, 2):
        failed = validate_external_request_audit(
            ExternalRequestAudit(
                **common,
                request_count=count,
                tools=[],
            ),
            plan=plan,
            run_id="run-1",
            window_start=generated - timedelta(seconds=1),
            window_end=generated + timedelta(seconds=1),
        )
        assert failed["status"] == "FAILED"
        assert failed["passed"] is False

    for field, value in (
        ("run_id", "other-run"),
        ("provider", "openai"),
        ("endpoint", "https://example.invalid/"),
        ("model", "other-model"),
    ):
        mismatched = ExternalRequestAudit(
            **{**common, field: value},
            request_count=1,
            tools=[],
        )
        try:
            validate_external_request_audit(
                mismatched,
                plan=plan,
                run_id="run-1",
                window_start=generated - timedelta(seconds=1),
                window_end=generated + timedelta(seconds=1),
            )
        except RuntimeError:
            pass
        else:
            raise AssertionError(f"Mismatched request audit {field} passed")

    for invalid in (
        ExternalRequestAudit(
            **{**common, "source": "unapproved-source"},
            request_count=1,
            tools=[],
        ),
        ExternalRequestAudit(
            **{
                **common,
                "generated_at": generated - timedelta(days=1),
            },
            request_count=1,
            tools=[],
        ),
    ):
        try:
            validate_external_request_audit(
                invalid,
                plan=plan,
                run_id="run-1",
                window_start=generated - timedelta(seconds=1),
                window_end=generated + timedelta(seconds=1),
            )
        except RuntimeError:
            pass
        else:
            raise AssertionError("Untrusted request audit was accepted")


def test_cost_status_distinguishes_budget_missing_usage_price_and_exceeded():
    price = ProviderPrice(
        input_usd_per_million=Decimal("1"),
        output_usd_per_million=Decimal("2"),
    )
    within = evaluate_cost_status(
        max_cost_usd=Decimal("0.01"),
        usage_entries=[{"input_tokens": 1000, "output_tokens": 500}],
        price=price,
    )
    assert within["budget_status"] == "BUDGET_DECLARED"
    assert within["cost_status"] == "COST_VERIFIED"
    assert within["pricing_source"] == "USER_SUPPLIED_CLI"
    assert within["pricing_authority_status"] == "UNVERIFIED"

    exceeded = evaluate_cost_status(
        max_cost_usd=Decimal("0.001"),
        usage_entries=[{"input_tokens": 1000, "output_tokens": 500}],
        price=price,
    )
    assert exceeded["cost_status"] == "COST_EXCEEDED"

    missing_usage = evaluate_cost_status(
        max_cost_usd=Decimal("0.01"),
        usage_entries=[],
        price=price,
    )
    assert missing_usage["cost_status"] == "COST_UNVERIFIED"

    missing_price = evaluate_cost_status(
        max_cost_usd=Decimal("0.01"),
        usage_entries=[{"input_tokens": 1000, "output_tokens": 500}],
        price=None,
    )
    assert missing_price["cost_status"] == "COST_UNVERIFIED"

    ambiguous_billing = evaluate_cost_status(
        max_cost_usd=Decimal("0.01"),
        usage_entries=[
            {
                "input_tokens": 1000,
                "output_tokens": 500,
                "cached_tokens": 800,
            }
        ],
        price=price,
    )
    assert ambiguous_billing["cost_status"] == "COST_UNVERIFIED"
    assert provider_price_from_strings(
        input_usd_per_million=None,
        output_usd_per_million=None,
    ) is None


def test_protocol_events_allow_only_text_reasoning_and_reject_unknown():
    valid = evaluate_real_e1_result(
        **_result_fixture(),
        protocol_evidence={
            "item_types": ["agent_message", "reasoning"],
            "unknown_agent_event_types": [],
            "completion_count": 1,
            "completion_status": "COMPLETION_VERIFIED",
        },
    )
    assert valid["passed"] is True
    assert valid["tools_evidence"]["configuration_status"] == "VERIFIED"
    assert valid["tools_evidence"]["wire_tools_observation"] == "UNVERIFIED"

    for evidence in (
        {
            "item_types": ["agent_message", "command_execution"],
            "unknown_agent_event_types": [],
            "completion_count": 1,
            "completion_status": "COMPLETION_VERIFIED",
        },
        {
            "item_types": ["agent_message", "future_tool_item"],
            "unknown_agent_event_types": [],
            "completion_count": 1,
            "completion_status": "COMPLETION_VERIFIED",
        },
        {
            "item_types": ["agent_message", "reasoning"],
            "unknown_agent_event_types": ["future.top_level_event"],
            "completion_count": 1,
            "completion_status": "COMPLETION_VERIFIED",
        },
    ):
        rejected = evaluate_real_e1_result(
            **_result_fixture(),
            protocol_evidence=evidence,
        )
        assert rejected["passed"] is False


def test_completion_records_require_exactly_one_complete_valid_usage():
    valid = {
        "usage": {
            "input_tokens": 10,
            "output_tokens": 5,
            "total_tokens": 15,
        }
    }
    result = evaluate_completion_records([valid])
    assert result["completion_status"] == "COMPLETION_VERIFIED"
    assert result["completion_count"] == 1

    for records in (
        [valid, valid],
        [valid, {}],
        [valid, {"usage": "not-a-dictionary"}],
        [valid, {"usage": {"input_tokens": "broken"}}],
        [],
        [{"usage": {"input_tokens": -1, "output_tokens": 2}}],
        [{"usage": {"input_tokens": 10, "output_tokens": 5, "total_tokens": 99}}],
    ):
        result = evaluate_completion_records(records)
        assert result["completion_status"] == "FAILED"
        assert result["usage_entries"] == []


def test_pass_requires_verified_count_wire_tools_cost_and_cleanup():
    common = {
        "real_provider_execution_attempted": True,
        "core_checks_passed": True,
        "errors": [],
        "budget_exhausted": False,
        "cleanup": {
            "all_stopped": True,
            "all_graceful": True,
        },
        "cleanup_budget_exhausted": False,
        "credential_leak_status": "PERSISTED_OUTPUTS_VERIFIED",
        "credential_leak_scopes_complete": True,
    }
    assert real_e1_run_passed(
        request_count_status="VERIFIED",
        wire_tools_status="VERIFIED",
        cost_status="COST_VERIFIED",
        **common,
    ) is True
    for field, value in (
        ("request_count_status", "UNVERIFIED"),
        ("wire_tools_status", "UNVERIFIED"),
        ("cost_status", "COST_UNVERIFIED"),
        ("credential_leak_status", "UNVERIFIED"),
        ("credential_leak_scopes_complete", False),
    ):
        assert (
            real_e1_run_passed(
                **{
                    **common,
                    "request_count_status": "VERIFIED",
                    "wire_tools_status": "VERIFIED",
                    "cost_status": "COST_VERIFIED",
                    field: value,
                }
            )
            is False
        )


def _start_scanner(layout, *, capture: bool = True):
    scanner = WorkerLeakScanner(
        run_id=layout.run_id,
        token="synthetic-scan-token",
        layout_root=layout.root,
    )
    (layout.root / "database.sqlite").write_bytes(b"safe database")
    (layout.logs / "worker.log").write_text("safe log", encoding="utf-8")
    (layout.spool / "stdout.bin").write_bytes(b"safe spool")
    if capture:
        scanner.capture_secret("RA_SYNTHETIC_ONLY_SCAN_SECRET")
    return scanner


def _scan(scanner, layout, outputs):
    return request_worker_leak_scan(
        port=scanner.port,
        token="synthetic-scan-token",
        run_id=layout.run_id,
        task_id="task-e1",
        in_memory_outputs=outputs,
    )


def test_leak_scanner_verifies_complete_clean_persisted_outputs():
    layout = create_run_layout()
    scanner = _start_scanner(layout)
    try:
        result = _scan(
            scanner,
            layout,
            {
                "evidence": {"status": "PASS"},
                "errors": [],
                "final_result": EXPECTED_MARKER,
            },
        )
        assert result["status"] == "PERSISTED_OUTPUTS_VERIFIED"
        assert result["matched_scopes"] == []
        assert set(result["required_scopes"]).issubset(
            set(result["checked_scopes"])
        )
    finally:
        scanner.close()
        cleanup_layout(layout)


def test_leak_scanner_detects_synthetic_secret_in_returned_outputs():
    layout = create_run_layout()
    scanner = _start_scanner(layout)
    secret = "RA_SYNTHETIC_ONLY_SCAN_SECRET"
    try:
        for key, value in (
            ("evidence", {"field": secret}),
            ("exception", secret),
            ("final_result", secret),
        ):
            result = _scan(scanner, layout, {key: value})
            assert result["status"] == "LEAK_DETECTED"
            assert result["matched_scopes"] == ["returned_outputs"]
    finally:
        scanner.close()
        cleanup_layout(layout)


def test_leak_scanner_detects_synthetic_secret_in_runtime_files():
    secret = "RA_SYNTHETIC_ONLY_SCAN_SECRET"
    targets = (
        ("database_task_events_results", "database.sqlite"),
        ("task_logs_cli_stdout_stderr", "logs/worker.log"),
        ("spool_outputs", "spool/stdout.bin"),
    )
    for expected_scope, relative in targets:
        layout = create_run_layout()
        scanner = _start_scanner(layout)
        try:
            path = layout.root / relative
            path.write_text(secret, encoding="utf-8")
            result = _scan(scanner, layout, {"evidence": {"status": "PASS"}})
            assert result["status"] == "LEAK_DETECTED"
            assert expected_scope in result["matched_scopes"]
        finally:
            scanner.close()
            cleanup_layout(layout)


def test_leak_scanner_missing_secret_input_or_response_is_unverified():
    layout = create_run_layout()
    scanner = _start_scanner(layout, capture=False)
    try:
        missing_secret = _scan(scanner, layout, {"evidence": {}})
        assert missing_secret["status"] == "UNVERIFIED"

        scanner.capture_secret("RA_SYNTHETIC_ONLY_SCAN_SECRET")
        for path in sorted(layout.spool.iterdir()):
            path.unlink()
        layout.spool.rmdir()
        missing_input = _scan(scanner, layout, {"evidence": {}})
        assert missing_input["status"] == "UNVERIFIED"
    finally:
        scanner.close()
        cleanup_layout(layout)

    layout = create_run_layout()
    scanner = _start_scanner(layout)
    try:
        scanner.close()
        missing_response = _scan(scanner, layout, {"evidence": {}})
        assert missing_response["status"] == "UNVERIFIED"
    finally:
        cleanup_layout(layout)


def test_leak_scan_response_must_match_current_run_and_task():
    layout = create_run_layout()
    scanner = _start_scanner(layout)
    try:
        result = request_worker_leak_scan(
            port=scanner.port,
            token="synthetic-scan-token",
            run_id="different-run",
            task_id="task-e1",
            in_memory_outputs={"evidence": {}},
        )
        assert result["status"] == "UNVERIFIED"
    finally:
        scanner.close()
        cleanup_layout(layout)


def test_real_e1_config_is_isolated_responses_and_zero_retry():
    root = create_run_root()
    try:
        config = write_real_e1_config(root, "deepseek-flash")
        evidence = read_real_e1_config_evidence(
            config,
            expected_model="deepseek-flash",
        )
        text = config.read_text(encoding="utf-8")
        assert evidence["passed"] is True
        assert evidence["wire_api"] == "responses"
        assert evidence["request_max_retries"] == 0
        assert evidence["stream_max_retries"] == 0
        assert evidence["windows_sandbox"] == "mxc"
        assert 'env_key = "DEEPSEEK_API_KEY"' in text
        assert "experimental_bearer_token" not in text
        assert "sk-" not in text
    finally:
        cleanup_run_root(root)


def test_real_e1_environment_does_not_inject_synthetic_or_real_credentials():
    layout = create_run_layout()
    try:
        env = real_provider_environment(
            layout,
            role="worker",
            user_id="00000000-0000-0000-0000-000000000001",
            api_base_url="http://127.0.0.1:45678",
            model="deepseek-flash",
            proxy_url=None,
        )
        for name in (
            "DEEPSEEK_API_KEY",
            "OPENAI_API_KEY",
            "CODEX_API_KEY",
            "REMOTEAGENT_E2E_SYNTHETIC_SECRET",
            "REMOTEAGENT_TEST_KEY",
            "REMOTEAGENT_TEST_SECRET",
            "REMOTEAGENT_TEST_TOKEN",
            "REMOTEAGENT_SAFE_SENTINEL",
        ):
            assert name not in env
        assert env["REMOTE_AGENT_CODEX_PROVIDER"] == "deepseek"
        assert env["REMOTE_AGENT_CODEX_DEEPSEEK_MODEL"] == "deepseek-flash"
        assert env["REMOTE_AGENT_CODEX_DEEPSEEK_HOME"] == str(
            layout.codex_home
        )
        assert "REMOTE_AGENT_CODEX_PROXY_URL" not in env
    finally:
        cleanup_layout(layout)
