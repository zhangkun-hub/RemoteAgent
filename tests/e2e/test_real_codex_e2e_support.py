from __future__ import annotations

import os
import sys
import shutil
from pathlib import Path


E2E_DIR = Path(__file__).resolve().parent
if str(E2E_DIR) not in sys.path:
    sys.path.insert(0, str(E2E_DIR))

from mock_responses_provider import SYNTHETIC_SECRET  # noqa: E402
from support import cleanup_run_root, create_run_root  # noqa: E402
from verify_remoteagent_real_codex_e2e import (  # noqa: E402
    CLEANUP_TIMEOUT_SECONDS,
    OVERALL_TIMEOUT_SECONDS,
    SQLITE_BUSY_TIMEOUT_MAX_MS,
    SYNTHETIC_SECRET_ENV,
    HarnessDeadlineExceeded,
    HarnessInitializationError,
    SqliteBusyTimeoutController,
    TimeBudget,
    _evidence_directory_identity,
    _json_request,
    _wait_for,
    cleanup_layout,
    classify_process_exit,
    create_harness_engine,
    create_run_layout,
    evaluate_cleanup,
    files_containing_secret,
    finalize_evidence_and_cleanup,
    process_environment,
    run_three_process_e2e,
    validate_event_chain,
    validate_provider_summary,
    validate_run_layout,
)


class FakeMonotonicClock:
    def __init__(self, start: float = 1000.0):
        self.value = start

    def __call__(self) -> float:
        return self.value

    def advance(self, seconds: float) -> None:
        self.value += seconds


def test_three_process_layout_is_unique_complete_and_inside_ignored_root():
    first = create_run_layout()
    second = create_run_layout()
    try:
        validate_run_layout(first)
        validate_run_layout(second)
        assert first.root != second.root
        assert first.pipe_name != second.pipe_name
        assert first.worker_id != second.worker_id
        assert first.database.is_absolute()
        assert first.project_root.is_dir()
        assert (first.project_root / ".git").is_dir()
        assert first.codex_home.is_dir()
        assert first.spool.is_dir()
        assert first.logs.is_dir()
        assert first.database.parent == first.root
        assert first.project_root.parent == first.projects_root
        assert first.evidence_root.parent == first.root.parent
        assert first.root not in first.evidence_root.parents
        assert first.evidence_root not in first.root.parents
        assert first.evidence_root.is_dir()
        assert first.evidence_identity == _evidence_directory_identity(
            first.evidence_root
        )
        assert first.evidence_identity != second.evidence_identity
    finally:
        cleanup_layout(first)
        cleanup_layout(second)


def test_process_environment_keeps_mock_credentials_out_of_non_worker_roles():
    layout = create_run_layout()
    try:
        common = {
            "layout": layout,
            "user_id": "00000000-0000-0000-0000-000000000001",
            "api_base_url": "http://127.0.0.1:45678",
        }
        supervisor = process_environment(role="supervisor", **common)
        worker = process_environment(role="worker", **common)
        api = process_environment(role="api", **common)

        for env in (supervisor, worker, api):
            assert "DEEPSEEK_API_KEY" not in env
            assert "OPENAI_API_KEY" not in env
            assert "CODEX_API_KEY" not in env
            assert env["REMOTE_AGENT_DATABASE_URL"].endswith(
                layout.database.as_posix()
            )
            assert env["REMOTE_AGENT_SUPERVISOR_PIPE_NAME"] == layout.pipe_name
            assert env["REMOTE_AGENT_WORKER_ID"] == layout.worker_id
            assert env["REMOTE_AGENT_CODEX_DEEPSEEK_HOME"] == str(layout.codex_home)
            assert env["REMOTE_AGENT_SUPERVISOR_SPOOL_DIR"] == str(layout.spool)
            assert env["REMOTE_AGENT_WORKER_ADAPTER"] == "codex"
            assert env["REMOTE_AGENT_CODEX_PROVIDER"] == "deepseek"
            assert env["REMOTE_AGENT_CODEX_SANDBOX"] == "read-only"
            assert env["REMOTE_AGENT_CODEX_PROXY_URL"] == "http://127.0.0.1:9"
        assert SYNTHETIC_SECRET_ENV not in supervisor
        assert SYNTHETIC_SECRET_ENV not in api
        assert worker[SYNTHETIC_SECRET_ENV] == SYNTHETIC_SECRET
        assert len(
            {
                supervisor["REMOTE_AGENT_LOG_FILE"],
                worker["REMOTE_AGENT_LOG_FILE"],
                api["REMOTE_AGENT_LOG_FILE"],
            }
        ) == 3
    finally:
        cleanup_layout(layout)


def test_provider_summary_requires_one_request_empty_tools_and_direct_text():
    valid = {
        "request_count": 1,
        "auth_match_count": 1,
        "tool_declaration_observed": True,
        "tool_names": [],
        "tool_call_count": 0,
        "behavior": "direct_text",
    }
    assert validate_provider_summary(valid)["passed"] is True
    for field, value in (
        ("request_count", 2),
        ("auth_match_count", 0),
        ("tool_names", ["exec_command"]),
        ("tool_call_count", 1),
        ("behavior", "probe"),
    ):
        invalid = {**valid, field: value}
        assert validate_provider_summary(invalid)["passed"] is False


def _complete_event_chain() -> list[str]:
    return [
        "task.created",
        "task.policy_decision",
        "task.approval_requested",
        "task.approval_approved",
        "task.queued",
        "task.started",
        "execution.created",
        "process.start_requested",
        "process.job_created",
        "process.started",
        "agent.session",
        "agent.output",
        "turn.completed",
        "process.stop_confirmed",
        "task.execution_result",
        "task.validation_report",
        "task.succeeded",
    ]


def test_event_chain_validator_requires_all_events_and_strict_order():
    valid = _complete_event_chain()
    assert validate_event_chain(valid)["passed"] is True

    missing = [event for event in valid if event != "process.stop_confirmed"]
    missing_result = validate_event_chain(missing)
    assert missing_result["passed"] is False
    assert "process.stop_confirmed" in missing_result["missing"]

    reordered = valid.copy()
    reordered.remove("task.validation_report")
    reordered.insert(reordered.index("task.execution_result"), "task.validation_report")
    order_result = validate_event_chain(reordered)
    assert order_result["passed"] is False
    assert order_result["order_failures"] == [
        {"before": "task.execution_result", "after": "task.validation_report"}
    ]


def test_cleanup_evaluation_never_removes_evidence_for_forced_or_running_process():
    graceful = [
        {
            "name": "supervisor",
            "pid": 10,
            "still_running": False,
            "forced_termination": False,
            "graceful_exit": True,
            "exit_code": 0,
        }
    ]
    assert evaluate_cleanup(graceful) == {
        "all_stopped": True,
        "all_graceful": True,
        "remaining_processes": [],
        "safe_to_remove_root": True,
    }

    forced = [{**graceful[0], "forced_termination": True, "graceful_exit": False}]
    assert evaluate_cleanup(forced)["safe_to_remove_root"] is False

    running = [{**graceful[0], "still_running": True, "graceful_exit": False}]
    result = evaluate_cleanup(running)
    assert result["all_stopped"] is False
    assert result["remaining_processes"] == [{"name": "supervisor", "pid": 10}]
    assert result["safe_to_remove_root"] is False


def test_process_exit_classification_distinguishes_normal_forced_and_abnormal():
    assert classify_process_exit(
        {"still_running": False, "forced_termination": False, "exit_code": 0}
    ) == "normal"
    assert classify_process_exit(
        {"still_running": False, "forced_termination": True, "exit_code": 0}
    ) == "forced_termination"
    assert classify_process_exit(
        {"still_running": False, "forced_termination": False, "exit_code": 7}
    ) == "abnormal_exit"
    assert classify_process_exit(
        {"still_running": True, "forced_termination": False, "exit_code": None}
    ) == "still_running"


def test_secret_scan_reports_only_files_containing_synthetic_value():
    layout = create_run_layout()
    try:
        (layout.logs / "safe.log").write_text(
            "no credential here",
            encoding="utf-8",
        )
        (layout.logs / "unsafe.log").write_text(
            f"prefix {SYNTHETIC_SECRET} suffix",
            encoding="utf-8",
        )
        assert files_containing_secret(layout.root, SYNTHETIC_SECRET) == [
            "logs/unsafe.log"
        ]
    finally:
        cleanup_layout(layout)


def test_deadline_budget_shrinks_and_local_wait_cannot_exceed_remaining():
    clock = FakeMonotonicClock(1000.0)
    budget = TimeBudget(OVERALL_TIMEOUT_SECONDS, clock=clock)

    assert budget.remaining() == OVERALL_TIMEOUT_SECONDS
    clock.advance(20.0)
    assert budget.remaining() == 130.0
    assert budget.elapsed() == 20.0
    assert budget.constrain("local_small", 30.0) == 30.0
    assert budget.constrain("local_large", 500.0) == 130.0

    clock.advance(130.0)
    assert budget.remaining() == 0.0
    assert budget.elapsed() == OVERALL_TIMEOUT_SECONDS
    try:
        budget.constrain("next_stage", 1.0)
    except HarnessDeadlineExceeded as exc:
        assert exc.stage == "next_stage"
    else:
        raise AssertionError("Exhausted budget allowed a new stage")
    assert budget.exhausted is True
    assert budget.exhausted_stage == "next_stage"


def test_cleanup_budget_is_independent_and_bounded():
    clock = FakeMonotonicClock(2000.0)
    main_budget = TimeBudget(OVERALL_TIMEOUT_SECONDS, clock=clock)
    clock.advance(OVERALL_TIMEOUT_SECONDS)
    assert main_budget.remaining() == 0.0

    cleanup_budget = TimeBudget(CLEANUP_TIMEOUT_SECONDS, clock=clock)
    assert cleanup_budget.remaining() == CLEANUP_TIMEOUT_SECONDS
    assert cleanup_budget.constrain("cleanup_api", 100.0) == min(
        100.0,
        CLEANUP_TIMEOUT_SECONDS,
    )
    clock.advance(CLEANUP_TIMEOUT_SECONDS)
    assert cleanup_budget.remaining() == 0.0
    try:
        cleanup_budget.constrain("cleanup_worker", 15.0)
    except HarnessDeadlineExceeded as exc:
        assert exc.stage == "cleanup_worker"
    else:
        raise AssertionError("Cleanup budget exceeded its independent cap")


def test_cleanup_success_removes_only_run_root_and_keeps_external_evidence():
    layout = create_run_layout()
    evidence = {
        "status": "PASS",
        "cleanup": {
            "safe_to_remove_root": True,
            "remaining_processes": [],
        },
    }
    try:
        marker = layout.root / "temporary.marker"
        marker.write_text("temporary", encoding="utf-8")
        result = finalize_evidence_and_cleanup(
            layout,
            evidence,
            pass_status=True,
            keep_evidence=False,
            cleanup_func=cleanup_run_root,
        )
        assert result["final_status"] == "PASS"
        assert result["cleanup_requested"] is True
        assert result["cleanup_started"] is True
        assert result["cleanup_completed"] is True
        assert result["cleanup_error"] is None
        assert result["temporary_root_removed"] is True
        assert layout.root.exists() is False
        assert layout.evidence_root.exists() is True
        assert Path(result["evidence_path"]).is_file()
        persisted = __import__("json").loads(
            Path(result["evidence_path"]).read_text(encoding="utf-8")
        )
        assert persisted["final_status"] == "PASS"
        assert persisted["cleanup_completed"] is True
    finally:
        cleanup_layout(layout)


def test_default_mode_keeps_temporary_root_and_external_evidence():
    layout = create_run_layout()
    evidence = {
        "status": "PASS",
        "cleanup": {
            "safe_to_remove_root": True,
            "remaining_processes": [],
        },
    }
    try:
        result = finalize_evidence_and_cleanup(
            layout,
            evidence,
            pass_status=True,
            keep_evidence=True,
            cleanup_func=lambda _root: (_ for _ in ()).throw(
                AssertionError("cleanup must not run in default keep mode")
            ),
        )
        assert result["final_status"] == "PASS"
        assert result["cleanup_requested"] is False
        assert result["cleanup_started"] is False
        assert layout.root.exists() is True
        assert Path(result["evidence_path"]).is_file()
    finally:
        cleanup_layout(layout)


def test_partial_cleanup_failure_keeps_external_evidence_and_reports_fail():
    layout = create_run_layout()
    other_evidence = layout.evidence_root.parent / (
        f"pytest-e2e-evidence-other-{layout.run_id}"
    )
    other_evidence.mkdir()
    other_file = other_evidence / "keep.txt"
    other_file.write_text("other run", encoding="utf-8")
    evidence = {
        "status": "PASS",
        "cleanup": {
            "safe_to_remove_root": True,
            "remaining_processes": [],
        },
    }

    def partial_cleanup(root: Path) -> None:
        (root / "temporary.marker").unlink()
        raise PermissionError("injected partial cleanup failure")

    try:
        (layout.root / "temporary.marker").write_text(
            "temporary",
            encoding="utf-8",
        )
        result = finalize_evidence_and_cleanup(
            layout,
            evidence,
            pass_status=True,
            keep_evidence=False,
            cleanup_func=partial_cleanup,
        )
        assert result["final_status"] == "FAIL"
        assert result["status"] == "FAIL"
        assert result["cleanup_started"] is True
        assert result["cleanup_completed"] is False
        assert "PermissionError" in result["cleanup_error"]
        assert layout.root.exists() is True
        evidence_path = Path(result["evidence_path"])
        assert layout.evidence_root in evidence_path.parents
        assert layout.root not in evidence_path.parents
        persisted = __import__("json").loads(
            evidence_path.read_text(encoding="utf-8")
        )
        assert persisted["final_status"] == "FAIL"
        assert persisted["cleanup_error"] == result["cleanup_error"]
        assert other_file.read_text(encoding="utf-8") == "other run"
    finally:
        cleanup_layout(layout)
        shutil.rmtree(other_evidence)


def test_evidence_write_failure_cannot_report_pass_or_start_cleanup():
    layout = create_run_layout()
    evidence = {
        "status": "PASS",
        "cleanup": {
            "safe_to_remove_root": True,
            "remaining_processes": [],
        },
    }
    cleanup_called = False

    def fail_write(_path: Path, _payload: dict) -> None:
        raise OSError("injected evidence write failure")

    def should_not_cleanup(_root: Path) -> None:
        nonlocal cleanup_called
        cleanup_called = True

    try:
        result = finalize_evidence_and_cleanup(
            layout,
            evidence,
            pass_status=True,
            keep_evidence=False,
            cleanup_func=should_not_cleanup,
            evidence_writer=fail_write,
        )
        assert result["final_status"] == "FAIL"
        assert "evidence_write_error" in result
        assert cleanup_called is False
        assert layout.root.exists() is True
    finally:
        cleanup_layout(layout)


def test_final_evidence_write_failure_leaves_no_persisted_pass_status():
    layout = create_run_layout()
    evidence = {
        "status": "PASS",
        "cleanup": {
            "safe_to_remove_root": True,
            "remaining_processes": [],
        },
    }
    writes = 0

    def fail_second_write(path: Path, payload: dict) -> None:
        nonlocal writes
        writes += 1
        if writes > 1:
            raise OSError("injected final evidence write failure")
        path.write_text(
            __import__("json").dumps(payload, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )

    try:
        result = finalize_evidence_and_cleanup(
            layout,
            evidence,
            pass_status=True,
            keep_evidence=True,
            evidence_writer=fail_second_write,
        )
        assert writes == 2
        assert result["final_status"] == "FAIL"
        assert result["status"] == "FAIL"
        assert "evidence_write_error" in result
        persisted = __import__("json").loads(
            Path(result["evidence_path"]).read_text(encoding="utf-8")
        )
        assert persisted["status"] == "PENDING"
        assert persisted["final_status"] == "PENDING"
        assert persisted["status"] != "PASS"
    finally:
        cleanup_layout(layout)


def test_sqlite_busy_timeout_tracks_fake_clock_and_rejects_exhausted_budget():
    class FakeConnection:
        def __init__(self):
            self.statements: list[str] = []

        def execute(self, statement: str) -> None:
            self.statements.append(statement)

    clock = FakeMonotonicClock(3000.0)
    budget = TimeBudget(10.0, clock=clock)
    controller = SqliteBusyTimeoutController(budget)
    connection = FakeConnection()

    assert controller.configure(connection, stage="sqlite_checkout") == min(
        SQLITE_BUSY_TIMEOUT_MAX_MS,
        10_000,
    )
    clock.advance(8.0)
    assert controller.configure(connection, stage="sqlite_checkout") == 2000
    clock.advance(1.999)
    assert controller.configure(connection, stage="sqlite_checkout") == 1
    clock.advance(0.001)
    try:
        controller.configure(connection, stage="sqlite_checkout")
    except HarnessDeadlineExceeded as exc:
        assert exc.stage == "sqlite_checkout"
    else:
        raise AssertionError("Exhausted budget still configured SQLite wait")
    assert connection.statements == [
        "PRAGMA busy_timeout=5000",
        "PRAGMA busy_timeout=2000",
        "PRAGMA busy_timeout=1",
    ]


def test_sqlalchemy_connection_reuse_reapplies_current_budget_timeout():
    layout = create_run_layout()
    clock = FakeMonotonicClock(4000.0)
    budget = TimeBudget(10.0, clock=clock)
    engine = create_harness_engine(
        layout,
        budget,
        stage="sqlite_pool_test",
    )
    try:
        with engine.connect() as connection:
            first = connection.exec_driver_sql("PRAGMA busy_timeout").scalar()
        assert first == 5000

        clock.advance(8.0)
        with engine.connect() as connection:
            reused = connection.exec_driver_sql("PRAGMA busy_timeout").scalar()
        assert reused == 2000

        clock.advance(2.0)
        try:
            engine.connect()
        except HarnessDeadlineExceeded as exc:
            assert exc.stage == "sqlite_pool_test"
        else:
            raise AssertionError("Expired budget allowed a SQLite checkout")
    finally:
        engine.dispose()
        cleanup_layout(layout)


def test_sqlalchemy_same_checkout_updates_timeout_before_second_sql():
    layout = create_run_layout()
    clock = FakeMonotonicClock(4100.0)
    budget = TimeBudget(10.0, clock=clock)
    engine = create_harness_engine(
        layout,
        budget,
        stage="sqlite_same_checkout",
    )
    try:
        with engine.connect() as connection:
            assert connection.exec_driver_sql("SELECT 1").scalar() == 1
            clock.advance(8.0)
            updated = connection.exec_driver_sql("PRAGMA busy_timeout").scalar()
        assert updated == 2000
    finally:
        engine.dispose()
        cleanup_layout(layout)


def test_sqlalchemy_same_checkout_exhausted_budget_skips_next_sql():
    layout = create_run_layout()
    clock = FakeMonotonicClock(4200.0)
    budget = TimeBudget(10.0, clock=clock)
    engine = create_harness_engine(
        layout,
        budget,
        stage="sqlite_exhausted_same_checkout",
    )
    function_called = False

    def forbidden_probe() -> int:
        nonlocal function_called
        function_called = True
        return 1

    try:
        with engine.connect() as connection:
            connection.exec_driver_sql("SELECT 1").scalar()
            raw_connection = connection.connection.driver_connection
            raw_connection.create_function(
                "forbidden_probe",
                0,
                forbidden_probe,
            )
            clock.advance(10.0)
            try:
                connection.exec_driver_sql("SELECT forbidden_probe()")
            except HarnessDeadlineExceeded as exc:
                assert exc.stage == "sqlite_exhausted_same_checkout"
            else:
                raise AssertionError(
                    "Expired same-checkout SQL execution was not rejected"
                )
        assert function_called is False
    finally:
        engine.dispose()
        cleanup_layout(layout)


def test_sqlalchemy_multiple_sql_statements_track_current_budget_timeout():
    layout = create_run_layout()
    clock = FakeMonotonicClock(4300.0)
    budget = TimeBudget(10.0, clock=clock)
    engine = create_harness_engine(
        layout,
        budget,
        stage="sqlite_multiple_statements",
    )
    try:
        with engine.connect() as connection:
            observations = [
                connection.exec_driver_sql("PRAGMA busy_timeout").scalar()
            ]
            for elapsed in (6.0, 2.0, 1.5):
                clock.advance(elapsed)
                observations.append(
                    connection.exec_driver_sql("PRAGMA busy_timeout").scalar()
                )
        assert observations == [5000, 4000, 2000, 500]
    finally:
        engine.dispose()
        cleanup_layout(layout)


def test_sqlalchemy_pool_reuse_rechecks_budget_for_reused_connection():
    layout = create_run_layout()
    clock = FakeMonotonicClock(4400.0)
    budget = TimeBudget(10.0, clock=clock)
    engine = create_harness_engine(
        layout,
        budget,
        stage="sqlite_pool_reuse_r4",
    )
    try:
        with engine.connect() as connection:
            first_connection_id = id(connection.connection.driver_connection)
            first = connection.exec_driver_sql("PRAGMA busy_timeout").scalar()

        clock.advance(8.0)
        with engine.connect() as connection:
            reused_connection_id = id(connection.connection.driver_connection)
            reused = connection.exec_driver_sql("PRAGMA busy_timeout").scalar()

        assert first == 5000
        assert reused_connection_id == first_connection_id
        assert reused == 2000
    finally:
        engine.dispose()
        cleanup_layout(layout)


def test_wait_for_uses_fake_clock_and_stops_at_overall_deadline():
    clock = FakeMonotonicClock(5000.0)
    budget = TimeBudget(10.0, clock=clock)
    attempts = 0

    def predicate():
        nonlocal attempts
        attempts += 1
        return False

    def fake_sleep(seconds: float) -> None:
        clock.advance(seconds)

    try:
        _wait_for(
            predicate,
            timeout=100.0,
            label="fake wait",
            budget=budget,
            stage="wait_path",
            sleep_fn=fake_sleep,
        )
    except HarnessDeadlineExceeded as exc:
        assert exc.stage == "wait_path"
    else:
        raise AssertionError("_wait_for exceeded the overall deadline")

    assert budget.exhausted is True
    assert budget.remaining() == 0.0
    assert attempts <= 201
    stable_attempts = attempts
    assert clock() == 5010.0
    assert attempts == stable_attempts


def test_json_request_fake_clock_timeout_stops_without_second_request():
    clock = FakeMonotonicClock(6000.0)
    budget = TimeBudget(10.0, clock=clock)
    calls = 0

    def fake_urlopen(_request, *, timeout):
        nonlocal calls
        calls += 1
        assert timeout == 10.0
        clock.advance(timeout)
        raise TimeoutError("fake request timeout")

    try:
        _json_request(
            "GET",
            "http://127.0.0.1:9/fake",
            timeout=100.0,
            budget=budget,
            stage="api_fake_timeout",
            urlopen_fn=fake_urlopen,
            sleep_fn=clock.advance,
        )
    except HarnessDeadlineExceeded as exc:
        assert exc.stage == "api_fake_timeout"
    else:
        raise AssertionError("JSON request exceeded the overall deadline")

    assert calls == 1
    assert budget.exhausted is True
    assert budget.remaining() == 0.0


def test_evidence_directory_failure_cleans_new_root_before_raising():
    created: list[Path] = []

    def root_creator() -> Path:
        root = create_run_root()
        created.append(root)
        return root

    def evidence_creator(path: Path) -> None:
        raise PermissionError(f"injected evidence creation failure: {path.name}")

    try:
        try:
            from verify_remoteagent_real_codex_e2e import create_run_layout

            create_run_layout(
                root_creator=root_creator,
                evidence_creator=evidence_creator,
            )
        except HarnessInitializationError as exc:
            assert exc.stage == "evidence_directory"
            assert exc.residual_paths == []
            assert exc.cleanup_error is None
        else:
            raise AssertionError("Evidence initialization failure was not raised")
        assert len(created) == 1
        assert created[0].exists() is False
    finally:
        for root in created:
            if root.exists():
                cleanup_run_root(root)
        evidence = created[0].parent / (
            "pytest-e2e-evidence-" + created[0].name.rsplit("-", 1)[-1]
        ) if created else None
        if evidence is not None and evidence.exists():
            shutil.rmtree(evidence)


def test_evidence_directory_collision_is_never_cleaned_as_current_run():
    created_roots: list[Path] = []
    existing_evidence: list[Path] = []

    def root_creator() -> Path:
        root = create_run_root()
        created_roots.append(root)
        run_id = root.name.rsplit("-", 1)[-1]
        evidence_root = root.parent / f"pytest-e2e-evidence-{run_id}"
        evidence_root.mkdir()
        (evidence_root / "other-run.marker").write_text(
            "belongs to another run",
            encoding="utf-8",
        )
        existing_evidence.append(evidence_root)
        return root

    try:
        try:
            create_run_layout(root_creator=root_creator)
        except HarnessInitializationError as exc:
            assert exc.stage == "evidence_directory"
            assert exc.residual_paths == []
        else:
            raise AssertionError("Evidence collision did not fail initialization")

        assert created_roots[0].exists() is False
        assert existing_evidence[0].is_dir()
        assert (existing_evidence[0] / "other-run.marker").read_text(
            encoding="utf-8"
        ) == "belongs to another run"
    finally:
        for root in created_roots:
            if root.exists():
                cleanup_run_root(root)
        for evidence_root in existing_evidence:
            if evidence_root.exists():
                shutil.rmtree(evidence_root)


def test_evidence_write_rejects_same_name_replacement_directory():
    layout = create_run_layout()
    try:
        shutil.rmtree(layout.evidence_root)
        layout.evidence_root.mkdir()
        marker = layout.evidence_root / "replacement.marker"
        marker.write_text("not this run", encoding="utf-8")

        result = finalize_evidence_and_cleanup(
            layout,
            {},
            pass_status=True,
            keep_evidence=True,
        )

        assert result["final_status"] == "FAIL"
        assert "identity" in result["evidence_write_error"].lower()
        assert marker.read_text(encoding="utf-8") == "not this run"
        assert not (layout.evidence_root / "three-process-evidence.json").exists()
    finally:
        if layout.root.exists():
            cleanup_run_root(layout.root)
        if os.path.lexists(layout.evidence_root):
            shutil.rmtree(layout.evidence_root)


def test_evidence_write_fails_closed_when_directory_is_missing():
    layout = create_run_layout()
    try:
        shutil.rmtree(layout.evidence_root)

        result = finalize_evidence_and_cleanup(
            layout,
            {},
            pass_status=True,
            keep_evidence=True,
        )

        assert result["final_status"] == "FAIL"
        assert "unavailable" in result["evidence_write_error"].lower()
        assert not layout.evidence_root.exists()
    finally:
        cleanup_layout(layout)


def test_evidence_junction_is_rejected_without_touching_link_target():
    import _winapi

    layout = create_run_layout()
    target = layout.evidence_root.parent / (
        f"pytest-e2e-evidence-target-{layout.run_id}"
    )
    marker = target / "other-run.marker"
    try:
        shutil.rmtree(layout.evidence_root)
        target.mkdir()
        marker.write_text("must survive", encoding="utf-8")
        _winapi.CreateJunction(
            str(target),
            str(layout.evidence_root),
        )

        try:
            validate_run_layout(layout)
        except RuntimeError as exc:
            assert "symlink" in str(exc).lower()
        else:
            raise AssertionError("Evidence junction passed layout validation")

        try:
            cleanup_layout(layout)
        except RuntimeError as exc:
            assert "symlink" in str(exc).lower()
        else:
            raise AssertionError("Evidence junction was accepted by cleanup")

        assert marker.read_text(encoding="utf-8") == "must survive"
        assert layout.evidence_root.is_junction()
    finally:
        if layout.root.exists():
            cleanup_run_root(layout.root)
        if os.path.lexists(layout.evidence_root):
            os.rmdir(layout.evidence_root)
        if target.exists():
            shutil.rmtree(target)


def test_evidence_identity_unavailable_fails_closed_and_reports_residual(
    monkeypatch,
):
    import verify_remoteagent_real_codex_e2e as harness

    created_roots: list[Path] = []

    def root_creator() -> Path:
        root = create_run_root()
        created_roots.append(root)
        return root

    def fail_identity(_path: Path):
        raise RuntimeError("injected stable identity unavailable")

    monkeypatch.setattr(
        harness,
        "_evidence_directory_identity",
        fail_identity,
    )

    evidence_root = None
    try:
        try:
            harness.create_run_layout(root_creator=root_creator)
        except HarnessInitializationError as exc:
            evidence_root = created_roots[0].parent / (
                f"pytest-e2e-evidence-"
                f"{created_roots[0].name.rsplit('-', 1)[-1]}"
            )
            assert exc.stage == "evidence_directory"
            assert exc.residual_paths == [str(evidence_root)]
            assert "injected stable identity unavailable" in str(exc)
        else:
            raise AssertionError("Identity failure did not stop initialization")

        assert created_roots[0].exists() is False
        assert evidence_root is not None
        assert evidence_root.is_dir()
    finally:
        for root in created_roots:
            if root.exists():
                cleanup_run_root(root)
        if evidence_root is not None and evidence_root.exists():
            shutil.rmtree(evidence_root)


def test_evidence_failure_and_root_cleanup_failure_report_residual_path():
    created: list[Path] = []

    def root_creator() -> Path:
        root = create_run_root()
        created.append(root)
        return root

    def evidence_creator(path: Path) -> None:
        raise OSError("injected evidence failure")

    def failing_cleanup(_root: Path) -> None:
        raise PermissionError("injected root cleanup failure")

    try:
        try:
            from verify_remoteagent_real_codex_e2e import create_run_layout

            create_run_layout(
                root_creator=root_creator,
                evidence_creator=evidence_creator,
                root_cleanup=failing_cleanup,
            )
        except HarnessInitializationError as exc:
            assert exc.stage == "evidence_directory"
            assert exc.residual_paths == [str(created[0].resolve())]
            assert isinstance(exc.cleanup_error, PermissionError)
            assert str(created[0].resolve()) in str(exc)
        else:
            raise AssertionError("Initialization failure did not preserve cleanup error")
        assert created[0].exists() is True
    finally:
        for root in created:
            if root.exists():
                cleanup_run_root(root)


def test_initialization_failure_never_starts_child_processes():
    def layout_failure():
        raise HarnessInitializationError(
            "evidence_directory",
            PermissionError("injected evidence failure"),
            residual_paths=["D:/RemoteAgent/example-residual"],
        )

    result = run_three_process_e2e(layout_factory=layout_failure)
    assert result["status"] == "FAIL"
    assert result["final_status"] == "FAIL"
    assert result["evidence_initialized"] is False
    assert result["child_processes_started"] is False
    assert result["failure_stage"] == "initialization:evidence_directory"
    assert result["residual_paths"] == ["D:/RemoteAgent/example-residual"]
