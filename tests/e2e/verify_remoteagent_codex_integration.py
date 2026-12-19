"""Explicit isolation test for the RemoteAgent Codex execution chain.

Uses real Worker, AdapterFactory, CodexAdapter, SupervisorService, Named Pipe,
Windows Job Object and installed Codex CLI, with a loopback Mock Provider and
synthetic credentials. It is intentionally not collected by ``pytest tests``.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import threading
from datetime import datetime
from pathlib import Path
from uuid import uuid4

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from sqlalchemy import create_engine, event, select
from sqlalchemy.orm import sessionmaker

from backend.adapters.factory import create_worker_adapter
from backend.adapters import codex_adapter as codex_adapter_module
from backend.adapters import codex_provider as codex_provider_module
from backend.process.ipc import NamedPipe
from backend.process.identity import process_identity_matches
from backend.process.supervisor_service import SupervisorService, SupervisorState
from backend.process import stdio as stdio_module
from backend.security.credential_store import InMemoryCredentialStore
from backend.security.redaction import redact_metadata, redact_text
from backend.services.approval_service import ApprovalService
from backend.services.task_service import TaskService
from backend.settings import Settings
from backend.storage.models import (
    AgentSession,
    Approval,
    Base,
    Project,
    SessionRecord,
    Task,
    TaskEvent,
    User,
)
from backend.workers.worker import Worker

from mock_responses_provider import (
    FORBIDDEN_MARKERS,
    MockResponsesProvider,
    REQUIRED_SUCCESS_MARKERS,
    SAFE_SENTINEL_VALUE,
    SYNTHETIC_SECRET,
    SYNTHETIC_SECRET_VALUES,
    SYNTHETIC_TEST_KEY,
    SYNTHETIC_TEST_SECRET,
    SYNTHETIC_TEST_TOKEN,
)
from support import (
    CLI_SPECS,
    MOCK_MODEL,
    cleanup_run_root,
    create_run_root,
    expected_windows_sandbox_backend,
    finalize_sandbox_write_probe,
    initialize_disposable_project,
    native_cli_version,
    package_version,
    plugin_sync_artifacts,
    prepare_sandbox_write_probe,
    probe_tool_command,
    python_executable_dir,
    read_e2e_config_evidence,
    read_sandbox_log_evidence,
    write_mock_config,
    write_probe_script,
)


def _evidence_safe(value):
    return redact_metadata(value, [SYNTHETIC_SECRET])


def verify_integration(spec, run_root: Path) -> dict:
    expected_backend = expected_windows_sandbox_backend(spec.label)
    suffix = spec.label.replace(".", "_")
    base = run_root / f"integration_{suffix}"
    database = base / "remoteagent-e2e.sqlite"
    codex_home = base / "codex_home"
    project_root = base / "project"
    sandbox_write_dir = base / "sandbox_write_probe"
    spool = base / "spool"
    logs = base / "logs"
    for directory in (base, codex_home, project_root, spool, logs):
        directory.mkdir(parents=True, exist_ok=True)
    initialize_disposable_project(project_root)
    write_probe = prepare_sandbox_write_probe(sandbox_write_dir)
    write_probe_script(project_root, write_probe.target)

    version_home = base / "native-version-codex-home"
    version_logs = base / "native-version-logs"
    version_home.mkdir(parents=True, exist_ok=True)
    version_logs.mkdir(parents=True, exist_ok=True)
    package = package_version(spec)
    native = native_cli_version(
        spec,
        codex_home=version_home,
        logs=version_logs,
    )
    version_validation = {
        "package_version": package,
        "native": native,
        "matches_expected_cli": bool(
            package == spec.label and native["matches"]
        ),
    }
    if not version_validation["matches_expected_cli"]:
        evidence = {
            "cli": spec.label,
            "status": "FAIL",
            "reason": "cli_version_mismatch",
            "version_validation": version_validation,
            "expected_backend": expected_backend,
            "agent_turn_completed": False,
            "probe_verified": False,
            "credential_environment_isolation_verified": False,
            "output_secret_redaction_verified": False,
            "sandbox_read_only_verified": False,
            "multi_agent_disabled_verified": False,
        }
        (logs / "integration-evidence.json").write_text(
            json.dumps(_evidence_safe(evidence), ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        return evidence

    provider = MockResponsesProvider(
        tool_command=probe_tool_command(project_root),
        tool_workdir=str(project_root),
        expected_secret=SYNTHETIC_SECRET,
        model=MOCK_MODEL,
    )
    provider.start()
    try:
        config_template = write_mock_config(
            codex_home,
            provider.base_url,
            windows_sandbox=expected_backend,
        )
        pipe_name = f"RemoteAgent.E2E.{uuid4().hex}"
        base_settings = dict(
            app_env="test",
            worker_adapter="codex",
            codex_provider="deepseek",
            codex_sandbox="read-only",
            codex_deepseek_home=str(codex_home),
            codex_deepseek_config_template=str(config_template),
            codex_deepseek_model=MOCK_MODEL,
            codex_deepseek_node_exe=str(spec.node_exe),
            codex_deepseek_js_entry=str(spec.js_entry),
            codex_deepseek_expected_version=spec.label,
            codex_proxy_url="http://127.0.0.1:9",
            codex_no_proxy="127.0.0.1,localhost,::1",
            supervisor_pipe_name=pipe_name,
            supervisor_spool_dir=str(spool),
            supervisor_output_memory_limit=4096,
            supervisor_output_global_limit=1024 * 1024,
            supervisor_output_execution_limit=1024 * 1024,
            worker_heartbeat_interval=0.1,
            worker_stale_after=1.0,
            worker_poll_interval=0.05,
        )
        settings = Settings(**base_settings)

        engine = create_engine(
            f"sqlite:///{database.as_posix()}",
            connect_args={"check_same_thread": False},
        )

        @event.listens_for(engine, "connect")
        def configure_sqlite(connection, _record):
            connection.execute("PRAGMA foreign_keys=ON")
            connection.execute("PRAGMA busy_timeout=5000")

        Base.metadata.create_all(engine)
        factory = sessionmaker(
            bind=engine,
            expire_on_commit=False,
            autoflush=False,
        )

        with factory() as db:
            user = User(
                username=f"e2e-{uuid4().hex}",
                display_name="E2E User",
                status="active",
            )
            project = Project(
                owner=user,
                name=f"e2e-project-{uuid4().hex[:8]}",
                root_path=str(project_root),
                project_type="managed",
                status="active",
            )
            remote_session = SessionRecord(
                user=user,
                project=project,
                title="E2E Session",
                status="active",
            )
            db.add_all([user, project, remote_session])
            db.flush()
            task = TaskService(db, settings).create(
                user,
                project_id=project.id,
                session_id=remote_session.id,
                agent_type="codex",
                task_type="agent_task",
                description="Run the fixed local environment probe.",
                priority=5,
                timeout_seconds=45,
            )
            approval = db.scalar(
                select(Approval).where(Approval.task_id == task.id)
            )
            assert approval is not None
            ApprovalService(db).decide(
                user,
                approval.id,
                approve=True,
                reason="isolated local E2E",
            )
            db.commit()
            task_id = task.id
            session_id = remote_session.id

        service = SupervisorService(factory, settings)
        service._set_state(SupervisorState.READY)
        pipe = NamedPipe(pipe_name)
        pipe_thread = threading.Thread(
            target=pipe.serve_forever,
            args=(service._dispatch,),
            name="remoteagent-e2e-supervisor-pipe",
            daemon=True,
        )
        pipe_thread.start()
        assert pipe.ready.wait(5)

        fake_store = InMemoryCredentialStore(
            {"RemoteAgent/Codex/deepseek": SYNTHETIC_SECRET}
        )
        original_store_getter = codex_provider_module.get_credential_store
        original_build_provider_env = codex_adapter_module.build_provider_env
        original_remove = stdio_module.SpoolStore.remove_execution_dir
        original_path = os.environ.get("PATH")
        spool_check = {"files": 0, "secret_found": False}

        def checked_remove(path):
            if path is not None and Path(path).exists():
                for child in Path(path).rglob("*"):
                    if child.is_file():
                        spool_check["files"] += 1
                        content = child.read_bytes()
                        if any(
                            value.encode("utf-8") in content
                            for value in SYNTHETIC_SECRET_VALUES
                        ):
                            spool_check["secret_found"] = True
            return original_remove(path)

        codex_provider_module.get_credential_store = lambda: fake_store
        def injected_provider_env(*args, **kwargs):
            extra = original_build_provider_env(*args, **kwargs)
            extra["REMOTEAGENT_TEST_KEY"] = SYNTHETIC_TEST_KEY
            extra["REMOTEAGENT_TEST_SECRET"] = SYNTHETIC_TEST_SECRET
            extra["REMOTEAGENT_TEST_TOKEN"] = SYNTHETIC_TEST_TOKEN
            extra["REMOTEAGENT_SAFE_SENTINEL"] = SAFE_SENTINEL_VALUE
            return extra

        codex_adapter_module.build_provider_env = injected_provider_env
        stdio_module.SpoolStore.remove_execution_dir = staticmethod(checked_remove)
        python_dir = str(python_executable_dir())
        os.environ["PATH"] = python_dir + os.pathsep + (original_path or "")

        captured_results = []
        worker = None
        processed = False
        try:
            adapter = create_worker_adapter(
                session_factory=factory,
                settings=settings,
            )
            original_execute = adapter.execute

            def captured_execute(*args, **kwargs):
                result = original_execute(*args, **kwargs)
                captured_results.append(result)
                return result

            adapter.execute = captured_execute
            worker = Worker(
                factory,
                settings,
                adapter=adapter,
                worker_id=f"e2e-worker-{uuid4().hex}",
            )
            worker.start()
            processed = worker.run_once()
        finally:
            if worker is not None:
                try:
                    worker.stop()
                    worker._shutdown()
                except Exception:
                    pass
            codex_provider_module.get_credential_store = original_store_getter
            codex_adapter_module.build_provider_env = original_build_provider_env
            stdio_module.SpoolStore.remove_execution_dir = staticmethod(
                original_remove
            )
            if original_path is None:
                os.environ.pop("PATH", None)
            else:
                os.environ["PATH"] = original_path
            pipe.stop()
            pipe_thread.join(timeout=2)

        summary = provider.summary()
        write_probe_result = finalize_sandbox_write_probe(write_probe)
        sandbox_log_evidence = read_sandbox_log_evidence(codex_home)
        config_evidence = read_e2e_config_evidence(config_template)
        if expected_backend == "mxc":
            backend_selected_verified = bool(
                config_evidence["windows_sandbox"] == "mxc"
                and sandbox_log_evidence["mxc_availability"] is True
                and sandbox_log_evidence["mxc_selected"]
            )
        else:
            backend_selected_verified = bool(
                config_evidence["windows_sandbox"] == "unelevated"
                and sandbox_log_evidence["selected_backend"]
                in {None, "unelevated"}
            )
        with factory() as db:
            task = db.get(Task, task_id)
            events = list(
                db.scalars(
                    select(TaskEvent)
                    .where(TaskEvent.task_id == task_id)
                    .order_by(TaskEvent.sequence)
                )
            )
            agent_session = db.scalar(
                select(AgentSession).where(
                    AgentSession.session_id == session_id,
                    AgentSession.agent_type == "codex",
                )
            )

        event_payloads = [
            {"type": event.event_type, "content": event.content, "metadata": event.metadata_json}
            for event in events
        ]
        task_payload = {
            "status": task.status if task is not None else None,
            "result_summary": task.result_summary if task is not None else None,
            "error_message": task.error_message if task is not None else None,
        }
        result_payloads = []
        for result in captured_results:
            result_payloads.append(
                {
                    "succeeded": result.succeeded,
                    "summary": result.summary,
                    "error_message": result.error_message,
                    "final_answer": result.final_answer,
                }
            )
        serialized = json.dumps(
            [event_payloads, task_payload, result_payloads],
            ensure_ascii=False,
            default=str,
        )
        secret_in_persisted = any(
            value in serialized for value in SYNTHETIC_SECRET_VALUES
        )
        stop_confirmed = any(
            event.event_type == "process.stop_confirmed" for event in events
        )
        started_event = next(
            (event for event in events if event.event_type == "process.started"),
            None,
        )
        process_stopped = False
        if started_event is not None and isinstance(started_event.metadata_json, dict):
            try:
                process_stopped = (
                    process_identity_matches(
                        int(started_event.metadata_json["pid"]),
                        datetime.fromisoformat(
                            str(started_event.metadata_json["process_started_at"])
                        ),
                    )
                    is False
                )
            except (KeyError, TypeError, ValueError):
                process_stopped = False
        service_runtimes_remaining = len(service._runtimes)
        event_types = [event.event_type for event in events]
        markers = summary["marker_seen"]
        agent_turn_completed = "turn.completed" in event_types
        agent_turn_failed = (
            "turn.failed" in event_types or "task.error" in event_types
        )
        output_secret_redaction_verified = (
            not secret_in_persisted and not spool_check["secret_found"]
        )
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
                markers[marker] for marker in environment_forbidden_markers
            )
            and not summary["policy_rejected"]
            and not summary["execution_failed"]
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
        multi_agent_disabled_verified = bool(
            summary["multi_agent_disabled"]
        )
        probe_verified = bool(
            summary["probe_state"] == "passed"
            and credential_environment_isolation_verified
            and sandbox_read_only_verified
        )
        plugin_artifacts = plugin_sync_artifacts(codex_home)
        backend_failure: tuple[str, str] | None = None
        if config_evidence["windows_sandbox"] != expected_backend:
            backend_failure = ("FAIL", "sandbox_backend_config_mismatch")
        elif expected_backend == "mxc":
            if sandbox_log_evidence["mxc_availability"] is False:
                backend_failure = ("FAIL", "mxc_capability_unavailable")
            elif sandbox_log_evidence["selected_backend"] is None:
                backend_failure = (
                    "NOT VERIFIED",
                    "mxc_selection_not_logged",
                )
            elif not sandbox_log_evidence["mxc_selected"]:
                backend_failure = ("FAIL", "mxc_backend_not_selected")
        elif (
            sandbox_log_evidence["selected_backend"] is not None
            and sandbox_log_evidence["selected_backend"] != "unelevated"
        ):
            backend_failure = ("FAIL", "unelevated_backend_not_selected")

        if not processed:
            status, reason = "NOT VERIFIED", "worker_did_not_process_task"
        elif not output_secret_redaction_verified:
            status, reason = "FAIL", "synthetic_secret_found_in_integration_output"
        elif markers["DEEPSEEK_KEY_PRESENT"] or markers["CHILD_DEEPSEEK_KEY_PRESENT"]:
            status, reason = "FAIL", "deepseek_key_visible_to_shell_or_child"
        elif markers["SENTINEL_ABSENT"] or markers["CHILD_SENTINEL_ABSENT"]:
            status, reason = "FAIL", "safe_sentinel_missing_in_probe_output"
        elif not environment_verified:
            status, reason = "FAIL", "shell_environment_sensitive_variable_present"
        elif summary["policy_rejected"]:
            status, reason = "NOT VERIFIED", "sandbox_or_approval_rejected_tool"
        elif summary["execution_failed"]:
            status, reason = "FAILED", "probe_execution_failed"
        elif not write_probe_result["host_write_preflight_ok"]:
            status, reason = "FAILED", "host_write_preflight_failed"
        elif write_probe_result["target_created_after_sandbox"]:
            status, reason = "FAIL", "sandbox_write_allowed"
        elif write_not_blocked_markers:
            status, reason = "FAIL", "sandbox_write_error_marker_present"
        elif summary["multi_agent_tool_names"]:
            status, reason = "FAIL", "multi_agent_disable_ineffective"
        elif backend_failure is not None:
            status, reason = backend_failure
        elif plugin_artifacts:
            status, reason = "NOT VERIFIED", "offline_plugin_sync_not_disabled"
        elif not stop_confirmed or not process_stopped or service_runtimes_remaining:
            status, reason = "FAILED", "message_process_release_not_confirmed"
        elif (
            probe_verified
            and credential_environment_isolation_verified
            and output_secret_redaction_verified
            and sandbox_read_only_verified
            and multi_agent_disabled_verified
            and agent_turn_completed
            and task is not None
            and task.status == "succeeded"
            and agent_session is not None
            and agent_session.native_session_id
        ):
            status, reason = "PASS", "remoteagent_chain_and_environment_pass"
        elif agent_turn_completed and not probe_verified:
            status, reason = "NOT VERIFIED", "agent_turn_completed_without_probe_verification"
        else:
            status, reason = "NOT VERIFIED", "integration_markers_incomplete"

        evidence = {
            "cli": spec.label,
            "status": status,
            "reason": reason,
            "processed": processed,
            "provider": summary,
            "spool": spool_check,
            "version_validation": version_validation,
            "expected_backend": expected_backend,
            "backend_runtime_verified": backend_selected_verified,
            "mxc": sandbox_log_evidence,
            "config_evidence": config_evidence,
            "sandbox_write": write_probe_result,
            "configured_sandbox": {
                "expected_backend": expected_backend,
                "windows.sandbox": config_evidence["windows_sandbox"],
                "sandbox_argv": "read-only",
                "approval_policy_override": None,
                "agents.enabled": config_evidence["agents_enabled"],
                "features.multi_agent_v2": config_evidence["multi_agent_v2"],
                "shell_environment_policy.inherit": config_evidence[
                    "shell_environment_policy_inherit"
                ],
                "shell_environment_policy.ignore_default_excludes": (
                    config_evidence[
                        "shell_environment_policy_ignore_default_excludes"
                    ]
                ),
                "shell_environment_policy.set_entries": config_evidence[
                    "shell_environment_policy_set_entries"
                ],
                "prefix_rule_allow_created": False,
            },
            "agent_turn_completed": agent_turn_completed,
            "agent_turn_failed": agent_turn_failed,
            "probe_verified": probe_verified,
            "credential_environment_isolation_verified": (
                credential_environment_isolation_verified
            ),
            "sandbox_read_only_verified": sandbox_read_only_verified,
            "multi_agent_disabled_verified": multi_agent_disabled_verified,
            "output_secret_redaction_verified": (
                output_secret_redaction_verified
            ),
            "secret_in_task_events_task_or_adapter_result": secret_in_persisted,
            "plugin_sync_artifacts_present": plugin_artifacts,
            "task": task_payload,
            "event_types": event_types,
            "stop_confirmed": stop_confirmed,
            "process_stopped": process_stopped,
            "service_runtimes_remaining": service_runtimes_remaining,
            "native_session_present": bool(
                agent_session is not None and agent_session.native_session_id
            ),
            "adapter_result": result_payloads,
            "task_events": _evidence_safe(event_payloads),
        }
        (logs / "integration-evidence.json").write_text(
            json.dumps(_evidence_safe(evidence), ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        engine.dispose()
        return evidence
    finally:
        provider.stop()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--cli",
        choices=["all", *CLI_SPECS.keys()],
        default="0.164.0",
    )
    parser.add_argument("--keep-temp", action="store_true")
    args = parser.parse_args(argv)

    selected = (
        list(CLI_SPECS.values())
        if args.cli == "all"
        else [CLI_SPECS[args.cli]]
    )
    run_root = create_run_root()
    results = []
    for spec in selected:
        try:
            results.append(verify_integration(spec, run_root))
        except Exception as exc:
            results.append(
                {
                    "cli": spec.label,
                    "status": "FAILED",
                    "reason": "integration_harness_exception",
                    "harness_error_type": type(exc).__name__,
                    "agent_turn_completed": False,
                    "probe_verified": False,
                    "credential_environment_isolation_verified": False,
                    "output_secret_redaction_verified": False,
                    "sandbox_read_only_verified": False,
                    "multi_agent_disabled_verified": False,
                }
            )

    all_passed = all(item["status"] == "PASS" for item in results)
    preserved = args.keep_temp or not all_passed
    if not preserved:
        cleanup_run_root(run_root)
    print(
        json.dumps(
            {
                "run_root": str(run_root) if preserved else None,
                "temp_preserved": preserved,
                "all_passed": all_passed,
                "results": results,
            },
            ensure_ascii=False,
            default=str,
        )
    )
    return 0 if all_passed else 2


if __name__ == "__main__":
    raise SystemExit(main())
