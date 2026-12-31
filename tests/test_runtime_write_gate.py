import ctypes
import os
import os
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import pytest
from sqlalchemy import select
from sqlalchemy.orm import sessionmaker

from backend.process.ipc import WriteGateClosed
from backend.process.supervisor import ProcessSupervisor
from backend.process.windows_job import (
    ProcessTreeTerminationUnconfirmed,
)
from backend.process.supervisor_service import (
    _ExecutionStopUnconfirmed,
    ExecutionRuntime,
    SupervisorService,
    SupervisorState,
    ValidatedCodexStart,
)
from backend.security.policy_engine import (
    GENERIC_AGENT_OPERATION,
    GENERIC_CODEX_READ_ONLY_PROFILE,
    GENERIC_CODEX_WORKSPACE_WRITE_PROFILE,
    PROJECT_FILE_CREATE_PROFILE,
)
from backend.security.policy_runtime import (
    parse_policy_decision,
    resolve_execution_profile,
    task_execution_sandbox,
    task_requires_write_admission,
)
from backend.adapters.base import AdapterResult, TaskTimedOut
from backend.adapters.codex_adapter import CodexAdapter
from backend.adapters.codex_cli import validate_codex_config_bytes
from backend.adapters.codex_cli import PinnedCodexConfig
from backend.adapters.codex_provider import resolve_provider
from backend.services.approval_service import ApprovalService
from backend.services.errors import DomainError
from backend.services.project_change_service import (
    capture_project_snapshot,
    compare_project_snapshots,
)
from backend.services.project_service import ProjectService
from backend.services.runtime_write_gate import read_runtime_write_gate
from backend.services.project_write_authorization import (
    validate_project_write_task,
)
from backend.services.session_service import SessionService
from backend.services.task_service import TaskService
from backend.settings import Settings
from backend.storage.models import (
    Approval,
    RuntimeWriteGate,
    Task,
    TaskEvent,
    Worker as WorkerRecord,
)
from backend.storage.models.base import utc_now
from backend.services.task_state_machine import (
    TaskStateMachine,
    append_event,
)
from backend.services.workspace_directory_guard import pin_directory
from backend.workers.worker import Worker
from backend.workers.scheduler import Scheduler
from backend.workers.scheduler import ExecutionClaim


def _write_settings(tmp_path):
    managed = tmp_path / "managed"
    managed.mkdir(exist_ok=True)
    return Settings(
        app_env="test",
        worker_adapter="codex",
        codex_provider="deepseek",
        codex_sandbox="workspace-write",
        managed_projects_root=str(managed),
    )


def _managed_project_and_session(db, user, settings, name="WriteProject"):
    project = ProjectService(db, settings).create(
        user,
        name=name,
        project_type="managed",
        root_path=None,
        description=None,
    )
    session = SessionService(db, settings).create(
        user,
        project_id=project.id,
        title="Write Session",
    )
    return project, session


def _set_gate(db, state="open", epoch=1):
    row = db.get(RuntimeWriteGate, 1)
    if row is None:
        row = RuntimeWriteGate(
            id=1,
            state=state,
            epoch=epoch,
            updated_at=utc_now(),
            updated_by="test",
        )
        db.add(row)
    else:
        row.state = state
        row.epoch = epoch
    db.commit()
    return row


def _write_task(db, user, project, session, settings):
    return TaskService(db, settings).create_project_file_operation_task(
        user,
        project_id=project.id,
        session_id=session.id,
        agent_type="codex",
        task_type="agent_task",
        description="Modify a file",
        priority=5,
        timeout_seconds=60,
        operations=[
            {
                "operation": "create_directory",
                "relative_path": "controlled-write",
                "overwrite": False,
                "maximum_size": 1024,
            },
            {
                "operation": "create_file",
                "relative_path": "controlled-write/result.txt",
                "encoding": "utf-8",
                "content": "controlled result",
                "overwrite": False,
                "maximum_size": 1024,
            },
        ],
    )


def _generic_write_task(db, user, project, session, settings):
    return TaskService(db, settings)._create(
        user,
        project_id=project.id,
        session_id=session.id,
        agent_type="codex",
        task_type="agent_task",
        description="Generic workspace-write task without FOS",
        priority=5,
        timeout_seconds=60,
        validation=None,
        operation_type=GENERIC_AGENT_OPERATION,
        requested_sandbox="workspace-write",
    )


def _idle_worker(db, worker_id="scheduler-worker"):
    worker = WorkerRecord(
        worker_id=worker_id,
        instance_id=__import__("uuid").uuid4(),
        status="idle",
        current_task_id=None,
        last_heartbeat=utc_now(),
    )
    db.add(worker)
    db.commit()
    return worker


def _validated_write_start(managed, tmp_path):
    settings = _write_settings(tmp_path)
    spec = resolve_provider(settings)
    config_dir = tmp_path / "codex_home"
    config_dir.mkdir(exist_ok=True)
    config_path = config_dir / "config.toml"
    raw = __import__("pathlib").Path(
        "config/codex/deepseek_config.toml"
    ).read_bytes()
    config_path.write_bytes(raw)
    digest = validate_codex_config_bytes(
        raw,
        settings=settings,
        spec=spec,
    )
    snapshot = capture_project_snapshot(managed.root_path)
    return ValidatedCodexStart(
        invocation=SimpleNamespace(
            sandbox="workspace-write",
            controlled_file_operations=False,
        ),
        root_identity=tuple(snapshot.root_identity),
        config_path=config_path,
        config_sha256=digest,
    )


def test_normal_task_is_read_only_even_when_worker_supports_workspace_write(
    db,
    user,
    project,
    remote_session,
    tmp_path,
):
    settings = _write_settings(tmp_path)
    task = TaskService(db, settings).create(
        user,
        project_id=project.id,
        session_id=remote_session.id,
        agent_type="codex",
        task_type="agent_task",
        description="Inspect only",
        priority=5,
        timeout_seconds=60,
    )
    decision = parse_policy_decision(task.policy_decision_json)
    assert decision.execution_profile_id == GENERIC_CODEX_READ_ONLY_PROFILE


def test_project_write_task_gets_exact_profile_and_mapped_is_rejected(
    db,
    user,
    project,
    remote_session,
    tmp_path,
):
    settings = _write_settings(tmp_path)
    _set_gate(db, state="closed", epoch=1)
    managed, session = _managed_project_and_session(
        db,
        user,
        settings,
    )
    task = _write_task(db, user, managed, session, settings)
    decision = parse_policy_decision(task.policy_decision_json)
    assert (
        decision.execution_profile_id
        == PROJECT_FILE_CREATE_PROFILE
    )
    assert task.status == "pending_approval"

    with pytest.raises(DomainError, match="managed Project"):
        _write_task(
            db,
            user,
            project,
            remote_session,
            settings,
        )
    db.rollback()


def test_ordinary_generic_workspace_write_remains_supported_without_fos(
    db,
    user,
    tmp_path,
):
    settings = _write_settings(tmp_path)
    _set_gate(db, state="closed", epoch=1)
    managed, session = _managed_project_and_session(
        db,
        user,
        settings,
    )
    task = _generic_write_task(
        db,
        user,
        managed,
        session,
        settings,
    )
    decision = parse_policy_decision(task.policy_decision_json)
    assert decision.rule_id == "generic_agent_prompt"
    assert (
        decision.execution_profile_id
        == GENERIC_CODEX_WORKSPACE_WRITE_PROFILE
    )
    assert "project.file_create" not in decision.execution_capabilities
    assert decision.file_operation_set_sha256 is None
    assert task_execution_sandbox(task) == "workspace-write"
    assert task_requires_write_admission(task) is True

    approval = db.scalar(
        select(Approval).where(Approval.task_id == task.id)
    )
    ApprovalService(db, settings=settings).decide(
        user,
        approval.id,
        approve=True,
        reason="approve ordinary generic write",
    )
    db.refresh(task)
    assert task.status == "queued"
    revalidated = validate_project_write_task(
        db,
        settings,
        task,
        require_approval_binding=True,
    )
    assert revalidated.authorized


def test_worker_revalidation_detects_approved_root_identity_change(
    db,
    user,
    tmp_path,
):
    settings = _write_settings(tmp_path)
    _set_gate(db, state="open", epoch=1)
    managed, session = _managed_project_and_session(
        db,
        user,
        settings,
    )
    task = _write_task(db, user, managed, session, settings)
    approval = db.scalar(
        select(Approval).where(Approval.task_id == task.id)
    )
    ApprovalService(db, settings=settings).decide(
        user,
        approval.id,
        approve=True,
        reason="approve",
    )
    db.commit()
    db.refresh(approval)
    assert isinstance(
        approval.decision_details.get("project_root_identity"),
        list,
    )
    approval.decision_details = {
        **approval.decision_details,
        "project_root_identity": [0, 0],
    }
    db.commit()
    result = validate_project_write_task(
        db,
        settings,
        task,
        require_approval_binding=True,
    )
    assert not result.authorized
    assert result.reason_code == "project_target_changed"


def test_read_only_worker_profile_cannot_claim_project_write_task(
    db,
    user,
    tmp_path,
):
    settings = _write_settings(tmp_path)
    _set_gate(db, state="open", epoch=1)
    managed, session = _managed_project_and_session(
        db,
        user,
        settings,
    )
    task = _write_task(db, user, managed, session, settings)
    approval = db.scalar(
        select(Approval).where(Approval.task_id == task.id)
    )
    ApprovalService(db, settings=settings).decide(
        user,
        approval.id,
        approve=True,
        reason="approve",
    )
    db.commit()
    worker = WorkerRecord(
        worker_id="read-only-worker",
        instance_id=__import__("uuid").uuid4(),
        status="idle",
        current_task_id=None,
        last_heartbeat=utc_now(),
    )
    db.add(worker)
    db.commit()
    read_only = Settings(
        app_env="test",
        worker_adapter="codex",
        codex_sandbox="read-only",
    )
    assert (
        Scheduler(
            db,
            runtime_profile=__import__(
                "backend.security.policy_runtime",
                fromlist=["resolve_execution_profile"],
            ).resolve_execution_profile(read_only),
            settings=read_only,
        ).claim_next(worker.worker_id, worker.instance_id)
        is None
    )
    db.refresh(task)
    assert task.status == "queued"
    event = db.scalar(
        select(TaskEvent).where(
            TaskEvent.task_id == task.id,
            TaskEvent.event_type == "task.policy_execution_blocked",
        )
    )
    assert event is not None


def test_closed_gate_allows_write_task_creation_and_owner_approval(
    db,
    user,
    tmp_path,
):
    settings = _write_settings(tmp_path)
    _set_gate(db, state="closed", epoch=1)
    managed, session = _managed_project_and_session(
        db,
        user,
        settings,
    )
    task = _write_task(db, user, managed, session, settings)
    approval = db.scalar(
        select(Approval).where(Approval.task_id == task.id)
    )
    assert task.status == "pending_approval"
    assert approval.status == "pending"
    decision = parse_policy_decision(task.policy_decision_json)
    assert (
        decision.execution_profile_id
        == PROJECT_FILE_CREATE_PROFILE
    )

    approved = ApprovalService(db, settings=settings).decide(
        user,
        approval.id,
        approve=True,
        reason="approve while gate is closed",
    )
    assert approved.status == "approved"
    db.expire_all()
    assert db.get(Approval, approval.id).status == "approved"
    assert db.get(Task, task.id).status == "queued"
    assert read_runtime_write_gate(db).state == "closed"
    failure = db.scalar(
        select(TaskEvent).where(
            TaskEvent.task_id == task.id,
            TaskEvent.event_type
            == "task.approval_revalidation_failed",
        )
    )
    assert failure is None
    revalidated = validate_project_write_task(
        db,
        settings,
        db.get(Task, task.id),
        require_approval_binding=True,
    )
    assert revalidated.authorized


@pytest.mark.parametrize("gate_state", ["closed", "unavailable"])
def test_scheduler_waits_for_gate_and_claims_read_only_task(
    db,
    user,
    tmp_path,
    gate_state,
):
    settings = _write_settings(tmp_path)
    if gate_state == "closed":
        _set_gate(db, state="closed", epoch=1)
    managed, session = _managed_project_and_session(
        db,
        user,
        settings,
    )
    write_task = _write_task(
        db,
        user,
        managed,
        session,
        settings,
    )
    write_approval = db.scalar(
        select(Approval).where(Approval.task_id == write_task.id)
    )
    ApprovalService(db, settings=settings).decide(
        user,
        write_approval.id,
        approve=True,
        reason="approve",
    )
    write_task_id = write_task.id
    db.expire_all()
    write_task = db.get(Task, write_task_id)
    write_task.priority = 9
    db.commit()

    read_task = TaskService(db, settings).create(
        user,
        project_id=managed.id,
        session_id=session.id,
        agent_type="codex",
        task_type="agent_task",
        description="Inspect only",
        priority=1,
        timeout_seconds=60,
    )
    read_task_id = read_task.id
    read_approval = db.scalar(
        select(Approval).where(Approval.task_id == read_task.id)
    )
    ApprovalService(db, settings=settings).decide(
        user,
        read_approval.id,
        approve=True,
        reason="approve read-only task",
    )
    db.expire_all()
    assert db.get(Task, write_task_id).status == "queued"
    assert db.get(Task, read_task_id).status == "queued"

    worker = _idle_worker(db, f"gate-{gate_state}-worker")
    claim = Scheduler(
        db,
        runtime_profile=resolve_execution_profile(settings),
        settings=settings,
    ).claim_next(worker.worker_id, worker.instance_id)

    assert claim is not None
    assert claim.task_id == read_task_id
    db.expire_all()
    assert db.get(Task, write_task_id).status == "queued"
    assert db.get(Task, read_task_id).status == "running"
    assert db.get(WorkerRecord, worker.id).current_task_id == read_task_id
    assert (
        db.scalar(
            select(TaskEvent.id).where(
                TaskEvent.task_id == write_task_id,
                TaskEvent.event_type
                == "task.policy_execution_blocked",
            )
        )
        is None
    )
    assert (
        db.scalar(
            select(TaskEvent.id).where(
                TaskEvent.task_id == write_task_id,
                TaskEvent.event_type.in_(
                    {"task.started", "execution.created"}
                ),
            )
        )
        is None
    )


def test_scheduler_claims_approved_write_task_after_gate_opens(
    db,
    user,
    tmp_path,
):
    settings = _write_settings(tmp_path)
    _set_gate(db, state="closed", epoch=1)
    managed, session = _managed_project_and_session(
        db,
        user,
        settings,
    )
    task = _write_task(db, user, managed, session, settings)
    approval = db.scalar(
        select(Approval).where(Approval.task_id == task.id)
    )
    ApprovalService(db, settings=settings).decide(
        user,
        approval.id,
        approve=True,
        reason="approve",
    )
    db.expire_all()
    assert db.get(Task, task.id).status == "queued"

    _set_gate(db, state="open", epoch=2)
    worker = _idle_worker(db, "open-gate-worker")
    claim = Scheduler(
        db,
        runtime_profile=resolve_execution_profile(settings),
        settings=settings,
    ).claim_next(worker.worker_id, worker.instance_id)

    assert claim is not None
    assert claim.task_id == task.id
    db.expire_all()
    assert db.get(Task, task.id).status == "running"
    assert db.get(WorkerRecord, worker.id).current_task_id == task.id
    assert (
        db.scalar(
            select(TaskEvent.id).where(
                TaskEvent.task_id == task.id,
                TaskEvent.event_type == "execution.created",
            )
        )
        is not None
    )


def test_scheduler_does_not_claim_unapproved_write_task_when_gate_opens(
    db,
    user,
    tmp_path,
):
    settings = _write_settings(tmp_path)
    _set_gate(db, state="open", epoch=1)
    managed, session = _managed_project_and_session(
        db,
        user,
        settings,
    )
    task = _write_task(db, user, managed, session, settings)
    task.status = "queued"
    db.commit()
    worker = _idle_worker(db, "unapproved-write-worker")

    claim = Scheduler(
        db,
        runtime_profile=resolve_execution_profile(settings),
        settings=settings,
    ).claim_next(worker.worker_id, worker.instance_id)

    assert claim is None
    db.expire_all()
    assert db.get(Task, task.id).status == "queued"
    assert db.get(WorkerRecord, worker.id).current_task_id is None
    blocked = db.scalar(
        select(TaskEvent).where(
            TaskEvent.task_id == task.id,
            TaskEvent.event_type == "task.policy_execution_blocked",
        )
    )
    assert blocked is not None


def test_scheduler_gate_read_failure_does_not_claim_write_task(
    db,
    user,
    tmp_path,
    monkeypatch,
):
    settings = _write_settings(tmp_path)
    _set_gate(db, state="closed", epoch=1)
    managed, session = _managed_project_and_session(
        db,
        user,
        settings,
    )
    task = _write_task(db, user, managed, session, settings)
    approval = db.scalar(
        select(Approval).where(Approval.task_id == task.id)
    )
    ApprovalService(db, settings=settings).decide(
        user,
        approval.id,
        approve=True,
        reason="approve",
    )
    worker = _idle_worker(db, "gate-read-error-worker")

    def fail_gate_read(_db):
        raise RuntimeError("gate read failed")

    monkeypatch.setattr(
        "backend.workers.scheduler.read_runtime_write_gate",
        fail_gate_read,
    )
    with pytest.raises(RuntimeError, match="gate read failed"):
        Scheduler(
            db,
            runtime_profile=resolve_execution_profile(settings),
            settings=settings,
        ).claim_next(worker.worker_id, worker.instance_id)

    db.expire_all()
    assert db.get(Task, task.id).status == "queued"
    assert db.get(WorkerRecord, worker.id).current_task_id is None
    assert (
        db.scalar(
            select(TaskEvent.id).where(
                TaskEvent.task_id == task.id,
                TaskEvent.event_type.in_(
                    {"task.started", "execution.created"}
                ),
            )
        )
        is None
    )


def test_gate_close_cancels_queued_write_task_only(
    engine,
    db,
    user,
    project,
    remote_session,
    tmp_path,
):
    settings = _write_settings(tmp_path)
    row = _set_gate(db, state="open", epoch=1)
    managed, session = _managed_project_and_session(
        db,
        user,
        settings,
    )
    write_task = _write_task(db, user, managed, session, settings)
    write_approval = db.scalar(
        select(Approval).where(Approval.task_id == write_task.id)
    )
    ApprovalService(db, settings=settings).decide(
        user,
        write_approval.id,
        approve=True,
        reason="approve",
    )
    db.commit()
    read_task = TaskService(db, settings).create(
        user,
        project_id=project.id,
        session_id=remote_session.id,
        agent_type="codex",
        task_type="agent_task",
        description="read only",
        priority=5,
        timeout_seconds=60,
    )
    read_approval = db.scalar(
        select(Approval).where(Approval.task_id == read_task.id)
    )
    ApprovalService(db, settings=settings).decide(
        user,
        read_approval.id,
        approve=True,
        reason="approve",
    )
    db.commit()

    service = SupervisorService(
        sessionmaker(bind=engine, expire_on_commit=False),
        settings,
    )
    service._state = SupervisorState.READY
    service._write_gate_state = "open"
    service._write_gate_epoch = row.epoch
    service._write_gate_set(False)
    db.expire_all()
    assert db.get(Task, write_task.id).status == "cancelled"
    assert db.get(Task, read_task.id).status == "queued"


def test_write_gate_close_serializes_with_admission_mutex(
    engine,
    db,
    tmp_path,
):
    settings = _write_settings(tmp_path)
    row = _set_gate(db, state="open", epoch=1)
    service = SupervisorService(
        sessionmaker(bind=engine, expire_on_commit=False),
        settings,
    )
    service._state = SupervisorState.READY
    service._write_gate_state = "open"
    service._write_gate_epoch = row.epoch
    entered = threading.Event()
    release = threading.Event()

    def hold_admission():
        with service._write_admission_lock:
            entered.set()
            release.wait(5)

    holder = threading.Thread(target=hold_admission)
    holder.start()
    assert entered.wait(2)
    closer = threading.Thread(
        target=lambda: service._write_gate_set(False)
    )
    closer.start()
    time.sleep(0.1)
    assert closer.is_alive()
    release.set()
    holder.join(5)
    closer.join(5)
    assert not closer.is_alive()
    with sessionmaker(bind=engine)() as fresh:
        assert read_runtime_write_gate(fresh).state == "closed"


def test_gate_close_waits_for_inflight_write_start_then_terminates_job(
    engine,
    db,
    user,
    tmp_path,
    monkeypatch,
):
    settings = _write_settings(tmp_path)
    row = _set_gate(db, state="open", epoch=1)
    managed, session = _managed_project_and_session(
        db,
        user,
        settings,
    )
    task = _write_task(db, user, managed, session, settings)
    task.status = "queued"
    db.commit()
    worker = WorkerRecord(
        worker_id="race-worker",
        instance_id=__import__("uuid").uuid4(),
        status="idle",
        current_task_id=None,
        last_heartbeat=utc_now(),
    )
    db.add(worker)
    db.commit()
    entered = threading.Event()
    release = threading.Event()
    closed = []

    class FakeProcess:
        returncode = 1

    class FakeManaged:
        process_id = 4242
        process_started_at = utc_now()
        process = FakeProcess()

    class FakeController:
        def __init__(self, **_kwargs):
            pass

        def create_job(self):
            return "job"

        def start(self, *_args, before_resume=None, **_kwargs):
            managed_process = FakeManaged()
            if before_resume is not None:
                before_resume(managed_process)
            entered.set()
            release.wait(5)
            return managed_process

        def close(self):
            closed.append(True)

    monkeypatch.setattr(
        "backend.process.supervisor_service.ProcessSupervisor",
        FakeController,
    )
    service = SupervisorService(
        sessionmaker(bind=engine, expire_on_commit=False),
        settings,
    )
    service._state = SupervisorState.READY
    service._write_gate_state = "open"
    service._write_gate_epoch = row.epoch
    monkeypatch.setattr(
        service,
        "_validate_codex_start",
        lambda *_args: _validated_write_start(
            managed,
            tmp_path,
        ),
    )
    execution_id = __import__("uuid").uuid4()
    job_id = __import__("uuid").uuid4()
    start_result = {}

    def start_write():
        start_result["value"] = service._start_process(
            worker,
            task,
            execution_id,
            job_id,
            {
                "argv": ["node", "codex.js", "exec"],
                "cwd": managed.root_path,
                "env": {},
            },
        )

    starter = threading.Thread(target=start_write)
    starter.start()
    assert entered.wait(3)
    closer = threading.Thread(
        target=lambda: service._write_gate_set(False)
    )
    closer.start()
    time.sleep(0.1)
    assert closer.is_alive()
    release.set()
    starter.join(5)
    closer.join(5)
    assert not starter.is_alive()
    assert not closer.is_alive()
    assert start_result["value"]["pid"] == 4242
    assert closed == [True]
    assert service._runtimes[execution_id].stopped is True
    events = list(
        db.scalars(
            select(TaskEvent.event_type).where(
                TaskEvent.task_id == task.id
            )
        )
    )
    assert "execution.write_admitted" in events
    assert "process.process_created" in events
    assert "process.started" in events
    assert "process.stop_confirmed" in events
    service._acknowledge_finished(execution_id)


def test_unconfirmed_gate_stop_keeps_task_worker_and_project_locked(
    engine,
    db,
    user,
    tmp_path,
    monkeypatch,
):
    settings = _write_settings(tmp_path)
    row = _set_gate(db, state="open", epoch=1)
    managed, session = _managed_project_and_session(
        db,
        user,
        settings,
    )
    task = _write_task(db, user, managed, session, settings)
    approval = db.scalar(
        select(Approval).where(Approval.task_id == task.id)
    )
    ApprovalService(db, settings=settings).decide(
        user,
        approval.id,
        approve=True,
        reason="approve",
    )
    db.commit()
    task_instance = __import__("uuid").uuid4()
    worker = WorkerRecord(
        worker_id="locked-worker",
        instance_id=task_instance,
        status="running",
        current_task_id=task.id,
        last_heartbeat=utc_now(),
    )
    db.add(worker)
    TaskStateMachine(db).transition(
        task.id,
        "running",
        "task.started",
    )
    db.commit()
    execution_id = __import__("uuid").uuid4()
    job_id = __import__("uuid").uuid4()

    class FailingController:
        def close(self):
            raise RuntimeError("stop not confirmed")

    service = SupervisorService(
        sessionmaker(bind=engine, expire_on_commit=False),
        settings,
    )
    service._state = SupervisorState.READY
    service._write_gate_state = "open"
    service._write_gate_epoch = row.epoch
    service._runtimes[execution_id] = ExecutionRuntime(
        task.id,
        execution_id,
        job_id,
        worker.worker_id,
        worker.instance_id,
        FailingController(),
        sandbox_mode="workspace-write",
        write_admitted=True,
        gate_epoch=row.epoch,
    )
    service._write_gate_set(False)
    db.expire_all()
    assert db.get(Task, task.id).status == "running"
    refreshed_worker = db.scalar(
        select(WorkerRecord).where(
            WorkerRecord.worker_id == worker.worker_id
        )
    )
    assert refreshed_worker.current_task_id == task.id
    stop_confirmed = db.scalar(
        select(TaskEvent.id).where(
            TaskEvent.task_id == task.id,
            TaskEvent.event_type == "process.stop_confirmed",
        )
    )
    assert stop_confirmed is None
    assert service.state is SupervisorState.READY
    stop_unconfirmed = db.scalar(
        select(TaskEvent.id).where(
            TaskEvent.task_id == task.id,
            TaskEvent.event_type == "process.stop_unconfirmed",
        )
    )
    assert stop_unconfirmed is not None

    monkeypatch.setattr(
        service,
        "_authorize",
        lambda *_args: (
            refreshed_worker,
            db.get(Task, task.id),
            execution_id,
            job_id,
        ),
    )
    with pytest.raises(RuntimeError, match="stop unconfirmed"):
        service._dispatch(
            {"operation": "terminate", "exit_code": 1},
            os.getpid(),
        )
    assert service.state is SupervisorState.READY
    assert service._write_gate_state == "closed"

    read_task = TaskService(db, settings).create(
        user,
        project_id=managed.id,
        session_id=session.id,
        agent_type="codex",
        task_type="agent_task",
        description="read only remains available",
        priority=5,
        timeout_seconds=60,
    )
    read_worker = WorkerRecord(
        worker_id="readonly-worker",
        instance_id=__import__("uuid").uuid4(),
        status="running",
        current_task_id=read_task.id,
        last_heartbeat=utc_now(),
    )
    db.add(read_worker)
    db.commit()

    class ReadOnlyManaged:
        process_id = 5151
        process_started_at = utc_now()

        class _Process:
            returncode = 0

        process = _Process()

    class ReadOnlyController:
        def __init__(self, **_kwargs):
            pass

        def create_job(self):
            return "job"

        def start(self, *_args, **_kwargs):
            return ReadOnlyManaged()

        def close(self):
            return None

    monkeypatch.setattr(
        "backend.process.supervisor_service.ProcessSupervisor",
        ReadOnlyController,
    )
    read_execution = __import__("uuid").uuid4()
    read_job = __import__("uuid").uuid4()
    started = service._start_process(
        read_worker,
        read_task,
        read_execution,
        read_job,
        {
            "argv": [sys.executable, "-c", "pass"],
            "cwd": str(tmp_path),
            "env": {},
        },
    )
    assert started["pid"] == 5151
    service._terminate_execution(read_execution, read_job, 0)
    service._acknowledge_finished(read_execution)


@pytest.mark.parametrize(
    ("failure_mode", "expected_state"),
    [
        ("still_active", SupervisorState.READY),
        ("inventory_overflow", SupervisorState.DEGRADED),
    ],
)
def test_monitor_worker_write_stop_failure_classification(
    engine,
    db,
    user,
    tmp_path,
    monkeypatch,
    failure_mode,
    expected_state,
):
    settings = _write_settings(tmp_path)
    _set_gate(db, state="open", epoch=1)
    managed, session = _managed_project_and_session(
        db,
        user,
        settings,
    )
    task = _write_task(db, user, managed, session, settings)
    approval = db.scalar(
        select(Approval).where(Approval.task_id == task.id)
    )
    ApprovalService(db, settings=settings).decide(
        user,
        approval.id,
        approve=True,
        reason="approve",
    )
    execution_id = __import__("uuid").uuid4()
    job_id = __import__("uuid").uuid4()
    worker_instance = __import__("uuid").uuid4()
    worker = WorkerRecord(
        worker_id="monitor-write-worker",
        instance_id=worker_instance,
        process_id=999999,
        process_started_at=utc_now(),
        status="running",
        current_task_id=task.id,
        last_heartbeat=utc_now(),
    )
    db.add(worker)
    TaskStateMachine(db).transition(
        task.id,
        "running",
        "task.started",
    )
    append_event(
        db,
        task,
        "execution.created",
        metadata={
            "execution_id": str(execution_id),
            "job_id": str(job_id),
            "worker_id": worker.worker_id,
            "worker_instance_id": str(worker_instance),
        },
    )
    append_event(
        db,
        task,
        "process.start_requested",
        metadata={
            "execution_id": str(execution_id),
            "job_id": str(job_id),
        },
    )
    db.commit()
    service = SupervisorService(
        sessionmaker(bind=engine, expire_on_commit=False),
        settings,
    )
    service._state = SupervisorState.READY
    monkeypatch.setattr(
        "backend.process.supervisor_service.process_identity_matches",
        lambda *_args: False,
    )
    def recover_named_job(*_args, **_kwargs):
        if failure_mode == "inventory_overflow":
            raise RuntimeError(
                "Job Object contains too many processes to verify safely"
            )
        return 1

    monkeypatch.setattr(
        ProcessSupervisor,
        "recover_named_job",
        staticmethod(recover_named_job),
    )
    service._monitor_workers()
    assert service.state is expected_state
    db.expire_all()
    assert db.get(Task, task.id).status == "running"
    assert (
        db.scalar(
            select(WorkerRecord).where(
                WorkerRecord.id == worker.id
            )
        ).current_task_id
        == task.id
    )
    assert db.scalar(
        select(TaskEvent.id).where(
            TaskEvent.task_id == task.id,
            TaskEvent.event_type == "process.stop_confirmed",
        )
    ) is None
    stop_unconfirmed = db.scalar(
        select(TaskEvent.id).where(
            TaskEvent.task_id == task.id,
            TaskEvent.event_type == "process.stop_unconfirmed",
        )
    )
    if failure_mode == "still_active":
        assert stop_unconfirmed is not None
    else:
        assert stop_unconfirmed is None
    service.pipe.ready.set()
    service._recover_all()
    assert service.state is expected_state
    db.expire_all()
    assert db.get(Task, task.id).status == "running"


def test_ensure_stopped_preserves_ledger_and_nonwrite_errors(
    engine,
    tmp_path,
    monkeypatch,
):
    settings = _write_settings(tmp_path)
    service = SupervisorService(
        sessionmaker(bind=engine, expire_on_commit=False),
        settings,
    )
    task_id = __import__("uuid").uuid4()
    execution_id = __import__("uuid").uuid4()
    job_id = __import__("uuid").uuid4()
    base = {
        "execution_id": str(execution_id),
        "job_id": str(job_id),
    }
    start_event = SimpleNamespace(
        task_id=task_id,
        event_type="process.start_requested",
        metadata_json=base,
    )
    started_event = SimpleNamespace(
        task_id=task_id,
        event_type="process.started",
        metadata_json=base,
    )
    def missing_job(*_args, **_kwargs):
        raise ctypes.WinError(2)

    monkeypatch.setattr(
        ProcessSupervisor,
        "recover_named_job",
        staticmethod(missing_job),
    )
    with pytest.raises(RuntimeError, match="Job is absent") as ledger_error:
        service._ensure_stopped(
            task_id,
            execution_id,
            job_id,
            [start_event, started_event],
            workspace_write=True,
        )
    assert not isinstance(
        ledger_error.value,
        _ExecutionStopUnconfirmed,
    )

    def unconfirmed_nonwrite(*_args, **_kwargs):
        raise ProcessTreeTerminationUnconfirmed(
            "Process tree termination was not confirmed"
        )

    monkeypatch.setattr(
        ProcessSupervisor,
        "recover_named_job",
        staticmethod(unconfirmed_nonwrite),
    )
    with pytest.raises(ProcessTreeTerminationUnconfirmed):
        service._ensure_stopped(
            task_id,
            execution_id,
            job_id,
            [start_event],
            workspace_write=False,
        )


@pytest.mark.parametrize(
    "termination_message",
    [
        "A process in the Job Object did not confirm termination",
        "Process tree termination was not confirmed",
    ],
)
def test_process_tree_termination_unconfirmed_stays_execution_scoped(
    engine,
    db,
    user,
    tmp_path,
    monkeypatch,
    termination_message,
):
    settings = _write_settings(tmp_path)
    _set_gate(db, state="open", epoch=1)
    managed, session = _managed_project_and_session(
        db,
        user,
        settings,
    )
    task = _write_task(db, user, managed, session, settings)
    approval = db.scalar(
        select(Approval).where(Approval.task_id == task.id)
    )
    ApprovalService(db, settings=settings).decide(
        user,
        approval.id,
        approve=True,
        reason="approve",
    )
    execution_id = __import__("uuid").uuid4()
    job_id = __import__("uuid").uuid4()
    worker_instance = __import__("uuid").uuid4()
    worker = WorkerRecord(
        worker_id="runtime-error-write-worker",
        instance_id=worker_instance,
        process_id=999997,
        process_started_at=utc_now(),
        status="running",
        current_task_id=task.id,
        last_heartbeat=utc_now(),
    )
    db.add(worker)
    TaskStateMachine(db).transition(
        task.id,
        "running",
        "task.started",
    )
    append_event(
        db,
        task,
        "execution.created",
        metadata={
            "execution_id": str(execution_id),
            "job_id": str(job_id),
            "worker_id": worker.worker_id,
            "worker_instance_id": str(worker_instance),
        },
    )
    append_event(
        db,
        task,
        "process.start_requested",
        metadata={
            "execution_id": str(execution_id),
            "job_id": str(job_id),
        },
    )
    _set_gate(db, state="closed", epoch=2)
    db.commit()

    validated = _validated_write_start(managed, tmp_path)
    directory_pin = pin_directory(
        Path(managed.root_path),
        expected=Path(managed.root_path),
    )
    config_pin = PinnedCodexConfig(validated.config_path)
    service = SupervisorService(
        sessionmaker(bind=engine, expire_on_commit=False),
        settings,
    )
    service._state = SupervisorState.READY
    service._write_gate_state = "closed"
    service._write_gate_epoch = 2
    service._runtimes[execution_id] = ExecutionRuntime(
        task.id,
        execution_id,
        job_id,
        worker.worker_id,
        worker.instance_id,
        SimpleNamespace(),
        sandbox_mode="workspace-write",
        write_admitted=True,
        gate_epoch=1,
        directory_pin=directory_pin,
        config_pin=config_pin,
    )

    def stop_unconfirmed(*_args, **_kwargs):
        raise ProcessTreeTerminationUnconfirmed(
            termination_message
        )

    monkeypatch.setattr(
        "backend.process.supervisor_service.process_identity_matches",
        lambda *_args: False,
    )
    monkeypatch.setattr(
        ProcessSupervisor,
        "recover_named_job",
        staticmethod(stop_unconfirmed),
    )
    try:
        with pytest.raises(
            _ExecutionStopUnconfirmed,
            match="job_recovery_terminate_unconfirmed",
        ):
            service._ensure_stopped(
                task.id,
                execution_id,
                job_id,
                list(
                    db.scalars(
                        select(TaskEvent).where(
                            TaskEvent.task_id == task.id
                        )
                    )
                ),
                workspace_write=True,
            )
        service._monitor_workers()
        assert service.state is SupervisorState.READY
        db.expire_all()
        assert read_runtime_write_gate(db).state == "closed"
        assert db.get(Task, task.id).status == "running"
        refreshed = db.scalar(
            select(WorkerRecord).where(
                WorkerRecord.id == worker.id
            )
        )
        assert refreshed.current_task_id == task.id
        runtime = service._runtimes[execution_id]
        assert runtime.stopped is False
        assert runtime.directory_pin is directory_pin
        assert runtime.config_pin is config_pin
        assert directory_pin.handle is not None
        assert config_pin._handle is not None
        assert db.scalar(
            select(TaskEvent.id).where(
                TaskEvent.task_id == task.id,
                TaskEvent.event_type == "process.stop_unconfirmed",
            )
        ) is not None
        assert db.scalar(
            select(TaskEvent.id).where(
                TaskEvent.task_id == task.id,
                TaskEvent.event_type == "process.stop_confirmed",
            )
        ) is None

        read_task = TaskService(db, settings).create(
            user,
            project_id=managed.id,
            session_id=session.id,
            agent_type="codex",
            task_type="agent_task",
            description="read only after stop failure",
            priority=5,
            timeout_seconds=60,
        )
        read_worker = WorkerRecord(
            worker_id="readonly-after-runtime-error",
            instance_id=__import__("uuid").uuid4(),
            status="running",
            current_task_id=read_task.id,
            last_heartbeat=utc_now(),
        )
        db.add(read_worker)
        db.commit()

        class ReadOnlyProcess:
            returncode = 0

        class ReadOnlyManaged:
            process_id = 5252
            process_started_at = utc_now()
            process = ReadOnlyProcess()

        class ReadOnlyController:
            def __init__(self, **_kwargs):
                pass

            def create_job(self):
                return "job"

            def start(self, *_args, **_kwargs):
                return ReadOnlyManaged()

            def close(self):
                return None

        monkeypatch.setattr(
            "backend.process.supervisor_service.ProcessSupervisor",
            ReadOnlyController,
        )
        read_execution = __import__("uuid").uuid4()
        read_job = __import__("uuid").uuid4()
        started = service._start_process(
            read_worker,
            read_task,
            read_execution,
            read_job,
            {
                "argv": [sys.executable, "-c", "pass"],
                "cwd": str(tmp_path),
                "env": {},
            },
        )
        assert started["pid"] == 5252
        service._terminate_execution(read_execution, read_job, 0)
        service._acknowledge_finished(read_execution)
    finally:
        directory_pin.close()
        config_pin.close()


def test_supervisor_interrupt_does_not_duplicate_worker_change_report(
    engine,
    db,
    user,
    tmp_path,
):
    settings = _write_settings(tmp_path)
    _set_gate(db, state="open", epoch=1)
    managed, session = _managed_project_and_session(
        db,
        user,
        settings,
    )
    task = _write_task(db, user, managed, session, settings)
    approval = db.scalar(
        select(Approval).where(Approval.task_id == task.id)
    )
    ApprovalService(db, settings=settings).decide(
        user,
        approval.id,
        approve=True,
        reason="approve",
    )
    execution_id = __import__("uuid").uuid4()
    job_id = __import__("uuid").uuid4()
    worker = WorkerRecord(
        worker_id="interrupt-idempotent-worker",
        instance_id=__import__("uuid").uuid4(),
        process_id=999998,
        process_started_at=utc_now(),
        status="running",
        current_task_id=task.id,
        last_heartbeat=utc_now(),
    )
    db.add(worker)
    TaskStateMachine(db).transition(
        task.id,
        "running",
        "task.started",
    )
    worker_report = append_event(
        db,
        task,
        "task.filesystem_changes",
        "worker interrupted report",
        {
            "status": "incomplete",
            "reason_code": "baseline_unavailable",
            "execution_id": str(execution_id),
            "job_id": str(job_id),
            "source": "worker",
        },
    )
    append_event(
        db,
        task,
        "process.stop_confirmed",
        metadata={
            "execution_id": str(execution_id),
            "job_id": str(job_id),
        },
    )
    db.commit()
    service = SupervisorService(
        sessionmaker(bind=engine, expire_on_commit=False),
        settings,
    )
    service._interrupt_task(
        task.id,
        worker,
        execution_id,
        job_id,
    )
    db.expire_all()
    assert db.get(Task, task.id).status == "interrupted"
    reports = list(
        db.scalars(
            select(TaskEvent).where(
                TaskEvent.task_id == task.id,
                TaskEvent.event_type == "task.filesystem_changes",
            )
        )
    )
    assert len(reports) == 1
    assert reports[0].id == worker_report.id
    assert reports[0].metadata_json["source"] == "worker"
    assert reports[0].metadata_json["reason_code"] == "baseline_unavailable"
    refreshed_worker = db.scalar(
        select(WorkerRecord).where(
            WorkerRecord.id == worker.id
        )
    )
    assert refreshed_worker.current_task_id is None


def test_supervisor_startup_forces_persisted_gate_closed(
    engine,
    db,
    tmp_path,
):
    settings = _write_settings(tmp_path)
    _set_gate(db, state="open", epoch=7)
    service = SupervisorService(
        sessionmaker(bind=engine, expire_on_commit=False),
        settings,
    )
    service._initialize_write_gate_closed()
    db.expire_all()
    gate = read_runtime_write_gate(db)
    assert gate.state == "closed"
    assert gate.epoch == 8


def test_supervisor_control_dispatch_opens_and_closes_gate(
    engine,
    db,
    tmp_path,
):
    settings = _write_settings(tmp_path)
    _set_gate(db, state="closed", epoch=1)
    service = SupervisorService(
        sessionmaker(bind=engine, expire_on_commit=False),
        settings,
    )
    service._state = SupervisorState.READY
    opened = service._dispatch(
        {"operation": "write_gate_open"},
        os.getpid(),
    )
    assert opened["state"] == "open"
    assert opened["epoch"] == 2
    status = service._dispatch(
        {"operation": "write_gate_status"},
        os.getpid(),
    )
    assert status["state"] == "open"
    closed = service._dispatch(
        {"operation": "write_gate_close"},
        os.getpid(),
    )
    assert closed["state"] == "closed"
    assert closed["epoch"] == 3


def test_closed_gate_rejects_write_launch_before_process_creation(
    engine,
    db,
    user,
    tmp_path,
    monkeypatch,
):
    settings = _write_settings(tmp_path)
    _set_gate(db, state="open", epoch=1)
    managed, session = _managed_project_and_session(
        db,
        user,
        settings,
    )
    task = _write_task(db, user, managed, session, settings)
    _set_gate(db, state="closed", epoch=2)
    worker = WorkerRecord(
        worker_id="gate-worker",
        instance_id=__import__("uuid").uuid4(),
        status="idle",
        current_task_id=None,
        last_heartbeat=utc_now(),
    )
    db.add(worker)
    db.commit()
    service = SupervisorService(
        sessionmaker(bind=engine, expire_on_commit=False),
        settings,
    )
    service._state = SupervisorState.READY
    monkeypatch.setattr(
        service,
        "_validate_codex_start",
        lambda *_args: _validated_write_start(
            managed,
            tmp_path,
        ),
    )
    with pytest.raises(WriteGateClosed):
        service._start_process(
            worker,
            task,
            __import__("uuid").uuid4(),
            __import__("uuid").uuid4(),
            {
                "argv": ["node", "codex.js", "exec"],
                "cwd": managed.root_path,
                "env": {},
            },
        )
    assert service._runtimes == {}


def test_final_pin_identity_mismatch_rejects_before_job_creation(
    engine,
    db,
    user,
    tmp_path,
    monkeypatch,
):
    settings = _write_settings(tmp_path)
    row = _set_gate(db, state="open", epoch=1)
    managed, session = _managed_project_and_session(
        db,
        user,
        settings,
    )
    task = _write_task(db, user, managed, session, settings)
    original_identity = tuple(
        capture_project_snapshot(
            managed.root_path
        ).root_identity
    )
    validated = _validated_write_start(managed, tmp_path)
    original_root = __import__("pathlib").Path(managed.root_path)
    displaced_root = original_root.with_name("displaced-original")

    def replace_then_validate(*_args):
        os.replace(original_root, displaced_root)
        original_root.mkdir()
        return ValidatedCodexStart(
            invocation=validated.invocation,
            root_identity=original_identity,
            config_path=validated.config_path,
            config_sha256=validated.config_sha256,
        )

    service = SupervisorService(
        sessionmaker(bind=engine, expire_on_commit=False),
        settings,
    )
    service._state = SupervisorState.READY
    service._write_gate_state = "open"
    service._write_gate_epoch = row.epoch
    monkeypatch.setattr(
        service,
        "_validate_codex_start",
        replace_then_validate,
    )
    with pytest.raises(PermissionError, match="identity changed"):
        service._start_process(
            WorkerRecord(
                worker_id="identity-worker",
                instance_id=__import__("uuid").uuid4(),
                status="idle",
                current_task_id=None,
                last_heartbeat=utc_now(),
            ),
            task,
            __import__("uuid").uuid4(),
            __import__("uuid").uuid4(),
            {
                "argv": ["node", "codex.js", "exec"],
                "cwd": managed.root_path,
                "env": {},
            },
        )
    assert service._runtimes == {}
    admitted = db.scalar(
        select(TaskEvent.id).where(
            TaskEvent.task_id == task.id,
            TaskEvent.event_type
            == "execution.write_admitted",
        )
    )
    assert admitted is None


def test_project_change_snapshot_detects_net_changes_and_hard_link(
    tmp_path,
):
    root = tmp_path / "project"
    root.mkdir()
    (root / "a.txt").write_text("one", encoding="utf-8")
    before = capture_project_snapshot(root)
    assert before.complete

    (root / "a.txt").write_text("two", encoding="utf-8")
    (root / "b.txt").write_text("new", encoding="utf-8")
    (root / "c.txt").write_text("delete", encoding="utf-8")
    middle = capture_project_snapshot(root)
    (root / "c.txt").unlink()
    after = capture_project_snapshot(root)
    report = compare_project_snapshots(middle, after)
    assert report.complete
    assert report.deleted == ("c.txt",)
    assert report.modified == ()
    first_report = compare_project_snapshots(before, after)
    assert first_report.added == ("b.txt",)
    assert first_report.modified == ("a.txt",)
    assert first_report.deleted == ()

    outside = tmp_path / "outside.txt"
    outside.write_text("outside", encoding="utf-8")
    os.link(outside, root / "linked.txt")
    unsafe = capture_project_snapshot(root)
    assert not unsafe.complete
    assert unsafe.reason_code == "hard_link"

    limited_root = tmp_path / "limited"
    limited_root.mkdir()
    (limited_root / "one.txt").write_text("1", encoding="utf-8")
    (limited_root / "two.txt").write_text("2", encoding="utf-8")
    limited = capture_project_snapshot(limited_root, max_records=1)
    assert not limited.complete
    assert limited.reason_code == "record_limit"

    file_limit_root = tmp_path / "file-limit"
    file_limit_root.mkdir()
    (file_limit_root / "large.txt").write_bytes(b"12345")
    file_limited = capture_project_snapshot(
        file_limit_root,
        max_file_bytes=4,
    )
    assert not file_limited.complete
    assert file_limited.reason_code == "single_file_limit"
    total_limited = capture_project_snapshot(
        limited_root,
        max_total_bytes=1,
    )
    assert not total_limited.complete
    assert total_limited.reason_code == "total_size_limit"
    expired = capture_project_snapshot(
        limited_root,
        max_seconds=0,
    )
    assert not expired.complete
    assert expired.reason_code == "scan_time_limit"


@pytest.mark.skipif(os.name != "nt", reason="Windows Job Object")
def test_process_supervisor_before_resume_callback_prevents_execution_on_failure(
    tmp_path,
):
    marker = tmp_path / "should-not-exist"
    supervisor = ProcessSupervisor()
    try:
        def fail_before_resume(_managed):
            raise RuntimeError("persist failed")

        with pytest.raises(RuntimeError, match="persist failed"):
            supervisor.start(
                [
                    sys.executable,
                    "-c",
                    f"open({str(marker)!r},'w').write('started')",
                ],
                before_resume=fail_before_resume,
            )
        assert not marker.exists()
    finally:
        supervisor.close()


class _WritingAdapter(CodexAdapter):
    def __init__(self, factory, settings, project_root, *, timeout=False):
        super().__init__(
            factory,
            settings,
            sandbox="workspace-write",
        )
        self._test_root = project_root
        self._test_timeout = timeout
        self.calls = 0

    def execute(
        self,
        task,
        *,
        emit,
        cancellation_requested,
        process_supervisor,
    ):
        self.calls += 1
        (self._test_root / "created.txt").write_text(
            "created",
            encoding="utf-8",
        )
        if self._test_timeout:
            raise TaskTimedOut("test timeout")
        return AdapterResult(
            True,
            "completed",
            exit_code=0,
            final_answer="done",
        )


@pytest.mark.skipif(os.name != "nt", reason="Windows Worker identity")
@pytest.mark.parametrize("timeout", [False, True])
def test_worker_records_project_changes_and_partial_timeout_changes(
    engine,
    db,
    user,
    tmp_path,
    timeout,
):
    settings = _write_settings(tmp_path)
    _set_gate(db, state="open", epoch=1)
    managed, session = _managed_project_and_session(
        db,
        user,
        settings,
    )
    task = _write_task(db, user, managed, session, settings)
    approval = db.scalar(
        select(Approval).where(Approval.task_id == task.id)
    )
    ApprovalService(db, settings=settings).decide(
        user,
        approval.id,
        approve=True,
        reason="approve",
    )
    db.commit()
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    adapter = _WritingAdapter(
        factory,
        settings,
        managed.root_path and __import__("pathlib").Path(managed.root_path),
        timeout=timeout,
    )
    worker = Worker(
        factory,
        settings,
        adapter=adapter,
        process_supervisor=ProcessSupervisor(),
        worker_id=f"write-worker-{os.getpid()}-{timeout}",
    )
    worker.start()
    try:
        assert worker.run_once() is True
    finally:
        worker.stop()
    db.expire_all()
    final_task = db.get(Task, task.id)
    assert final_task.status == ("timed_out" if timeout else "failed")
    if not timeout:
        assert final_task.error_message == (
            "controlled_file_operation_not_completed:run_missing"
        )
    events = list(
        db.scalars(
            select(TaskEvent).where(
                TaskEvent.task_id == task.id,
                TaskEvent.event_type == "task.filesystem_changes",
            )
        )
    )
    assert len(events) == 1
    assert events[0].metadata_json["status"] == "complete"
    assert "created.txt" in events[0].metadata_json["added"]
    assert final_task.project_id == managed.id
    if not timeout:
        assert (
            db.scalar(
                select(TaskEvent.id).where(
                    TaskEvent.task_id == task.id,
                    TaskEvent.event_type == "task.succeeded",
                )
            )
            is None
        )


@pytest.mark.parametrize(
    ("write_task", "existing_report"),
    [
        (True, False),
        (True, True),
        (False, False),
    ],
)
def test_worker_interrupted_recovery_records_one_incomplete_report(
    engine,
    db,
    user,
    tmp_path,
    write_task,
    existing_report,
):
    settings = _write_settings(tmp_path)
    _set_gate(db, state="open", epoch=1)
    managed, session = _managed_project_and_session(
        db,
        user,
        settings,
    )
    task = (
        _write_task(db, user, managed, session, settings)
        if write_task
        else TaskService(db, settings).create(
            user,
            project_id=managed.id,
            session_id=session.id,
            agent_type="codex",
            task_type="agent_task",
            description="read only",
            priority=5,
            timeout_seconds=60,
        )
    )
    approval = db.scalar(
        select(Approval).where(Approval.task_id == task.id)
    )
    ApprovalService(db, settings=settings).decide(
        user,
        approval.id,
        approve=True,
        reason="approve",
    )
    execution_id = __import__("uuid").uuid4()
    job_id = __import__("uuid").uuid4()
    worker_instance_id = __import__("uuid").uuid4()
    worker_record = WorkerRecord(
        worker_id="interrupted-worker",
        instance_id=worker_instance_id,
        status="running",
        current_task_id=task.id,
        last_heartbeat=utc_now(),
    )
    db.add(worker_record)
    TaskStateMachine(db).transition(
        task.id,
        "running",
        "task.started",
    )
    if existing_report:
        from backend.services.task_state_machine import append_event

        append_event(
            db,
            task,
            "task.filesystem_changes",
            "already recorded",
            {
                "status": "incomplete",
                "reason_code": "baseline_unavailable",
                "execution_id": str(execution_id),
                "job_id": str(job_id),
            },
        )
    db.commit()
    worker = Worker(
        sessionmaker(bind=engine, expire_on_commit=False),
        settings,
        adapter=CodexAdapter(
            sessionmaker(bind=engine, expire_on_commit=False),
            settings,
            sandbox="workspace-write",
        ),
        process_supervisor=ProcessSupervisor(),
        worker_id="interrupted-worker",
    )
    worker.instance_id = worker_instance_id
    worker._finish_interrupted(
        ExecutionClaim(task.id, execution_id, job_id)
    )
    db.expire_all()
    assert db.get(Task, task.id).status == "interrupted"
    reports = list(
        db.scalars(
            select(TaskEvent).where(
                TaskEvent.task_id == task.id,
                TaskEvent.event_type == "task.filesystem_changes",
            )
        )
    )
    if write_task:
        assert len(reports) == 1
        metadata = reports[0].metadata_json
        assert metadata["status"] == "incomplete"
        assert metadata["reason_code"] == "baseline_unavailable"
        assert metadata["execution_id"] == str(execution_id)
    else:
        assert reports == []
    db.expire_all()
    assert db.get(WorkerRecord, worker_record.id).current_task_id is None
