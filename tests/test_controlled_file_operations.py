from __future__ import annotations

import base64
from concurrent.futures import ThreadPoolExecutor
import http.server
import json
import os
from pathlib import Path
import socketserver
import subprocess
import sys
import threading
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, delete, event, select
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.orm import sessionmaker

from backend.adapters.base import AdapterResult
from backend.adapters.codex_cli import (
    CONTROLLED_FILE_ENV_KEYS,
    CONTROLLED_FILE_ENV_ORDER,
    CodexCliError,
    ControlledExecutionContext,
    build_argv,
    controlled_file_config_arguments,
    parse_codex_exec_argv,
)
from backend.adapters.codex_provider import resolve_provider
from backend.process.supervisor_service import (
    ExecutionRuntime,
    SupervisorService,
    SupervisorState,
)
from backend.security.policy_engine import (
    GENERIC_AGENT_OPERATION,
    GENERIC_CODEX_WORKSPACE_WRITE_PROFILE,
    PROJECT_FILE_CREATE_CAPABILITIES,
    PROJECT_FILE_CREATE_CAPABILITY,
    PROJECT_FILE_CREATE_PROFILE,
    PROJECT_FILE_CREATE_RULE,
)
from backend.security.policy_runtime import (
    parse_policy_decision,
    resolve_execution_profile,
)
from backend.services.approval_service import (
    ApprovalRevalidationError,
    ApprovalService,
)
from backend.services.errors import DomainError
from backend.services.project_change_service import (
    capture_project_snapshot,
    compare_project_snapshots,
)
from backend.services.project_file_operation_service import (
    FileOperationRevalidation,
    FileOperationSpecError,
    capture_directory_evidence,
    execute_approved_file_operations,
    load_operation_set,
    persist_operation_set,
    prepare_operation_set,
    verify_task_operation_set,
)
from backend.services.project_service import ProjectService
from backend.services.session_service import SessionService
from backend.services.task_service import TaskService
from backend.services.task_state_machine import TaskStateMachine
from backend.settings import Settings
from backend.storage.models import (
    Approval,
    Base,
    Project,
    ProjectFileOperationJournal,
    ProjectFileOperation,
    ProjectFileOperationRun,
    ProjectFileOperationSet,
    RuntimeWriteGate,
    Task,
    TaskEvent,
    User,
    Worker as WorkerRecord,
)
from backend.adapters.codex_cli import CodexCliPaths
from backend.storage.models.base import utc_now
from backend.workers.scheduler import ExecutionClaim
from backend.workers.scheduler import Scheduler
from backend.workers.worker import Worker


CONTENT = (
    "WECom-4-3D Controlled Codex Write E2E\n"
    "Verification Date: 2026-12-31\n"
    "Authorized RemoteAgent write test\n"
)


def _execution_context(task_id=None):
    return ControlledExecutionContext(
        execution_id=uuid4(),
        job_id=uuid4(),
        task_id=task_id or uuid4(),
        database_url=f"sqlite:///D:/probe/{uuid4().hex}.db",
        supervisor_pipe_name=f"RemoteAgent.Test.{uuid4().hex}",
    )


def _settings(tmp_path):
    managed = tmp_path / "managed"
    managed.mkdir(exist_ok=True)
    return Settings(
        app_env="test",
        worker_adapter="codex",
        codex_provider="deepseek",
        codex_sandbox="workspace-write",
        managed_projects_root=str(managed),
    )


def _project_and_session(db, user, settings):
    project = ProjectService(db, settings).create(
        user,
        name="ControlledFiles",
        project_type="managed",
        root_path=None,
        description=None,
    )
    session = SessionService(db, settings).create(
        user,
        project_id=project.id,
        title="Controlled Files",
    )
    return project, session


def _open_gate(db):
    db.add(
        RuntimeWriteGate(
            id=1,
            state="open",
            epoch=1,
            updated_at=utc_now(),
            updated_by="test",
        )
    )
    db.commit()


def _idle_scheduler_worker(db, name):
    worker = WorkerRecord(
        worker_id=name,
        instance_id=uuid4(),
        status="idle",
        current_task_id=None,
        last_heartbeat=utc_now(),
    )
    db.add(worker)
    db.commit()
    return worker


def _running_controlled_task(db, user, tmp_path):
    settings = _settings(tmp_path)
    project, session = _project_and_session(db, user, settings)
    task = _create_file_task(db, user, settings, project, session)
    approval = db.scalar(
        select(Approval).where(Approval.task_id == task.id)
    )
    ApprovalService(db, settings=settings).decide(
        user,
        approval.id,
        approve=True,
        reason="approve",
    )
    TaskStateMachine(db).transition(task.id, "running", "task.started")
    db.commit()
    _open_gate(db)
    operation_set = load_operation_set(db, task.id)
    assert operation_set is not None
    return (
        settings,
        db.get(Task, task.id),
        db.get(Approval, approval.id),
        operation_set,
    )


def _operations():
    return [
        {
            "operation": "create_directory",
            "relative_path": "result",
            "overwrite": False,
            "maximum_size": 1024,
        },
        {
            "operation": "create_file",
            "relative_path": "result/test.txt",
            "encoding": "utf-8",
            "content": CONTENT,
            "overwrite": False,
            "maximum_size": 1024,
        },
    ]


def _create_file_task(db, user, settings, project, session, operations=None):
    return TaskService(
        db,
        settings,
    ).create_project_file_operation_task(
        user,
        project_id=project.id,
        session_id=session.id,
        agent_type="codex",
        task_type="agent_task",
        description="Create approved controlled file",
        priority=5,
        timeout_seconds=60,
        operations=operations or _operations(),
    )


def _generic_workspace_task_with_fos(
    db,
    user,
    settings,
    project,
    session,
):
    task = TaskService(db, settings)._create(
        user,
        project_id=project.id,
        session_id=session.id,
        agent_type="codex",
        task_type="agent_task",
        description="Generic workspace task with forbidden FOS",
        priority=5,
        timeout_seconds=60,
        validation=None,
        operation_type=GENERIC_AGENT_OPERATION,
        requested_sandbox="workspace-write",
    )
    operation_set = prepare_operation_set(
        db,
        settings,
        task_id=task.id,
        project_id=project.id,
        operations=_operations(),
    )
    persist_operation_set(db, operation_set)
    db.commit()
    return task


class _NoopSuccessAdapter:
    def __init__(self, callback=None):
        self.callback = callback

    def execute(
        self,
        task,
        *,
        emit,
        cancellation_requested,
        process_supervisor,
    ):
        if self.callback is not None:
            self.callback()
        return AdapterResult(
            True,
            "No-op controlled execution completed",
            exit_code=0,
        )


class _LocalTestSupervisor:
    def active_processes(self):
        return 0

    def close(self):
        return None


def _execute_with_worker(
    engine,
    settings,
    task,
    action=None,
    adapter=None,
):
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    claim = ExecutionClaim(task.id, uuid4(), uuid4())
    worker = Worker(
        factory,
        settings,
        adapter=(
            adapter
            if adapter is not None
            else _NoopSuccessAdapter(
                (lambda: action(claim.execution_id, claim.job_id))
                if action is not None
                else None
            )
        ),
        process_supervisor=_LocalTestSupervisor(),
        worker_id=f"controlled-test-{uuid4().hex}",
    )
    now = utc_now()
    with factory() as worker_db:
        worker_db.add(
            WorkerRecord(
                worker_id=worker.worker_id,
                instance_id=worker.instance_id,
                process_id=os.getpid(),
                process_started_at=None,
                status="running",
                current_task_id=task.id,
                last_heartbeat=now,
                started_at=now,
            )
        )
        worker_db.commit()
    worker._execute(claim)
    return claim


def _complete_with_real_writer(
    engine,
    settings,
    task_id,
    approval_id,
    execution_id,
    job_id,
    *,
    gate_epoch=1,
):
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    with factory() as action_db:
        task = action_db.get(Task, task_id)
        approval = action_db.get(Approval, approval_id)
        assert task is not None
        assert approval is not None
        return execute_approved_file_operations(
            action_db,
            settings,
            task=task,
            approval=approval,
            execution_id=execution_id,
            job_id=job_id,
            gate_epoch=gate_epoch,
            operation_lease_acquire=lambda _operation_id: "probe-lease",
            operation_lease_release=lambda _operation_id, _lease_id: None,
            operation_owner_active=lambda _pid: False,
        )


def test_controlled_file_operation_set_policy_approval_and_execution(
    db,
    user,
    tmp_path,
):
    settings = _settings(tmp_path)
    project, session = _project_and_session(db, user, settings)
    before = capture_project_snapshot(project.root_path)
    task = _create_file_task(
        db,
        user,
        settings,
        project,
        session,
    )
    assert task.status == "pending_approval"
    decision = parse_policy_decision(task.policy_decision_json)
    assert decision.operation_type == "project.file_create"
    assert decision.rule_id == PROJECT_FILE_CREATE_RULE.rule_id
    assert (
        decision.execution_profile_id
        == PROJECT_FILE_CREATE_PROFILE
    )
    assert (
        frozenset(decision.execution_capabilities)
        == PROJECT_FILE_CREATE_CAPABILITIES
    )
    assert PROJECT_FILE_CREATE_CAPABILITY in decision.execution_capabilities
    assert decision.file_operation_set_sha256 is not None
    operation_set = load_operation_set(db, task.id)
    assert operation_set is not None
    assert (
        operation_set.operation_set_sha256
        == decision.file_operation_set_sha256
    )
    approval = db.scalar(
        select(Approval).where(Approval.task_id == task.id)
    )
    assert approval.request_details["file_operation_set_id"] == str(
        operation_set.operation_set_id
    )
    assert approval.request_details["task_id"] == str(task.id)
    assert approval.request_details["project_id"] == str(project.id)
    assert approval.request_details["project_root_identity"] == list(
        operation_set.project_root_identity
    )
    assert approval.request_details["file_operation_set_sha256"] == (
        operation_set.operation_set_sha256
    )
    assert approval.request_details["policy_rule"] == (
        PROJECT_FILE_CREATE_RULE.rule_id
    )
    assert approval.request_details["execution_profile_id"] == (
        PROJECT_FILE_CREATE_PROFILE
    )

    ApprovalService(db, settings=settings).decide(
        user,
        approval.id,
        approve=True,
        reason="approve",
    )
    db.refresh(task)
    db.refresh(approval)
    assert approval.status == "approved"
    assert task.status == "queued"
    assert approval.decision_details[
        "file_operation_set_sha256"
    ] == operation_set.operation_set_sha256
    assert approval.decision_details["project_root_identity"] == list(
        operation_set.project_root_identity
    )
    assert approval.decision_details["task_id"] == str(task.id)
    assert approval.decision_details["project_id"] == str(task.project_id)
    assert approval.decision_details["file_operation_set_id"] == str(
        operation_set.operation_set_id
    )
    assert approval.decision_details["policy_rule"] == (
        PROJECT_FILE_CREATE_RULE.rule_id
    )
    assert approval.decision_details["execution_profile_id"] == (
        PROJECT_FILE_CREATE_PROFILE
    )

    TaskStateMachine(db).transition(task.id, "running", "task.started")
    db.commit()
    _open_gate(db)
    acquired_leases = []
    released_leases = []

    def acquire_lease(operation_id):
        lease_id = str(uuid4())
        acquired_leases.append((operation_id, lease_id))
        return lease_id

    def release_lease(operation_id, lease_id):
        released_leases.append((operation_id, lease_id))

    result = execute_approved_file_operations(
        db,
        settings,
        task=db.get(Task, task.id),
        approval=db.get(Approval, approval.id),
        execution_id=uuid4(),
        job_id=uuid4(),
        gate_epoch=1,
        operation_lease_acquire=acquire_lease,
        operation_lease_release=release_lease,
        owner_pid=os.getpid(),
    )
    assert result["state"] == "completed"
    expected = Path(project.root_path) / "result" / "test.txt"
    assert expected.read_bytes() == CONTENT.encode("utf-8")
    after = capture_project_snapshot(project.root_path)
    report = compare_project_snapshots(before, after)
    assert report.complete
    assert report.added == ("result/test.txt",)
    assert report.modified == ()
    assert report.deleted == ()
    assert len(acquired_leases) == 2
    assert len(released_leases) == 2
    assert acquired_leases == released_leases


def test_worker_uses_read_only_codex_and_dedicated_controlled_mcp(
    engine,
    db,
    user,
    tmp_path,
):
    settings, task, _approval, _operation_set = (
        _running_controlled_task(db, user, tmp_path)
    )

    class CaptureAdapter:
        def __init__(self):
            self.task_input = None

        def execute(
            self,
            task_input,
            *,
            emit,
            cancellation_requested,
            process_supervisor,
        ):
            self.task_input = task_input
            return AdapterResult(
                False,
                "captured controlled input",
                exit_code=1,
            )

    adapter = CaptureAdapter()
    _execute_with_worker(
        engine,
        settings,
        task,
        adapter=adapter,
    )

    assert adapter.task_input is not None
    assert adapter.task_input.sandbox_mode == "read-only"
    assert adapter.task_input.controlled_file_operations is True


def test_duplicate_mcp_style_execution_is_not_replayed(
    db,
    user,
    tmp_path,
):
    settings = _settings(tmp_path)
    project, session = _project_and_session(db, user, settings)
    task = _create_file_task(db, user, settings, project, session)
    approval = db.scalar(
        select(Approval).where(Approval.task_id == task.id)
    )
    ApprovalService(db, settings=settings).decide(
        user,
        approval.id,
        approve=True,
        reason="approve",
    )
    TaskStateMachine(db).transition(task.id, "running", "task.started")
    db.commit()
    _open_gate(db)
    execution_id = uuid4()
    kwargs = {
        "task": db.get(Task, task.id),
        "approval": db.get(Approval, approval.id),
        "execution_id": execution_id,
        "job_id": uuid4(),
        "gate_epoch": 1,
        "operation_lease_acquire": (
            lambda _operation_id: str(uuid4())
        ),
        "operation_lease_release": (
            lambda _operation_id, _lease_id: None
        ),
        "owner_pid": os.getpid(),
    }
    first = execute_approved_file_operations(db, settings, **kwargs)
    second = execute_approved_file_operations(db, settings, **kwargs)
    assert first["state"] == "completed"
    assert second["state"] == "completed"
    assert second["replayed"] is False
    runs = list(db.scalars(select(ProjectFileOperationRun)))
    journals = list(db.scalars(select(ProjectFileOperationJournal)))
    assert len(runs) == 1
    assert len(journals) == 2
    assert sum(
        item.state == "completed" for item in journals
    ) == 2


def test_true_concurrent_execution_allows_only_one_writer(tmp_path):
    db_path = tmp_path / "controlled-concurrency.db"
    file_engine = create_engine(
        f"sqlite:///{db_path.as_posix()}",
        connect_args={"check_same_thread": False, "timeout": 5},
    )

    @event.listens_for(file_engine, "connect")
    def sqlite_pragmas(connection, _record):
        cursor = connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.execute("PRAGMA busy_timeout=5000")
        cursor.close()

    Base.metadata.create_all(file_engine)
    factory = sessionmaker(bind=file_engine, expire_on_commit=False)
    try:
        with factory() as setup:
            owner = User(
                username="concurrent-owner",
                display_name="Concurrent Owner",
                status="active",
            )
            setup.add(owner)
            setup.commit()
            settings, task, approval, _operation_set = (
                _running_controlled_task(setup, owner, tmp_path)
            )
            owner_id = owner.id
            task_id = task.id
            approval_id = approval.id
            operation_set = load_operation_set(setup, task.id)
            assert operation_set is not None

        execution_id = uuid4()
        job_id = uuid4()
        entered = threading.Event()
        release = threading.Event()
        writer_calls = []

        class BlockingWriter:
            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return None

            def create(self, operation):
                writer_calls.append(operation.operation_id)
                if operation.ordinal == 0:
                    entered.set()
                    assert release.wait(5)
                return type(
                    "Created",
                    (),
                    {
                        "operation_id": operation.operation_id,
                        "ordinal": operation.ordinal,
                        "operation": operation.operation,
                        "relative_path": operation.relative_path,
                        "identity": (1, operation.ordinal + 1),
                        "size": operation.content_size,
                        "sha256": operation.content_sha256,
                    },
                )()

            @staticmethod
            def rollback(_created):
                return type(
                    "Rollback",
                    (),
                    {
                        "complete": True,
                        "removed": (),
                        "failed": (),
                    },
                )()

        first_result = {}

        def run_first():
            with factory() as thread_db:
                first_result["value"] = execute_approved_file_operations(
                    thread_db,
                    settings,
                    task=thread_db.get(Task, task_id),
                    approval=thread_db.get(Approval, approval_id),
                    execution_id=execution_id,
                    job_id=job_id,
                    gate_epoch=1,
                    operation_lease_acquire=lambda _id: str(uuid4()),
                    operation_lease_release=lambda _id, _lease: None,
                    operation_owner_active=lambda _pid: True,
                    writer_factory=lambda *_args: BlockingWriter(),
                )

        first = threading.Thread(target=run_first)
        first.start()
        assert entered.wait(3)
        with factory() as second_db:
            with pytest.raises(
                FileOperationSpecError,
                match="operation_in_progress",
            ):
                execute_approved_file_operations(
                    second_db,
                    settings,
                    task=second_db.get(Task, task_id),
                    approval=second_db.get(Approval, approval_id),
                    execution_id=execution_id,
                    job_id=job_id,
                    gate_epoch=1,
                    operation_lease_acquire=lambda _id: str(uuid4()),
                    operation_lease_release=lambda _id, _lease: None,
                    operation_owner_active=lambda _pid: True,
                    writer_factory=lambda *_args: (_ for _ in ()).throw(
                        AssertionError("second writer must not run")
                    ),
                )
        release.set()
        first.join(5)
        assert not first.is_alive()
        assert first_result["value"]["state"] == "completed"
        assert len(writer_calls) == 2
        with factory() as final_db:
            runs = list(
                final_db.scalars(select(ProjectFileOperationRun))
            )
            assert len(runs) == 1
            assert runs[0].state == "completed"
    finally:
        file_engine.dispose()


def test_reject_existing_target_outside_path_and_overwrite(
    db,
    user,
    tmp_path,
):
    settings = _settings(tmp_path)
    project, session = _project_and_session(db, user, settings)
    (Path(project.root_path) / "exists.txt").write_text(
        "existing",
        encoding="utf-8",
    )
    with pytest.raises(DomainError):
        _create_file_task(
            db,
            user,
            settings,
            project,
            session,
            operations=[
                {
                    "operation": "create_file",
                    "relative_path": "exists.txt",
                    "encoding": "utf-8",
                    "content": "new",
                }
            ],
        )
    with pytest.raises(DomainError):
        _create_file_task(
            db,
            user,
            settings,
            project,
            session,
            operations=[
                {
                    "operation": "create_file",
                    "relative_path": "../escape.txt",
                    "encoding": "utf-8",
                    "content": "new",
                }
            ],
        )
    with pytest.raises(DomainError):
        _create_file_task(
            db,
            user,
            settings,
            project,
            session,
            operations=[
                {
                    "operation": "create_file",
                    "relative_path": "overwrite.txt",
                    "encoding": "utf-8",
                    "content": "new",
                    "overwrite": True,
                }
            ],
        )


def test_reject_junction_or_reparse_parent(db, user, tmp_path):
    settings = _settings(tmp_path)
    project, session = _project_and_session(db, user, settings)
    outside = tmp_path / "outside"
    outside.mkdir()
    junction = Path(project.root_path) / "junction"
    completed = subprocess.run(
        ["cmd", "/c", "mklink", "/J", str(junction), str(outside)],
        capture_output=True,
        text=True,
        check=False,
    )
    if completed.returncode != 0:
        pytest.skip("junction creation unavailable")
    with pytest.raises(DomainError):
        _create_file_task(
            db,
            user,
            settings,
            project,
            session,
            operations=[
                {
                    "operation": "create_file",
                    "relative_path": "junction/escaped.txt",
                    "encoding": "utf-8",
                    "content": "blocked",
                }
            ],
        )


def test_operation_set_digest_mismatch_is_rejected(
    db,
    user,
    tmp_path,
):
    settings = _settings(tmp_path)
    project, session = _project_and_session(db, user, settings)
    task = _create_file_task(db, user, settings, project, session)
    set_row = db.scalar(
        select(ProjectFileOperationSet).where(
            ProjectFileOperationSet.task_id == task.id
        )
    )
    set_row.operations[1].relative_path = "result/changed.txt"
    db.commit()
    verified = verify_task_operation_set(
        db,
        settings,
        task,
    )
    assert not verified.authorized
    assert verified.reason_code in {
        "file_operation_digest_mismatch",
        "operation_set_digest_mismatch",
    }


def test_duplicate_operation_set_for_task_is_rejected_by_database(
    db,
    user,
    tmp_path,
):
    settings = _settings(tmp_path)
    project, session = _project_and_session(db, user, settings)
    task = _create_file_task(db, user, settings, project, session)
    operation_set = db.scalar(
        select(ProjectFileOperationSet).where(
            ProjectFileOperationSet.task_id == task.id
        )
    )
    assert operation_set is not None
    with pytest.raises(IntegrityError):
        db.add(
            ProjectFileOperationSet(
                task_id=task.id,
                project_id=operation_set.project_id,
                project_root_identity=operation_set.project_root_identity,
                operation_set_sha256=operation_set.operation_set_sha256,
            )
        )
        db.commit()
    db.rollback()
    assert load_operation_set(db, task.id) is not None


def test_project_root_identity_change_is_rejected(db, user, tmp_path):
    settings = _settings(tmp_path)
    project, session = _project_and_session(db, user, settings)
    task = _create_file_task(db, user, settings, project, session)
    approval = db.scalar(
        select(Approval).where(Approval.task_id == task.id)
    )
    ApprovalService(db, settings=settings).decide(
        user,
        approval.id,
        approve=True,
        reason="approve",
    )
    root = Path(project.root_path)
    moved = root.with_name(root.name + "-moved")
    root.rename(moved)
    root.mkdir()
    verified = verify_task_operation_set(
        db,
        settings,
        db.get(Task, task.id),
        approval=db.get(Approval, approval.id),
        require_approved=True,
    )
    assert not verified.authorized
    assert verified.reason_code == "project_root_identity_changed"


def test_cancelled_task_cannot_execute_file_operations(
    db,
    user,
    tmp_path,
):
    settings = _settings(tmp_path)
    project, session = _project_and_session(db, user, settings)
    task = _create_file_task(db, user, settings, project, session)
    approval = db.scalar(
        select(Approval).where(Approval.task_id == task.id)
    )
    ApprovalService(db, settings=settings).decide(
        user,
        approval.id,
        approve=True,
        reason="approve",
    )
    TaskStateMachine(db).transition(
        task.id,
        "cancelled",
        "task.cancelled",
    )
    db.commit()
    with pytest.raises(FileOperationSpecError, match="task_not_running"):
        execute_approved_file_operations(
            db,
            settings,
            task=db.get(Task, task.id),
            approval=db.get(Approval, approval.id),
            execution_id=uuid4(),
            job_id=uuid4(),
            gate_epoch=1,
            operation_lease_acquire=(
                lambda _operation_id: str(uuid4())
            ),
            operation_lease_release=(
                lambda _operation_id, _lease_id: None
            ),
            owner_pid=os.getpid(),
        )


def test_generic_task_never_gains_controlled_tool_capability(
    db,
    user,
    tmp_path,
):
    settings = _settings(tmp_path)
    project, session = _project_and_session(db, user, settings)
    task = TaskService(db, settings).create(
        user,
        project_id=project.id,
        session_id=session.id,
        agent_type="codex",
        task_type="agent_task",
        description="Ordinary generic task",
        priority=5,
        timeout_seconds=60,
    )
    decision = parse_policy_decision(task.policy_decision_json)
    assert (
        PROJECT_FILE_CREATE_CAPABILITY
        not in decision.execution_capabilities
    )
    assert load_operation_set(db, task.id) is None
    approval = db.scalar(
        select(Approval).where(Approval.task_id == task.id)
    )
    ApprovalService(db, settings=settings).decide(
        user,
        approval.id,
        approve=True,
        reason="approve ordinary task",
    )
    TaskStateMachine(db).transition(task.id, "running", "task.started")
    db.commit()
    with pytest.raises(
        FileOperationSpecError,
        match="policy_file_create_profile_mismatch",
    ):
        execute_approved_file_operations(
            db,
            settings,
            task=db.get(Task, task.id),
            approval=db.get(Approval, approval.id),
            execution_id=uuid4(),
            job_id=uuid4(),
            gate_epoch=1,
            owner_pid=os.getpid(),
        )


def test_approval_rejects_generic_workspace_task_with_attached_fos(
    db,
    user,
    tmp_path,
):
    settings = _settings(tmp_path)
    project, session = _project_and_session(db, user, settings)
    task = _generic_workspace_task_with_fos(
        db,
        user,
        settings,
        project,
        session,
    )
    decision = parse_policy_decision(task.policy_decision_json)
    assert decision.rule_id == "generic_agent_prompt"
    assert (
        decision.execution_profile_id
        == GENERIC_CODEX_WORKSPACE_WRITE_PROFILE
    )
    assert PROJECT_FILE_CREATE_CAPABILITY not in decision.execution_capabilities
    assert load_operation_set(db, task.id) is not None

    approval = db.scalar(
        select(Approval).where(Approval.task_id == task.id)
    )
    with pytest.raises(
        ApprovalRevalidationError,
        match="file_operation_forbidden_for_generic_profile",
    ):
        ApprovalService(db, settings=settings).decide(
            user,
            approval.id,
            approve=True,
            reason="attempt forbidden generic file operation",
        )

    db.expire_all()
    assert db.get(Approval, approval.id).status == "pending"
    assert db.get(Task, task.id).status == "pending_approval"


def test_worker_rejects_generic_workspace_task_with_attached_fos_before_adapter(
    engine,
    db,
    user,
    tmp_path,
):
    settings = _settings(tmp_path)
    project, session = _project_and_session(db, user, settings)
    task = _generic_workspace_task_with_fos(
        db,
        user,
        settings,
        project,
        session,
    )
    approval = db.scalar(
        select(Approval).where(Approval.task_id == task.id)
    )
    # Simulate a corrupted database that bypassed the approval boundary.
    approval.status = "approved"
    approval.reviewed_by = user.id
    approval.reviewed_at = utc_now()
    task.status = "running"
    db.commit()
    adapter_called = []

    _execute_with_worker(
        engine,
        settings,
        task,
        action=lambda: adapter_called.append(True),
    )

    db.expire_all()
    finished = db.get(Task, task.id)
    assert finished.status == "failed"
    assert finished.error_message == (
        "project_write_preflight_failed:"
        "file_operation_forbidden_for_generic_profile"
    )
    assert adapter_called == []
    assert load_operation_set(db, task.id) is not None


def test_scheduler_blocks_controlled_task_when_fos_is_missing(
    db,
    user,
    tmp_path,
):
    settings = _settings(tmp_path)
    project, session = _project_and_session(db, user, settings)
    task = _create_file_task(db, user, settings, project, session)
    approval = db.scalar(
        select(Approval).where(Approval.task_id == task.id)
    )
    ApprovalService(db, settings=settings).decide(
        user,
        approval.id,
        approve=True,
        reason="approve",
    )
    _open_gate(db)
    operation_set = db.scalar(
        select(ProjectFileOperationSet).where(
            ProjectFileOperationSet.task_id == task.id
        )
    )
    assert operation_set is not None
    db.execute(
        delete(ProjectFileOperation).where(
            ProjectFileOperation.operation_set_id == operation_set.id
        )
    )
    db.execute(
        delete(ProjectFileOperationSet).where(
            ProjectFileOperationSet.id == operation_set.id
        )
    )
    db.commit()
    worker = _idle_scheduler_worker(db, "missing-fos-scheduler")

    claim = Scheduler(
        db,
        runtime_profile=resolve_execution_profile(settings),
        settings=settings,
    ).claim_next(worker.worker_id, worker.instance_id)

    assert claim is None
    db.expire_all()
    assert db.get(Task, task.id).status == "queued"
    blocked = db.scalar(
        select(TaskEvent).where(
            TaskEvent.task_id == task.id,
            TaskEvent.event_type == "task.policy_execution_blocked",
        )
    )
    assert blocked is not None
    assert blocked.metadata_json["reason_code"] == "file_operation_set_missing"


def test_scheduler_blocks_generic_workspace_task_with_attached_fos(
    db,
    user,
    tmp_path,
):
    settings = _settings(tmp_path)
    project, session = _project_and_session(db, user, settings)
    task = _generic_workspace_task_with_fos(
        db,
        user,
        settings,
        project,
        session,
    )
    approval = db.scalar(
        select(Approval).where(Approval.task_id == task.id)
    )
    approval.status = "approved"
    approval.reviewed_by = user.id
    approval.reviewed_at = utc_now()
    task.status = "queued"
    task.queued_at = utc_now()
    db.commit()
    _open_gate(db)
    worker = _idle_scheduler_worker(db, "generic-fos-scheduler")

    claim = Scheduler(
        db,
        runtime_profile=resolve_execution_profile(settings),
        settings=settings,
    ).claim_next(worker.worker_id, worker.instance_id)

    assert claim is None
    db.expire_all()
    assert db.get(Task, task.id).status == "queued"
    blocked = db.scalar(
        select(TaskEvent).where(
            TaskEvent.task_id == task.id,
            TaskEvent.event_type == "task.policy_execution_blocked",
        )
    )
    assert blocked is not None
    assert blocked.metadata_json["reason_code"] == (
        "file_operation_forbidden_for_generic_profile"
    )


def test_task_service_requires_fos_for_controlled_profile(
    db,
    user,
    tmp_path,
):
    settings = _settings(tmp_path)
    project, session = _project_and_session(db, user, settings)
    with pytest.raises(
        DomainError,
        match="Controlled file creation requires a FileOperationSet",
    ):
        TaskService(db, settings)._create(
            user,
            project_id=project.id,
            session_id=session.id,
            agent_type="codex",
            task_type="agent_task",
            description="Missing FOS",
            priority=5,
            timeout_seconds=60,
            validation=None,
            operation_type="project.file_create",
            requested_sandbox="workspace-write",
        )


def test_legacy_project_write_entry_is_disabled(db, user, tmp_path):
    settings = _settings(tmp_path)
    project, session = _project_and_session(db, user, settings)
    with pytest.raises(DomainError, match="legacy_project_write_disabled"):
        TaskService(db, settings).create_project_write_task(
            user,
            project_id=project.id,
            session_id=session.id,
            agent_type="codex",
            task_type="agent_task",
            description="legacy write",
            priority=5,
            timeout_seconds=60,
        )


class _PartialWriter:
    def __init__(self):
        self.closed = False

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        self.closed = True

    def create(self, operation):
        if operation.ordinal == 0:
            return type(
                "Created",
                (),
                {
                    "operation_id": operation.operation_id,
                    "ordinal": 0,
                    "operation": operation.operation,
                    "relative_path": operation.relative_path,
                    "identity": (1, 1),
                    "size": 0,
                    "sha256": None,
                },
            )()
        raise RuntimeError("synthetic_failure")

    def rollback(self, _created):
        return type(
            "Rollback",
            (),
            {
                "complete": True,
                "removed": ("result",),
                "failed": (),
            },
        )()


def test_partial_failure_records_rollback_complete(
    db,
    user,
    tmp_path,
):
    settings = _settings(tmp_path)
    project, session = _project_and_session(db, user, settings)
    task = _create_file_task(db, user, settings, project, session)
    approval = db.scalar(
        select(Approval).where(Approval.task_id == task.id)
    )
    ApprovalService(db, settings=settings).decide(
        user,
        approval.id,
        approve=True,
        reason="approve",
    )
    TaskStateMachine(db).transition(task.id, "running", "task.started")
    db.commit()
    _open_gate(db)
    with pytest.raises(RuntimeError, match="synthetic_failure"):
        execute_approved_file_operations(
            db,
            settings,
            task=db.get(Task, task.id),
            approval=db.get(Approval, approval.id),
            execution_id=uuid4(),
            job_id=uuid4(),
            gate_epoch=1,
            operation_lease_acquire=(
                lambda _operation_id: str(uuid4())
            ),
            operation_lease_release=(
                lambda _operation_id, _lease_id: None
            ),
            owner_pid=os.getpid(),
            writer_factory=lambda *_args: _PartialWriter(),
        )
    run = db.scalar(select(ProjectFileOperationRun))
    assert run.state == "rolled_back"
    assert run.result_json["rollback"]["complete"] is True


def test_active_running_run_returns_operation_in_progress(
    db,
    user,
    tmp_path,
):
    settings, task, approval, operation_set = _running_controlled_task(
        db,
        user,
        tmp_path,
    )
    execution_id = uuid4()
    job_id = uuid4()
    db.add(
        ProjectFileOperationRun(
            execution_id=execution_id,
            job_id=job_id,
            task_id=task.id,
            operation_set_id=operation_set.operation_set_id,
            state="running",
            owner_pid=4242,
        )
    )
    db.commit()

    def forbidden_writer(*_args):
        raise AssertionError("writer must not run for an active run")

    with pytest.raises(
        FileOperationSpecError,
        match="operation_in_progress",
    ):
        execute_approved_file_operations(
            db,
            settings,
            task=task,
            approval=approval,
            execution_id=execution_id,
            job_id=job_id,
            gate_epoch=1,
            operation_lease_acquire=lambda _id: str(uuid4()),
            operation_lease_release=lambda _id, _lease: None,
            operation_owner_active=lambda _pid: True,
            writer_factory=forbidden_writer,
        )


def test_inactive_running_run_becomes_interrupted_without_replay(
    db,
    user,
    tmp_path,
):
    settings, task, approval, operation_set = _running_controlled_task(
        db,
        user,
        tmp_path,
    )
    execution_id = uuid4()
    job_id = uuid4()
    run = ProjectFileOperationRun(
        execution_id=execution_id,
        job_id=job_id,
        task_id=task.id,
        operation_set_id=operation_set.operation_set_id,
        state="running",
        owner_pid=4242,
    )
    db.add(run)
    db.flush()
    db.add(
        ProjectFileOperationJournal(
            run_id=run.id,
            execution_id=execution_id,
            operation_id=operation_set.operations[0].operation_id,
            ordinal=0,
            state="completed",
            result_json={"relative_path": "result"},
        )
    )
    db.commit()

    def forbidden_writer(*_args):
        raise AssertionError("interrupted run must not replay")

    result = execute_approved_file_operations(
        db,
        settings,
        task=task,
        approval=approval,
        execution_id=execution_id,
        job_id=job_id,
        gate_epoch=1,
        operation_lease_acquire=lambda _id: str(uuid4()),
        operation_lease_release=lambda _id, _lease: None,
        operation_owner_active=lambda _pid: False,
        writer_factory=forbidden_writer,
    )
    assert result["state"] == "interrupted"
    assert result["replayed"] is False
    db.expire_all()
    run = db.get(ProjectFileOperationRun, run.id)
    assert run.state == "interrupted"
    assert run.error_code == "owner_not_active"
    assert len(
        run.result_json["completed_before_interruption"]
    ) == 1


def test_unknown_owner_state_fails_closed(db, user, tmp_path):
    settings, task, approval, operation_set = _running_controlled_task(
        db,
        user,
        tmp_path,
    )
    execution_id = uuid4()
    job_id = uuid4()
    db.add(
        ProjectFileOperationRun(
            execution_id=execution_id,
            job_id=job_id,
            task_id=task.id,
            operation_set_id=operation_set.operation_set_id,
            state="running",
            owner_pid=4242,
        )
    )
    db.commit()
    with pytest.raises(FileOperationSpecError, match="state_unknown"):
        execute_approved_file_operations(
            db,
            settings,
            task=task,
            approval=approval,
            execution_id=execution_id,
            job_id=job_id,
            gate_epoch=1,
            operation_lease_acquire=lambda _id: str(uuid4()),
            operation_lease_release=lambda _id, _lease: None,
            operation_owner_active=lambda _pid: None,
            writer_factory=lambda *_args: (_ for _ in ()).throw(
                AssertionError("writer must not run")
            ),
        )


def test_controlled_codex_argv_parses_and_has_no_shell_tools(
    tmp_path,
):
    managed = tmp_path / "managed"
    managed.mkdir()
    settings = Settings(
        app_env="test",
        worker_adapter="codex",
        codex_provider="deepseek",
        codex_sandbox="workspace-write",
        managed_projects_root=str(managed),
    )
    spec = resolve_provider(settings)
    paths = CodexCliPaths(
        node_exe=spec.node_exe,
        js_entry=spec.js_entry,
        codex_home=spec.home,
        expected_version=spec.expected_version,
    )
    context = _execution_context()
    argv = build_argv(
        paths,
        cwd=str(tmp_path),
        sandbox="workspace-write",
        model=spec.model,
        skip_git_repo_check=True,
        controlled_file_operations=True,
        controlled_execution_context=context,
    )
    invocation = parse_codex_exec_argv(argv)
    assert invocation.controlled_file_operations is True
    assert invocation.controlled_file_env_vars == CONTROLLED_FILE_ENV_ORDER
    config = controlled_file_config_arguments(context)
    assert "features.shell_tool=false" in config
    assert "features.unified_exec=false" in config
    assert any("remoteagent_file_ops" in item for item in config)
    assert any(
        'default_tools_approval_mode="approve"' in item
        for item in config
    )
    assert any(
        "mcp_servers.remoteagent_file_ops.env_vars=" in item
        for item in config
    )
    resume_argv = build_argv(
        paths,
        cwd=str(tmp_path),
        sandbox="workspace-write",
        resume_id="00000000-0000-0000-0000-000000000001",
        model=spec.model,
        skip_git_repo_check=True,
        controlled_file_operations=True,
        controlled_execution_context=context,
    )
    assert parse_codex_exec_argv(
        resume_argv
    ).controlled_file_operations is True
    assert resume_argv.index("resume") > resume_argv.index(
        "mcp_servers.remoteagent_file_ops.command="
        + json.dumps(str(Path(sys.executable).resolve()))
    )


def test_actual_provider_tools_array_has_mcp_and_no_shell(tmp_path):
    captured = {}

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0"))
            captured["body"] = self.rfile.read(length)
            payload = (
                b'{"error":{"message":"probe only",'
                b'"type":"invalid_request_error"}}'
            )
            self.send_response(400)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, *_args):
            return

    server = socketserver.TCPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        home = tmp_path / "codex_home"
        home.mkdir()
        (home / "config.toml").write_text(
            "\n".join(
                [
                    'model = "deepseek-flash"',
                    'model_provider = "deepseek"',
                    'model_catalog_json = "D:/RemoteAgent/config/codex/deepseek_models.json"',
                    "[features]",
                    "prefer_mxc = true",
                    "[model_providers.deepseek]",
                    'name = "DeepSeek"',
                    'base_url = "https://api.deepseek.com/"',
                    'wire_api = "responses"',
                    'env_key = "DEEPSEEK_API_KEY"',
                    "requires_openai_auth = false",
                ]
            ),
            encoding="utf-8",
        )
        settings = Settings(
            app_env="test",
            worker_adapter="codex",
            codex_provider="deepseek",
            codex_sandbox="workspace-write",
            managed_projects_root=str(tmp_path),
        )
        spec = resolve_provider(settings)
        paths = CodexCliPaths(
            node_exe=spec.node_exe,
            js_entry=spec.js_entry,
            codex_home=str(home),
            expected_version=spec.expected_version,
        )
        context = _execution_context()
        argv = build_argv(
            paths,
            cwd=str(tmp_path),
            sandbox="read-only",
            model="deepseek-flash",
            skip_git_repo_check=True,
            controlled_file_operations=True,
            controlled_execution_context=context,
        )
        argv += [
            "--ephemeral",
            "-c",
            (
                "model_providers.deepseek.base_url="
                f'"http://127.0.0.1:{server.server_address[1]}/"'
            ),
            "probe tools only",
        ]
        env = dict(os.environ)
        env["CODEX_HOME"] = str(home)
        env["DEEPSEEK_API_KEY"] = "probe-only"
        env.update(context.environment())
        last_stderr = ""
        names = set()
        types = set()
        for _attempt in range(3):
            captured.clear()
            result = subprocess.run(
                argv,
                cwd=tmp_path,
                env=env,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=30,
            )
            last_stderr = result.stderr
            body = json.loads(captured["body"])
            tools = body.get("tools") or []
            names = {
                str(item.get("name") or "")
                for item in tools
                if isinstance(item, dict)
            }
            types = {
                str(item.get("type") or "")
                for item in tools
                if isinstance(item, dict)
            }
            if "mcp__remoteagent_file_ops" in names:
                break
        assert result.returncode != 0
        assert "mcp__remoteagent_file_ops" in names, last_stderr[-4000:]
        for forbidden in {
            "exec_command",
            "shell_command",
            "apply_patch",
        }:
            assert forbidden not in names
        assert "function" in types
    finally:
        server.shutdown()
        server.server_close()


def test_mcp_authorization_fails_closed_when_gate_closed(monkeypatch):
    import backend.process.ipc as ipc
    from backend.mcp import project_file_operation_server as server

    execution_id = uuid4()
    job_id = uuid4()
    task_id = uuid4()
    monkeypatch.setenv(
        "REMOTE_AGENT_EXECUTION_ID",
        str(execution_id),
    )
    monkeypatch.setenv("REMOTE_AGENT_JOB_ID", str(job_id))
    monkeypatch.setenv("REMOTE_AGENT_TASK_ID", str(task_id))
    monkeypatch.setattr(
        ipc,
        "named_pipe_request",
        lambda *_args, **_kwargs: {
            "ok": True,
            "result": {
                "authorized": False,
                "reason": "write_gate_closed",
            },
        },
    )
    with pytest.raises(PermissionError):
        server._authorize()


def test_mcp_server_exposes_only_no_argument_approved_operation_tool():
    from backend.mcp import project_file_operation_server as server

    listed = server._handle_request(
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/list",
        }
    )
    tools = listed["result"]["tools"]
    assert [item["name"] for item in tools] == [
        "execute_approved_file_operations"
    ]
    schema = tools[0]["inputSchema"]
    assert schema["properties"] == {}
    assert schema["additionalProperties"] is False
    rejected = server._handle_request(
        {
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "execute_approved_file_operations",
                "arguments": {
                    "relative_path": "escape.txt",
                },
            },
        }
    )
    assert rejected["result"]["isError"] is True


def test_mcp_only_completed_state_is_non_error(monkeypatch):
    from backend.mcp import project_file_operation_server as server

    request = {
        "jsonrpc": "2.0",
        "id": 3,
        "method": "tools/call",
        "params": {
            "name": "execute_approved_file_operations",
            "arguments": {},
        },
    }
    monkeypatch.setattr(
        server,
        "_execute",
        lambda: {"state": "interrupted"},
    )
    interrupted = server._handle_request(request)
    assert interrupted["result"]["isError"] is True
    monkeypatch.setattr(
        server,
        "_execute",
        lambda: {"state": "completed", "operations": []},
    )
    completed = server._handle_request(request)
    assert completed["result"]["isError"] is False


def test_supervisor_file_operation_authorization_requires_job_and_gate(
    engine,
    db,
    user,
    tmp_path,
):
    settings = _settings(tmp_path)
    project, session = _project_and_session(db, user, settings)
    task = _create_file_task(db, user, settings, project, session)
    approval = db.scalar(
        select(Approval).where(Approval.task_id == task.id)
    )
    ApprovalService(db, settings=settings).decide(
        user,
        approval.id,
        approve=True,
        reason="approve",
    )
    TaskStateMachine(db).transition(task.id, "running", "task.started")
    db.add(
        RuntimeWriteGate(
            id=1,
            state="open",
            epoch=1,
            updated_at=utc_now(),
            updated_by="test",
        )
    )
    db.commit()
    execution_id = uuid4()
    job_id = uuid4()
    close_entered = threading.Event()
    close_release = threading.Event()

    class Controller:
        @staticmethod
        def contains_process(pid):
            return pid == 4242

        @staticmethod
        def close():
            close_entered.set()
            assert close_release.wait(5)

    controller = Controller()
    service = SupervisorService(
        sessionmaker(bind=engine, expire_on_commit=False),
        settings,
    )
    service._state = SupervisorState.READY
    service._write_gate_state = "open"
    service._write_gate_epoch = 1
    service._runtimes[execution_id] = ExecutionRuntime(
        task_id=task.id,
        execution_id=execution_id,
        job_id=job_id,
        worker_id="worker",
        worker_instance_id=uuid4(),
        controller=controller,
        sandbox_mode="workspace-write",
        write_admitted=True,
        controlled_file_operations=True,
        gate_epoch=1,
    )
    request = {
        "execution_id": str(execution_id),
        "job_id": str(job_id),
        "process_id": 4242,
    }
    authorized = service._authorize_file_operation(request)
    assert authorized["authorized"] is True
    assert authorized["task_id"] == str(task.id)
    assert service._authorize_file_operation(
        {**request, "process_id": 4343}
    )["authorized"] is False

    operation_set = load_operation_set(db, task.id)
    assert operation_set is not None
    first_operation = operation_set.operations[0].operation_id
    second_operation = operation_set.operations[1].operation_id
    lease_request = {
        "execution_id": str(execution_id),
        "job_id": str(job_id),
        "process_id": 4242,
        "operation_id": str(first_operation),
    }
    acquired = service._acquire_file_operation_lease(lease_request)
    assert acquired["leased"] is True
    duplicate = service._acquire_file_operation_lease(lease_request)
    assert duplicate == {
        "leased": False,
        "reason": "operation_in_progress",
    }
    assert service._release_file_operation_lease(
        {
            "lease_id": acquired["lease_id"],
            "execution_id": str(execution_id),
            "job_id": str(job_id),
            "operation_id": str(first_operation),
            "process_id": 4242,
        }
    ) == {"released": True}
    active = service._acquire_file_operation_lease(lease_request)
    assert active["leased"] is True

    closer = threading.Thread(
        target=lambda: service._write_gate_set(False)
    )
    closer.start()
    assert close_entered.wait(2)
    blocked = service._acquire_file_operation_lease(
        {
            **lease_request,
            "operation_id": str(second_operation),
        }
    )
    assert blocked == {
        "leased": False,
        "reason": "write_gate_closed",
    }
    close_release.set()
    closer.join(5)
    assert not closer.is_alive()
    expired = service._release_file_operation_lease(
        {
            "lease_id": active["lease_id"],
            "execution_id": str(execution_id),
            "job_id": str(job_id),
            "operation_id": str(first_operation),
            "process_id": 4242,
        }
    )
    assert expired == {
        "released": False,
        "reason": "lease_invalid_or_expired",
    }


@pytest.mark.skipif(os.name != "nt", reason="controlled writer requires Windows")
def test_worker_controlled_task_fails_when_success_has_no_file_operation_run(
    engine,
    db,
    user,
    tmp_path,
):
    settings, task, approval, operation_set = _running_controlled_task(
        db, user, tmp_path
    )
    task_id = task.id
    approval_id = approval.id
    db.rollback()

    claim = _execute_with_worker(engine, settings, task)

    with db:
        db.expire_all()
        task = db.get(Task, task_id)
        events = list(
            db.scalars(
                select(TaskEvent)
                .where(TaskEvent.task_id == task_id)
                .order_by(TaskEvent.sequence)
            )
        )
        runs = list(
            db.scalars(
                select(ProjectFileOperationRun).where(
                    ProjectFileOperationRun.execution_id
                    == claim.execution_id
                )
            )
        )
    assert task is not None
    assert task.status == "failed"
    assert task.exit_code == 0
    assert task.error_message == (
        "controlled_file_operation_not_completed:run_missing"
    )
    assert runs == []
    assert all(event.event_type != "task.succeeded" for event in events)
    assert [event.event_type for event in events][-2:] == [
        "task.execution_result",
        "task.failed",
    ]
    execution_event = next(
        event
        for event in events
        if event.event_type == "task.execution_result"
    )
    assert execution_event.metadata_json["succeeded"] is False
    assert (
        execution_event.metadata_json[
            "controlled_file_operation_verified"
        ]
        is False
    )
    assert (
        execution_event.metadata_json[
            "controlled_file_operation_reason"
        ]
        == "run_missing"
    )


@pytest.mark.skipif(os.name != "nt", reason="controlled writer requires Windows")
def test_worker_controlled_task_succeeds_only_with_complete_execution(
    engine,
    db,
    user,
    tmp_path,
):
    settings, task, approval, operation_set = _running_controlled_task(
        db, user, tmp_path
    )
    task_id = task.id
    approval_id = approval.id
    project = db.get(Project, task.project_id)
    assert project is not None
    project_root = Path(project.root_path)
    db.rollback()

    def complete(execution_id, job_id):
        _complete_with_real_writer(
            engine,
            settings,
            task_id,
            approval_id,
            execution_id,
            job_id,
        )

    _execute_with_worker(engine, settings, task, complete)

    with db:
        db.expire_all()
        task = db.get(Task, task_id)
        events = list(
            db.scalars(
                select(TaskEvent)
                .where(TaskEvent.task_id == task_id)
                .order_by(TaskEvent.sequence)
            )
        )
    assert task is not None
    assert task.status == "succeeded"
    assert task.error_message is None
    assert events[-1].event_type == "task.succeeded"
    execution_event = next(
        event
        for event in events
        if event.event_type == "task.execution_result"
    )
    assert execution_event.metadata_json["succeeded"] is True
    assert (
        execution_event.metadata_json[
            "controlled_file_operation_verified"
        ]
        is True
    )
    assert (project_root / "result" / "test.txt").is_file()


@pytest.mark.skipif(os.name != "nt", reason="controlled writer requires Windows")
def test_worker_rejects_controlled_file_hash_mismatch(
    engine,
    db,
    user,
    tmp_path,
):
    settings, task, approval, operation_set = _running_controlled_task(
        db, user, tmp_path
    )
    task_id = task.id
    approval_id = approval.id
    project = db.get(Project, task.project_id)
    assert project is not None
    project_root = Path(project.root_path)
    db.rollback()

    def complete_then_tamper(execution_id, job_id):
        _complete_with_real_writer(
            engine,
            settings,
            task_id,
            approval_id,
            execution_id,
            job_id,
        )
        target = project_root / "result" / "test.txt"
        target.write_text("tampered", encoding="utf-8")

    _execute_with_worker(engine, settings, task, complete_then_tamper)

    db.expire_all()
    task = db.get(Task, task_id)
    assert task is not None
    assert task.status == "failed"
    assert task.error_message == (
        "controlled_file_operation_not_completed:file_state_mismatch"
    )


@pytest.mark.skipif(os.name != "nt", reason="controlled writer requires Windows")
def test_worker_rejects_controlled_extra_file_change(
    engine,
    db,
    user,
    tmp_path,
):
    settings, task, approval, operation_set = _running_controlled_task(
        db, user, tmp_path
    )
    task_id = task.id
    approval_id = approval.id
    project = db.get(Project, task.project_id)
    assert project is not None
    project_root = Path(project.root_path)
    db.rollback()

    def complete_then_add_extra(execution_id, job_id):
        _complete_with_real_writer(
            engine,
            settings,
            task_id,
            approval_id,
            execution_id,
            job_id,
        )
        (project_root / "extra.txt").write_text(
            "unauthorized",
            encoding="utf-8",
        )

    _execute_with_worker(
        engine,
        settings,
        task,
        complete_then_add_extra,
    )

    db.expire_all()
    task = db.get(Task, task_id)
    assert task is not None
    assert task.status == "failed"
    assert task.error_message == (
        "controlled_file_operation_not_completed:change_scope_mismatch"
    )


@pytest.mark.skipif(os.name != "nt", reason="controlled writer requires Windows")
@pytest.mark.parametrize("change_kind", ["modified", "deleted"])
def test_worker_rejects_modified_or_deleted_unapproved_file(
    engine,
    db,
    user,
    tmp_path,
    change_kind,
):
    settings, task, approval, operation_set = _running_controlled_task(
        db, user, tmp_path
    )
    task_id = task.id
    approval_id = approval.id
    project = db.get(Project, task.project_id)
    assert project is not None
    project_root = Path(project.root_path)
    seed = project_root / "preexisting.txt"
    db.rollback()
    seed.write_text("before", encoding="utf-8")

    def complete_then_change_seed(execution_id, job_id):
        _complete_with_real_writer(
            engine,
            settings,
            task_id,
            approval_id,
            execution_id,
            job_id,
        )
        if change_kind == "modified":
            seed.write_text("after", encoding="utf-8")
        else:
            seed.unlink()

    _execute_with_worker(
        engine,
        settings,
        task,
        complete_then_change_seed,
    )

    db.expire_all()
    task = db.get(Task, task_id)
    assert task is not None
    assert task.status == "failed"
    assert task.error_message == (
        "controlled_file_operation_not_completed:change_scope_mismatch"
    )


@pytest.mark.skipif(os.name != "nt", reason="controlled writer requires Windows")
def test_worker_rejects_incomplete_controlled_journal(
    engine,
    db,
    user,
    tmp_path,
):
    settings, task, approval, operation_set = _running_controlled_task(
        db, user, tmp_path
    )
    task_id = task.id
    approval_id = approval.id
    execution_id = uuid4()
    job_id = uuid4()
    db.rollback()

    def complete_then_mark_journal_running(real_execution_id, real_job_id):
        _complete_with_real_writer(
            engine,
            settings,
            task_id,
            approval_id,
            real_execution_id,
            real_job_id,
        )
        factory = sessionmaker(bind=engine, expire_on_commit=False)
        with factory() as action_db:
            journal = action_db.scalar(
                select(ProjectFileOperationJournal)
                .where(
                    ProjectFileOperationJournal.execution_id
                    == real_execution_id
                )
                .order_by(ProjectFileOperationJournal.ordinal)
            )
            assert journal is not None
            journal.state = "running"
            action_db.commit()

    _execute_with_worker(
        engine,
        settings,
        task,
        complete_then_mark_journal_running,
    )

    db.expire_all()
    task = db.get(Task, task_id)
    assert task is not None
    assert task.status == "failed"
    assert task.error_message == (
        "controlled_file_operation_not_completed:journal_incomplete"
    )


@pytest.mark.skipif(os.name != "nt", reason="controlled writer requires Windows")
def test_directory_only_controlled_task_can_succeed(
    engine,
    db,
    user,
    tmp_path,
):
    settings = _settings(tmp_path)
    project, session = _project_and_session(db, user, settings)
    task = _create_file_task(
        db,
        user,
        settings,
        project,
        session,
        operations=[
            {
                "operation": "create_directory",
                "relative_path": "directory-only",
                "overwrite": False,
                "maximum_size": 1024,
            }
        ],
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
    TaskStateMachine(db).transition(task.id, "running", "task.started")
    db.commit()
    _open_gate(db)
    task_id = task.id
    approval_id = approval.id
    project_root = Path(project.root_path)
    db.rollback()

    def complete(execution_id, job_id):
        _complete_with_real_writer(
            engine,
            settings,
            task_id,
            approval_id,
            execution_id,
            job_id,
        )

    _execute_with_worker(engine, settings, task, complete)

    db.expire_all()
    task = db.get(Task, task_id)
    assert task is not None
    assert task.status == "succeeded"
    assert (project_root / "directory-only").is_dir()


@pytest.mark.skipif(os.name != "nt", reason="controlled writer requires Windows")
def test_worker_rejects_interrupted_file_operation_run(
    engine,
    db,
    user,
    tmp_path,
):
    settings, task, approval, operation_set = _running_controlled_task(
        db, user, tmp_path
    )
    task_id = task.id
    approval_id = approval.id
    db.rollback()

    def complete_then_interrupt(execution_id, job_id):
        _complete_with_real_writer(
            engine,
            settings,
            task_id,
            approval_id,
            execution_id,
            job_id,
        )
        factory = sessionmaker(bind=engine, expire_on_commit=False)
        with factory() as action_db:
            run = action_db.scalar(
                select(ProjectFileOperationRun).where(
                    ProjectFileOperationRun.execution_id
                    == execution_id
                )
            )
            assert run is not None
            run.state = "interrupted"
            action_db.commit()

    _execute_with_worker(
        engine,
        settings,
        task,
        complete_then_interrupt,
    )

    db.expire_all()
    task = db.get(Task, task_id)
    assert task is not None
    assert task.status == "failed"
    assert task.error_message == (
        "controlled_file_operation_not_completed:run_not_completed"
    )


@pytest.mark.skipif(os.name != "nt", reason="controlled writer requires Windows")
def test_sqlite_busy_retries_finalization_without_replaying_writer(
    engine,
    db,
    user,
    tmp_path,
    monkeypatch,
):
    settings, task, approval, operation_set = _running_controlled_task(
        db, user, tmp_path
    )
    task_id = task.id
    approval_id = approval.id
    db.rollback()
    calls = {"writer": 0, "verify": 0}

    def complete_once(execution_id, job_id):
        calls["writer"] += 1
        _complete_with_real_writer(
            engine,
            settings,
            task_id,
            approval_id,
            execution_id,
            job_id,
        )

    from backend.workers import worker as worker_module

    original_verify = worker_module.verify_completed_file_operation_execution

    def flaky_verify(*args, **kwargs):
        calls["verify"] += 1
        if calls["verify"] < 3:
            raise OperationalError(
                "verification",
                {},
                RuntimeError("database is locked"),
            )
        return original_verify(*args, **kwargs)

    monkeypatch.setattr(
        worker_module,
        "verify_completed_file_operation_execution",
        flaky_verify,
    )
    _execute_with_worker(engine, settings, task, complete_once)

    db.expire_all()
    task = db.get(Task, task_id)
    assert task is not None
    assert task.status == "succeeded"
    assert calls == {"writer": 1, "verify": 3}


@pytest.mark.skipif(os.name != "nt", reason="controlled writer requires Windows")
def test_duplicate_run_and_journal_constraints_prevent_ambiguity(
    engine,
    db,
    user,
    tmp_path,
):
    settings, task, approval, operation_set = _running_controlled_task(
        db, user, tmp_path
    )
    execution_id = uuid4()
    job_id = uuid4()
    _complete_with_real_writer(
        engine,
        settings,
        task.id,
        approval.id,
        execution_id,
        job_id,
    )
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    with factory() as duplicate_db:
        run = duplicate_db.scalar(
            select(ProjectFileOperationRun).where(
                ProjectFileOperationRun.execution_id == execution_id
            )
        )
        journal = duplicate_db.scalar(
            select(ProjectFileOperationJournal).where(
                ProjectFileOperationJournal.execution_id
                == execution_id
            )
        )
        assert run is not None
        assert journal is not None
        duplicate_db.add(
            ProjectFileOperationRun(
                execution_id=execution_id,
                job_id=job_id,
                task_id=task.id,
                operation_set_id=operation_set.operation_set_id,
                state="completed",
                owner_pid=os.getpid(),
            )
        )
        with pytest.raises(IntegrityError):
            duplicate_db.commit()
        duplicate_db.rollback()
        duplicate_db.add(
            ProjectFileOperationJournal(
                run_id=run.id,
                execution_id=execution_id,
                operation_id=journal.operation_id,
                ordinal=journal.ordinal,
                state="completed",
                result_json=journal.result_json,
            )
        )
        with pytest.raises(IntegrityError):
            duplicate_db.commit()
        duplicate_db.rollback()


@pytest.mark.skipif(os.name != "nt", reason="controlled writer requires Windows")
def test_concurrent_controlled_terminal_commit_has_single_winner(
    tmp_path,
):
    settings = _settings(tmp_path)
    database_path = (tmp_path / "terminal-race.db").as_posix()
    race_engine = create_engine(
        f"sqlite:///{database_path}",
        connect_args={"check_same_thread": False},
    )

    @event.listens_for(race_engine, "connect")
    def sqlite_pragmas(connection, _record):
        cursor = connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.execute("PRAGMA busy_timeout=5000")
        cursor.close()

    Base.metadata.create_all(race_engine)
    factory = sessionmaker(bind=race_engine, expire_on_commit=False)
    with factory() as setup_db:
        race_user = User(
            username=f"race-{uuid4().hex}",
            display_name="Race User",
            status="active",
        )
        setup_db.add(race_user)
        setup_db.commit()
        project, session = _project_and_session(
            setup_db, race_user, settings
        )
        task = _create_file_task(
            setup_db, race_user, settings, project, session
        )
        approval = setup_db.scalar(
            select(Approval).where(Approval.task_id == task.id)
        )
        ApprovalService(setup_db, settings=settings).decide(
            race_user,
            approval.id,
            approve=True,
            reason="approve",
        )
        TaskStateMachine(setup_db).transition(
            task.id,
            "running",
            "task.started",
        )
        _open_gate(setup_db)
        task_id = task.id
        approval_id = approval.id
        project_root = Path(project.root_path)
        operation_set = load_operation_set(setup_db, task.id)
        assert operation_set is not None
        before = capture_project_snapshot(project_root)

    execution_id = uuid4()
    job_id = uuid4()
    _complete_with_real_writer(
        race_engine,
        settings,
        task_id,
        approval_id,
        execution_id,
        job_id,
    )
    after = capture_project_snapshot(project_root)
    report = compare_project_snapshots(before, after)
    directory_evidence = capture_directory_evidence(
        project_root,
        operation_set.project_root_identity,
        operation_set,
    )
    claim = ExecutionClaim(task_id, execution_id, job_id)
    worker_id = f"terminal-race-{uuid4().hex}"
    first = Worker(
        factory,
        settings,
        adapter=_NoopSuccessAdapter(),
        process_supervisor=_LocalTestSupervisor(),
        worker_id=worker_id,
    )
    second = Worker(
        factory,
        settings,
        adapter=_NoopSuccessAdapter(),
        process_supervisor=_LocalTestSupervisor(),
        worker_id=worker_id,
    )
    second.instance_id = first.instance_id
    now = utc_now()
    with factory() as setup_db:
        setup_db.add(
            WorkerRecord(
                worker_id=worker_id,
                instance_id=first.instance_id,
                process_id=os.getpid(),
                process_started_at=None,
                status="running",
                current_task_id=task_id,
                last_heartbeat=now,
                started_at=now,
            )
        )
        setup_db.commit()
    barrier = threading.Barrier(2)
    errors = []

    def finish(worker):
        try:
            barrier.wait(timeout=5)
            worker._finish_succeeded_execution(
                task_id,
                AdapterResult(True, "completed", exit_code=0),
                claim,
                controlled_file_task=True,
                change_report=report,
                final_snapshot=after,
                directory_evidence=directory_evidence,
            )
        except Exception as exc:
            errors.append(exc)

    threads = [
        threading.Thread(target=finish, args=(first,)),
        threading.Thread(target=finish, args=(second,)),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=10)
        assert not thread.is_alive()
    assert errors == []
    with factory() as verify_db:
        final_task = verify_db.get(Task, task_id)
        succeeded_events = list(
            verify_db.scalars(
                select(TaskEvent).where(
                    TaskEvent.task_id == task_id,
                    TaskEvent.event_type == "task.succeeded",
                )
            )
        )
        worker_record = verify_db.scalar(
            select(WorkerRecord).where(
                WorkerRecord.worker_id == worker_id
            )
        )
    assert final_task is not None
    assert final_task.status == "succeeded"
    assert len(succeeded_events) == 1
    assert worker_record is not None
    assert worker_record.current_task_id is None
    race_engine.dispose()


def test_controlled_mcp_environment_config_is_exact_and_fail_closed(
    tmp_path,
):
    settings = Settings(
        app_env="test",
        worker_adapter="codex",
        codex_provider="deepseek",
        codex_sandbox="workspace-write",
        managed_projects_root=str(tmp_path),
    )
    spec = resolve_provider(settings)
    paths = CodexCliPaths(
        node_exe=spec.node_exe,
        js_entry=spec.js_entry,
        codex_home=spec.home,
        expected_version=spec.expected_version,
    )
    context = _execution_context()
    argv = build_argv(
        paths,
        cwd=str(tmp_path),
        sandbox="workspace-write",
        model=spec.model,
        controlled_file_operations=True,
        controlled_execution_context=context,
    )
    invocation = parse_codex_exec_argv(argv)
    assert invocation.controlled_file_env_vars == CONTROLLED_FILE_ENV_ORDER
    assert set(context.environment()) == CONTROLLED_FILE_ENV_KEYS
    assert "DEEPSEEK_API_KEY" not in context.environment()

    config = controlled_file_config_arguments(context)
    prefix = "mcp_servers.remoteagent_file_ops.env_vars="
    env_value = next(value for value in config if value.startswith(prefix))
    assert json.loads(env_value[len(prefix) :]) == list(
        CONTROLLED_FILE_ENV_ORDER
    )

    with pytest.raises(CodexCliError):
        build_argv(
            paths,
            cwd=str(tmp_path),
            sandbox="workspace-write",
            controlled_file_operations=True,
        )
    with pytest.raises(CodexCliError):
        build_argv(
            paths,
            cwd=str(tmp_path),
            sandbox="workspace-write",
            controlled_file_operations=False,
            controlled_execution_context=context,
        )

    missing = list(argv)
    index = missing.index(env_value)
    del missing[index - 1 : index + 1]
    with pytest.raises(CodexCliError):
        parse_codex_exec_argv(missing)

    duplicate = list(argv)
    duplicate += ["-c", env_value]
    with pytest.raises(CodexCliError):
        parse_codex_exec_argv(duplicate)

    extra_key_value = prefix + json.dumps(
        [
            *CONTROLLED_FILE_ENV_ORDER,
            "DEEPSEEK_API_KEY",
        ]
    )
    extra_key = [
        extra_key_value if item == env_value else item
        for item in argv
    ]
    with pytest.raises(CodexCliError):
        parse_codex_exec_argv(extra_key)

    duplicate_key = [
        (
            prefix
            + json.dumps(
                [
                    *CONTROLLED_FILE_ENV_ORDER[:-1],
                    CONTROLLED_FILE_ENV_ORDER[-1].lower(),
                ]
            )
            if item == env_value
            else item
        )
        for item in argv
    ]
    with pytest.raises(CodexCliError):
        parse_codex_exec_argv(duplicate_key)

    mixed_env = list(argv)
    mixed_env += [
        "-c",
        'mcp_servers.remoteagent_file_ops.env={REMOTE_AGENT_TASK_ID="other"}',
    ]
    with pytest.raises(CodexCliError):
        parse_codex_exec_argv(mixed_env)


def test_concurrent_controlled_contexts_are_isolated(tmp_path):
    settings = Settings(
        app_env="test",
        worker_adapter="codex",
        codex_provider="deepseek",
        codex_sandbox="workspace-write",
        managed_projects_root=str(tmp_path),
    )
    spec = resolve_provider(settings)
    paths = CodexCliPaths(
        node_exe=spec.node_exe,
        js_entry=spec.js_entry,
        codex_home=spec.home,
        expected_version=spec.expected_version,
    )
    contexts = [_execution_context() for _ in range(16)]

    def build(context):
        argv = build_argv(
            paths,
            cwd=str(tmp_path),
            sandbox="workspace-write",
            model=spec.model,
            controlled_file_operations=True,
            controlled_execution_context=context,
        )
        invocation = parse_codex_exec_argv(argv)
        return context.environment(), invocation.controlled_file_env_vars

    with ThreadPoolExecutor(max_workers=8) as executor:
        results = list(executor.map(build, contexts))

    assert len(
        {
            environment["REMOTE_AGENT_EXECUTION_ID"]
            for environment, _allowlist in results
        }
    ) == len(contexts)
    assert all(
        allowlist == CONTROLLED_FILE_ENV_ORDER
        for _environment, allowlist in results
    )
    for context, (environment, _allowlist) in zip(contexts, results):
        assert environment == context.environment()
        assert "DEEPSEEK_API_KEY" not in environment


def test_supervisor_validates_exact_mcp_context_and_rejects_cross_execution(
    engine,
    db,
    user,
    tmp_path,
    monkeypatch,
):
    settings, task, _approval, _operation_set = _running_controlled_task(
        db, user, tmp_path
    )
    home = tmp_path / "codex_home"
    home.mkdir()
    (home / "config.toml").write_text(
        Path("config/codex/deepseek_config.toml").read_text(
            encoding="utf-8"
        ),
        encoding="utf-8",
    )
    settings = Settings(
        app_env="test",
        worker_adapter="codex",
        codex_provider="deepseek",
        codex_sandbox="workspace-write",
        managed_projects_root=settings.managed_projects_root,
        codex_deepseek_home=str(home),
    )
    spec = resolve_provider(settings)
    paths = CodexCliPaths(
        node_exe=spec.node_exe,
        js_entry=spec.js_entry,
        codex_home=spec.home,
        expected_version=spec.expected_version,
    )
    context = ControlledExecutionContext(
        execution_id=uuid4(),
        job_id=uuid4(),
        task_id=task.id,
        database_url=settings.database_url,
        supervisor_pipe_name=settings.supervisor_pipe_name,
    )
    argv = build_argv(
        paths,
        cwd=str(task.project.root_path),
        sandbox="read-only",
        model=spec.model,
        controlled_file_operations=True,
        controlled_execution_context=context,
    )
    env = {
        **context.environment(),
        "CODEX_HOME": str(home),
        "DEEPSEEK_API_KEY": "synthetic-test-only",
        "NO_PROXY": "127.0.0.1,localhost,::1",
    }
    service = SupervisorService(
        sessionmaker(bind=engine, expire_on_commit=False),
        settings,
    )
    project = db.get(Project, task.project_id)
    assert project is not None
    validated = service._validate_codex_start(
        task,
        argv,
        project.root_path,
        env,
        context.execution_id,
        context.job_id,
    )
    assert validated is not None
    assert validated.invocation.sandbox == "read-only"
    assert validated.invocation.controlled_file_env_vars == (
        CONTROLLED_FILE_ENV_ORDER
    )

    workspace_argv = build_argv(
        paths,
        cwd=str(task.project.root_path),
        sandbox="workspace-write",
        model=spec.model,
        controlled_file_operations=True,
        controlled_execution_context=context,
    )
    with pytest.raises(PermissionError, match="read-only Codex main"):
        service._validate_codex_start(
            task,
            workspace_argv,
            project.root_path,
            env,
            context.execution_id,
            context.job_id,
        )

    wrong_job = dict(env)
    wrong_job["REMOTE_AGENT_JOB_ID"] = str(uuid4())
    with pytest.raises(PermissionError, match="environment mismatch"):
        service._validate_codex_start(
            task,
            argv,
            project.root_path,
            wrong_job,
            context.execution_id,
            context.job_id,
        )

    original_policy = dict(task.policy_decision_json)
    for key, value in (
        (
            "execution_profile_id",
            GENERIC_CODEX_WORKSPACE_WRITE_PROFILE,
        ),
        (
            "execution_capabilities",
            [
                *original_policy["execution_capabilities"],
                "sandbox.workspace_write",
            ],
        ),
    ):
        invalid_policy = dict(original_policy)
        invalid_policy[key] = value
        task.policy_decision_json = invalid_policy
        db.commit()
        with pytest.raises(PermissionError, match="PolicyDecision"):
            service._validate_codex_start(
                task,
                argv,
                project.root_path,
                env,
                context.execution_id,
                context.job_id,
            )

    task.policy_decision_json = original_policy
    db.commit()
    monkeypatch.setattr(
        "backend.services.project_write_authorization."
        "verify_task_operation_set",
        lambda *_args, **_kwargs: FileOperationRevalidation(
            False,
            "file_operation_set_missing",
        ),
    )
    with pytest.raises(
        PermissionError,
        match="file_operation_set_missing",
    ):
        service._validate_codex_start(
            task,
            argv,
            project.root_path,
            env,
            context.execution_id,
            context.job_id,
        )

    wrong_task = dict(env)
    wrong_task["REMOTE_AGENT_TASK_ID"] = str(uuid4())
    with pytest.raises(PermissionError, match="environment mismatch"):
        service._validate_codex_start(
            task,
            argv,
            project.root_path,
            wrong_task,
            context.execution_id,
            context.job_id,
        )

    wrong_database = dict(env)
    wrong_database["REMOTE_AGENT_DATABASE_URL"] = "sqlite:///D:/other.db"
    with pytest.raises(PermissionError, match="environment mismatch"):
        service._validate_codex_start(
            task,
            argv,
            project.root_path,
            wrong_database,
            context.execution_id,
            context.job_id,
        )
