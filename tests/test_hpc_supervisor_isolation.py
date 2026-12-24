from threading import Event
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy.orm import sessionmaker

from backend.process.ipc import ExecutionLost
from backend.process.supervisor_service import SupervisorService
from backend.settings import Settings
from backend.storage.models import (
    Task,
    Worker as WorkerRecord,
)


def _settings(tmp_path):
    return Settings(
        _env_file=None,
        app_env="test",
        worker_adapter="mock",
        supervisor_spool_dir=str(tmp_path / "supervisor-spool"),
    )


def _factory(engine):
    return sessionmaker(
        bind=engine,
        expire_on_commit=False,
        autoflush=False,
    )


def _running_task(
    db,
    user,
    project,
    remote_session,
    *,
    execution_backend: str,
    description: str,
):
    task = Task(
        session_id=remote_session.id,
        project_id=project.id,
        user_id=user.id,
        agent_type=None if execution_backend == "hpc" else "codex",
        execution_backend=execution_backend,
        task_type="hpc_slurm" if execution_backend == "hpc" else "agent_task",
        description=description,
        status="running",
        priority=5,
        policy_decision_required=True,
    )
    db.add(task)
    db.flush()
    return task


def test_supervisor_recovery_processes_only_local_running_tasks(
    engine,
    db,
    user,
    project,
    remote_session,
    tmp_path,
    monkeypatch,
):
    local = _running_task(
        db,
        user,
        project,
        remote_session,
        execution_backend="local",
        description="Local codex process",
    )
    hpc = _running_task(
        db,
        user,
        project,
        remote_session,
        execution_backend="hpc",
        description="Remote Slurm job",
    )
    db.commit()

    service = SupervisorService(_factory(engine), _settings(tmp_path))
    ready = Event()
    ready.set()
    service.pipe = SimpleNamespace(ready=ready)
    seen: list = []
    monkeypatch.setattr(
        service,
        "_execution_context",
        lambda task_id: seen.append(task_id) or None,
    )

    service._recover_all()
    assert seen == [local.id]
    assert hpc.id not in seen


def test_supervisor_monitor_skips_hpc_task_before_process_identity_check(
    engine,
    db,
    user,
    project,
    remote_session,
    tmp_path,
    monkeypatch,
):
    hpc = _running_task(
        db,
        user,
        project,
        remote_session,
        execution_backend="hpc",
        description="Remote Slurm job",
    )
    worker = WorkerRecord(
        worker_id=f"hpc-worker-{uuid4().hex}",
        instance_id=uuid4(),
        process_id=None,
        process_started_at=None,
        status="running",
        current_task_id=hpc.id,
    )
    db.add(worker)
    db.commit()

    service = SupervisorService(_factory(engine), _settings(tmp_path))

    def unexpected_process_check(*_args, **_kwargs):
        raise AssertionError("HPC task reached local process check")

    def unexpected_recovery(*_args, **_kwargs):
        raise AssertionError("HPC task reached local Supervisor recovery")

    monkeypatch.setattr(
        "backend.process.supervisor_service.process_identity_matches",
        unexpected_process_check,
    )
    monkeypatch.setattr(service, "_execution_context", unexpected_recovery)

    service._monitor_workers()


def test_supervisor_authorize_rejects_hpc_task_for_local_worker(
    engine,
    db,
    user,
    project,
    remote_session,
    tmp_path,
    monkeypatch,
):
    hpc = _running_task(
        db,
        user,
        project,
        remote_session,
        execution_backend="hpc",
        description="Remote Slurm job",
    )
    instance_id = uuid4()
    worker = WorkerRecord(
        worker_id=f"hpc-auth-{uuid4().hex}",
        instance_id=instance_id,
        process_id=12345,
        process_started_at=None,
        status="running",
        current_task_id=hpc.id,
    )
    db.add(worker)
    db.commit()

    service = SupervisorService(_factory(engine), _settings(tmp_path))
    monkeypatch.setattr(
        "backend.process.supervisor_service.process_identity_matches",
        lambda *_args, **_kwargs: True,
    )

    with pytest.raises(ExecutionLost):
        service._authorize(
            {
                "worker_id": worker.worker_id,
                "instance_id": str(instance_id),
                "task_id": str(hpc.id),
                "execution_id": str(uuid4()),
                "job_id": str(uuid4()),
                "process_id": 12345,
            },
            12345,
        )
