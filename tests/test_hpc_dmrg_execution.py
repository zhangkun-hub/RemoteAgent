from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, event, func, select
from sqlalchemy.orm import sessionmaker

from backend.channels.task_event_scanner import ChannelTaskEventScanner
from backend.hpc.dmrg_spec import (
    DmrgArtifacts,
    DmrgRunSpec,
    build_dmrg_run_paths,
    render_dmrg_artifacts,
)
from backend.hpc.dmrg_task_service import (
    DmrgTaskService,
    FROZEN_ARTIFACTS_EVENT,
)
from backend.hpc.hpc_execution_service import (
    HpcExecutionMode,
    HpcExecutionService,
)
from backend.hpc.remote_files import (
    RemoteFileClient,
    RemoteFileError,
)
from backend.hpc.slurm_client import (
    SlurmAccounting,
    SlurmClientError,
)
from backend.hpc.ssh_transport import SshTransportError
from backend.services.approval_service import ApprovalService
from backend.services.conversation_service import ConversationService
from backend.services.conversation_message_service import (
    ConversationMessageService,
)
from backend.services.errors import DomainError
from backend.services.task_service import TaskService
from backend.settings import Settings
from backend.storage.models import (
    Approval,
    Base,
    ChannelConnector,
    ChannelIdentity,
    ChannelInboundMessage,
    ChannelOutboxMessage,
    ChannelTaskLink,
    ConversationMessage,
    HpcJob,
    Task,
    TaskEvent,
    User,
)

from test_hpc_execution_service import FakeSlurmClient
from test_hpc_remote_files import (
    FakeRemoteFileTransport,
    REMOTE_ROOT,
)


BINARY_PATH = "/share/home/zhangkun/DMRGtJModel/build/dmrg"
BINARY_SHA256 = (
    "b750ad64630f61ecf216188cf39690b051f46a6c574ab401bab20e7003d9c07d"
)


def _settings(tmp_path, *, binary_sha256=BINARY_SHA256):
    return Settings(
        _env_file=None,
        app_env="test",
        worker_adapter="mock",
        conversation_workspace_root=str(tmp_path / "workspaces"),
        hpc_remote_root=REMOTE_ROOT,
        hpc_dmrg_binary_path=BINARY_PATH,
        hpc_dmrg_binary_sha256=binary_sha256,
        hpc_local_file_root=str(tmp_path / "local"),
        hpc_runtime_mode="disabled",
        hpc_poll_interval_seconds=0.01,
        hpc_runtime_backoff_seconds=0.01,
        hpc_lease_seconds=5,
        hpc_command_timeout_seconds=30,
    )


@pytest.fixture
def dmrg_store(tmp_path):
    engine = create_engine(
        f"sqlite:///{(tmp_path / 'dmrg-execution.db').as_posix()}",
        connect_args={"check_same_thread": False},
    )

    @event.listens_for(engine, "connect")
    def configure(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("PRAGMA busy_timeout=5000")

    Base.metadata.create_all(engine)
    factory = sessionmaker(
        bind=engine,
        expire_on_commit=False,
        autoflush=False,
    )
    try:
        yield engine, factory
    finally:
        engine.dispose()


def _seed_subject(factory):
    with factory() as db:
        user = User(
            username=f"dmrg-user-{uuid4().hex}",
            display_name="DMRG User",
            status="active",
        )
        db.add(user)
        db.commit()
        conversation = ConversationService(db).create(
            user,
            title="DMRG Test",
        )
        return user.id, conversation.id


def _create_task(
    factory,
    settings,
    user_id,
    conversation_id,
    *,
    spec=None,
    client_message_id=None,
    content="Run DMRG",
    remote_file_client=None,
):
    with factory() as db:
        user = db.get(User, user_id)
        assert user is not None
        result = DmrgTaskService(
            db,
            settings=settings,
            remote_file_client=remote_file_client,
        ).create_for_conversation(
            user,
            conversation_id,
            spec=spec or DmrgRunSpec(complex_init_eps=0.05),
            content=content,
            client_message_id=(
                client_message_id or f"dmrg-{uuid4()}"
            ),
        )
        return result.task_id, result.approval_id


def _approve(factory, settings, user_id, approval_id):
    with factory() as db:
        user = db.get(User, user_id)
        assert user is not None
        ApprovalService(
            db,
            settings=settings,
        ).decide(
            user,
            approval_id,
            approve=True,
            reason="Reviewed",
        )


def _client(tmp_path, transport, *, suffix="local"):
    return RemoteFileClient(
        transport,
        remote_root=REMOTE_ROOT,
        local_root=tmp_path / suffix,
    )


def _execution_service(
    factory,
    settings,
    *,
    slurm_client,
    remote_file_client,
    clock,
    mode=HpcExecutionMode.SUBMIT,
):
    return HpcExecutionService(
        factory,
        settings,
        slurm_client=slurm_client,
        remote_file_client=remote_file_client,
        clock=clock,
        owner_id=f"runtime-{uuid4().hex}",
        mode=mode,
    )


def _accounting(job_id: str, name: str) -> SlurmAccounting:
    return SlurmAccounting(
        job_id=job_id,
        job_name=name,
        raw_state="COMPLETED",
        state="COMPLETED",
        exit_code_raw="0:0",
        exit_status=0,
        signal=0,
        elapsed="00:01:00",
        alloc_cpus=2,
        req_mem="8G",
        partition="256G56c",
        node_list="c077",
        start="2026-12-24T01:00:00",
        end="2026-12-24T01:01:00",
        work_dir=f"{REMOTE_ROOT}/work/job",
        is_step=False,
        submit_time=datetime(2026, 12, 24, 1, 0, tzinfo=UTC),
    )


def test_dmrg_task_creation_binds_approval_event_and_files(
    dmrg_store,
    tmp_path,
):
    _engine, factory = dmrg_store
    settings = _settings(tmp_path)
    user_id, conversation_id = _seed_subject(factory)
    transport = FakeRemoteFileTransport()
    remote_client = _client(tmp_path, transport)
    spec = DmrgRunSpec(
        complex_init_eps=0.05,
        complex_init_seed=12345,
    )
    client_message_id = f"dmrg-create-{uuid4()}"

    task_id, approval_id = _create_task(
        factory,
        settings,
        user_id,
        conversation_id,
        spec=spec,
        client_message_id=client_message_id,
        remote_file_client=remote_client,
    )
    # Creation is DB-only: approval has not executed staging or network calls.
    assert transport.calls == []
    with factory() as db:
        task = db.get(Task, task_id)
        approval = db.get(Approval, approval_id)
        job = db.scalar(
            select(HpcJob).where(HpcJob.task_id == task_id)
        )
        events = list(
            db.scalars(
                select(TaskEvent)
                .where(TaskEvent.task_id == task_id)
                .order_by(TaskEvent.sequence)
            )
        )
        assert task is not None
        assert approval is not None
        assert job is not None
        assert task.execution_backend == "hpc"
        assert task.task_type == "hpc_dmrg"
        assert task.status == "pending_approval"
        assert job.state == "pending_submit"
        assert job.submission_attempted_at is None
        frozen_event = next(
            item
            for item in events
            if item.event_type == FROZEN_ARTIFACTS_EVENT
        )
        artifacts = DmrgArtifacts.from_frozen_metadata(
            frozen_event.metadata_json
        )
        expected_context = artifacts.approval_context()
        assert approval.request_details["hpc"] == expected_context
        assert frozen_event.metadata_json["artifact_sha256"] == (
            artifacts.artifact_sha256_map()
        )
        assert job.job_name == artifacts.paths.job_name
        assert job.script_path == artifacts.paths.script_path

    _approve(factory, settings, user_id, approval_id)
    assert transport.calls == []

    # Same client id and frozen content replay idempotently.
    replay_task_id, replay_approval_id = _create_task(
        factory,
        settings,
        user_id,
        conversation_id,
        spec=spec,
        client_message_id=client_message_id,
        remote_file_client=remote_client,
    )
    assert replay_task_id == task_id
    assert replay_approval_id == approval_id
    assert db_count(factory, Task) == 1
    assert db_count(factory, Approval) == 1
    assert db_count(factory, HpcJob) == 1

    with pytest.raises(DomainError) as error:
        _create_task(
            factory,
            settings,
            user_id,
            conversation_id,
            spec=DmrgRunSpec(
                complex_init_eps=0.05,
                lx=6,
            ),
            client_message_id=client_message_id,
            remote_file_client=remote_client,
        )
    assert error.value.detail == "idempotency_conflict"
    assert db_count(factory, Task) == 1
    assert transport.calls == []


def db_count(factory, model) -> int:
    with factory() as db:
        return db.scalar(select(func.count()).select_from(model))


def test_rejected_dmrg_approval_never_touches_remote_files(
    dmrg_store,
    tmp_path,
):
    _engine, factory = dmrg_store
    settings = _settings(tmp_path)
    user_id, conversation_id = _seed_subject(factory)
    transport = FakeRemoteFileTransport()
    remote_client = _client(tmp_path, transport)
    task_id, approval_id = _create_task(
        factory,
        settings,
        user_id,
        conversation_id,
        remote_file_client=remote_client,
    )
    with factory() as db:
        user = db.get(User, user_id)
        assert user is not None
        ApprovalService(
            db,
            settings=settings,
        ).decide(
            user,
            approval_id,
            approve=False,
            reason="Rejected",
        )
    with factory() as db:
        task = db.get(Task, task_id)
        job = db.scalar(
            select(HpcJob).where(HpcJob.task_id == task_id)
        )
        assert task is not None and job is not None
        assert task.status == "cancelled"
        assert job.state == "cancelled"
        assert job.submission_attempted_at is None
    assert transport.calls == []


def test_approval_rejects_artifact_or_binary_binding_drift(
    dmrg_store,
    tmp_path,
):
    _engine, factory = dmrg_store
    settings = _settings(tmp_path)
    user_id, conversation_id = _seed_subject(factory)
    transport = FakeRemoteFileTransport()
    remote_client = _client(tmp_path, transport)
    task_id, approval_id = _create_task(
        factory,
        settings,
        user_id,
        conversation_id,
        remote_file_client=remote_client,
    )

    with factory() as db:
        approval = db.get(Approval, approval_id)
        assert approval is not None
        details = dict(approval.request_details)
        hpc_details = dict(details["hpc"])
        hashes = dict(hpc_details["artifact_sha256"])
        hashes["spec.json"] = "0" * 64
        hpc_details["artifact_sha256"] = hashes
        details["hpc"] = hpc_details
        approval.request_details = details
        db.commit()
        user = db.get(User, user_id)
        assert user is not None
        with pytest.raises(DomainError) as error:
            ApprovalService(
                db,
                settings=settings,
            ).decide(
                user,
                approval_id,
                approve=True,
                reason="Reviewed",
            )
        assert error.value.detail == "hpc_dmrg_approval_mismatch"

    with factory() as db:
        user = db.get(User, user_id)
        assert user is not None
        conversation_2 = ConversationService(db).create(
            user,
            title="DMRG Config Drift",
        )
        conversation_2_id = conversation_2.id
    task_id_2, approval_id_2 = _create_task(
        factory,
        settings,
        user_id,
        conversation_2_id,
        remote_file_client=remote_client,
    )
    changed_settings = _settings(
        tmp_path,
        binary_sha256="1" * 64,
    )
    with factory() as db:
        user = db.get(User, user_id)
        assert user is not None
        with pytest.raises(DomainError) as error:
            ApprovalService(
                db,
                settings=changed_settings,
            ).decide(
                user,
                approval_id_2,
                approve=True,
                reason="Reviewed",
            )
        assert error.value.detail == "hpc_dmrg_configuration_changed"
    assert task_id != task_id_2
    assert transport.calls == []


@pytest.mark.parametrize(
    "mode",
    [HpcExecutionMode.STAGING_ONLY, HpcExecutionMode.SUBMIT],
)
def test_unapproved_dmrg_task_is_not_staged(
    dmrg_store,
    tmp_path,
    mode,
):
    _engine, factory = dmrg_store
    settings = _settings(tmp_path)
    user_id, conversation_id = _seed_subject(factory)
    transport = FakeRemoteFileTransport()
    remote_client = _client(tmp_path, transport)
    task_id, _approval_id = _create_task(
        factory,
        settings,
        user_id,
        conversation_id,
        remote_file_client=remote_client,
    )
    current = datetime(2026, 12, 24, 1, 0, tzinfo=UTC)
    service = _execution_service(
        factory,
        settings,
        slurm_client=FakeSlurmClient(),
        remote_file_client=remote_client,
        clock=lambda: current,
        mode=mode,
    )
    assert service._stage_next() is False
    with factory() as db:
        task = db.get(Task, task_id)
        job = db.scalar(
            select(HpcJob).where(HpcJob.task_id == task_id)
        )
        assert task is not None and job is not None
        assert task.status == "pending_approval"
        assert job.state == "pending_submit"
        assert job.submission_attempted_at is None
    assert transport.calls == []


def test_staging_then_submission_persists_attempt_time_before_sbatch(
    dmrg_store,
    tmp_path,
):
    _engine, factory = dmrg_store
    settings = _settings(tmp_path)
    user_id, conversation_id = _seed_subject(factory)
    transport = FakeRemoteFileTransport()
    remote_client = _client(tmp_path, transport)
    task_id, approval_id = _create_task(
        factory,
        settings,
        user_id,
        conversation_id,
        remote_file_client=remote_client,
    )
    _approve(factory, settings, user_id, approval_id)

    current = [
        datetime(2026, 12, 24, 1, 0, tzinfo=UTC)
    ]
    observed_at_submit = {}

    class InspectingSlurmClient(FakeSlurmClient):
        def submit(self, script_path, **metadata):
            with factory() as db:
                job = db.scalar(
                    select(HpcJob).where(HpcJob.task_id == task_id)
                )
                assert job is not None
                observed_at_submit["state"] = job.state
                observed_at_submit["attempted_at"] = (
                    job.submission_attempted_at
                )
            return super().submit(script_path, **metadata)

    slurm = InspectingSlurmClient()
    service = _execution_service(
        factory,
        settings,
        slurm_client=slurm,
        remote_file_client=remote_client,
        clock=lambda: current[0],
    )

    assert service._stage_next() is True
    assert slurm.submit_calls == []
    with factory() as db:
        task = db.get(Task, task_id)
        job = db.scalar(
            select(HpcJob).where(HpcJob.task_id == task_id)
        )
        events = list(
            db.scalars(
                select(TaskEvent)
                .where(TaskEvent.task_id == task_id)
                .order_by(TaskEvent.sequence)
            )
        )
        frozen = next(
            item
            for item in events
            if item.event_type == FROZEN_ARTIFACTS_EVENT
        )
        artifacts = DmrgArtifacts.from_frozen_metadata(
            frozen.metadata_json
        )
        assert task is not None and job is not None
        assert task.status == "queued"
        assert job.state == "pending_submit"
        assert job.claim_owner is None
        assert job.submission_attempted_at is None
        assert "hpc.staging_started" in {
            item.event_type for item in events
        }
        assert "hpc.files_staged" in {
            item.event_type for item in events
        }
        assert transport.files[
            artifacts.paths.params_path
        ] == artifacts.params_bytes
        assert transport.files[
            artifacts.paths.spec_path
        ] == artifacts.spec_bytes
        assert transport.files[
            artifacts.paths.script_path
        ] == artifacts.sbatch_text.encode("utf-8")
        assert remote_client.verify_remote_sha256(
            task_id,
            "inputs/params.json",
        ) == artifacts.params_sha256

    current[0] += timedelta(seconds=10)
    assert service._submit_next() is True
    assert slurm.submit_calls
    assert observed_at_submit == {
        "state": "submitting",
        "attempted_at": current[0],
    }
    with factory() as db:
        task = db.get(Task, task_id)
        job = db.scalar(
            select(HpcJob).where(HpcJob.task_id == task_id)
        )
        assert task is not None and job is not None
        assert task.status == "running"
        assert job.state == "submitted"
        assert job.submission_attempted_at == current[0]
        assert job.slurm_job_id == slurm.submit_job_id


def test_staging_only_uploads_without_submit_and_submit_reuses_files(
    dmrg_store,
    tmp_path,
):
    _engine, factory = dmrg_store
    settings = _settings(tmp_path)
    user_id, conversation_id = _seed_subject(factory)
    transport = FakeRemoteFileTransport()
    remote_client = _client(tmp_path, transport)
    task_id, approval_id = _create_task(
        factory,
        settings,
        user_id,
        conversation_id,
        remote_file_client=remote_client,
    )
    _approve(factory, settings, user_id, approval_id)
    current = datetime(2026, 12, 24, 1, 0, tzinfo=UTC)
    slurm = FakeSlurmClient()
    staging = _execution_service(
        factory,
        settings,
        slurm_client=slurm,
        remote_file_client=remote_client,
        clock=lambda: current,
        mode=HpcExecutionMode.STAGING_ONLY,
    )

    assert staging.run_once() is True
    assert slurm.submit_calls == []
    assert slurm.squeue_job_calls == []
    assert slurm.sacct_calls == []
    assert slurm.cancel_calls == []
    with factory() as db:
        task = db.get(Task, task_id)
        job = db.scalar(
            select(HpcJob).where(HpcJob.task_id == task_id)
        )
        events = list(
            db.scalars(
                select(TaskEvent)
                .where(TaskEvent.task_id == task_id)
                .order_by(TaskEvent.sequence)
            )
        )
        frozen = next(
            event
            for event in events
            if event.event_type == FROZEN_ARTIFACTS_EVENT
        )
        staged_events = [
            event
            for event in events
            if event.event_type == "hpc.files_staged"
        ]
        artifacts = DmrgArtifacts.from_frozen_metadata(
            frozen.metadata_json
        )
        assert task is not None and job is not None
        assert task.status == "queued"
        assert job.state == "pending_submit"
        assert job.claim_owner is None
        assert job.submission_attempted_at is None
        assert len(staged_events) == 1
        assert staged_events[0].metadata_json["artifact_sha256"] == (
            artifacts.artifact_sha256_map()
        )
        assert transport.files[artifacts.paths.params_path] == (
            artifacts.params_bytes
        )
        assert transport.files[artifacts.paths.spec_path] == (
            artifacts.spec_bytes
        )
        assert transport.files[artifacts.paths.script_path] == (
            artifacts.sbatch_text.encode("utf-8")
        )
        expected_hashes = artifacts.artifact_sha256_map()
        assert remote_client.verify_remote_sha256(
            task_id,
            "inputs/params.json",
        ) == expected_hashes["params.json"]
        assert remote_client.verify_remote_sha256(
            task_id,
            "inputs/spec.json",
        ) == expected_hashes["spec.json"]
        assert remote_client.verify_remote_sha256(
            task_id,
            "run.sbatch",
        ) == expected_hashes["run.sbatch"]

    calls_after_staging = len(transport.calls)
    restarted_staging = _execution_service(
        factory,
        settings,
        slurm_client=slurm,
        remote_file_client=remote_client,
        clock=lambda: current,
        mode=HpcExecutionMode.STAGING_ONLY,
    )
    assert restarted_staging.run_once() is False
    assert len(transport.calls) == calls_after_staging
    assert slurm.submit_calls == []

    submit = _execution_service(
        factory,
        settings,
        slurm_client=slurm,
        remote_file_client=remote_client,
        clock=lambda: current,
        mode=HpcExecutionMode.SUBMIT,
    )
    assert submit.run_once() is True
    assert len(slurm.submit_calls) == 1
    submit.run_once()
    assert len(slurm.submit_calls) == 1
    with factory() as db:
        task = db.get(Task, task_id)
        job = db.scalar(
            select(HpcJob).where(HpcJob.task_id == task_id)
        )
        assert task is not None and job is not None
        assert task.status == "running"
        assert job.state == "submitted"
        assert job.slurm_job_id == slurm.submit_job_id
        assert job.submission_attempted_at == current


@pytest.mark.parametrize(
    ("relative_path", "path_attribute"),
    [
        ("params.json", "params_path"),
        ("spec.json", "spec_path"),
        ("run.sbatch", "script_path"),
    ],
)
def test_submit_rejects_changed_remote_staged_file(
    dmrg_store,
    tmp_path,
    relative_path,
    path_attribute,
):
    _engine, factory = dmrg_store
    settings = _settings(tmp_path)
    user_id, conversation_id = _seed_subject(factory)
    transport = FakeRemoteFileTransport()
    remote_client = _client(tmp_path, transport)
    task_id, approval_id = _create_task(
        factory,
        settings,
        user_id,
        conversation_id,
        remote_file_client=remote_client,
    )
    _approve(factory, settings, user_id, approval_id)
    current = datetime(2026, 12, 24, 1, 0, tzinfo=UTC)
    slurm = FakeSlurmClient()
    staging = _execution_service(
        factory,
        settings,
        slurm_client=slurm,
        remote_file_client=remote_client,
        clock=lambda: current,
        mode=HpcExecutionMode.STAGING_ONLY,
    )
    assert staging.run_once() is True
    paths = build_dmrg_run_paths(REMOTE_ROOT, task_id)
    remote_path = getattr(paths, path_attribute)
    original = transport.files[remote_path]
    transport.files[remote_path] = original[:-1] + b"X"

    submit = _execution_service(
        factory,
        settings,
        slurm_client=slurm,
        remote_file_client=remote_client,
        clock=lambda: current,
        mode=HpcExecutionMode.SUBMIT,
    )
    assert submit.run_once() is True
    assert slurm.submit_calls == []
    with factory() as db:
        task = db.get(Task, task_id)
        job = db.scalar(
            select(HpcJob).where(HpcJob.task_id == task_id)
        )
        assert task is not None and job is not None
        assert task.status == "failed"
        assert job.state == "failed"
        assert job.state != "submission_unknown"
        assert job.submission_attempted_at is None
        assert job.last_error == "remote_sha256_mismatch"


def test_submit_rejects_missing_remote_staged_file(
    dmrg_store,
    tmp_path,
):
    _engine, factory = dmrg_store
    settings = _settings(tmp_path)
    user_id, conversation_id = _seed_subject(factory)
    transport = FakeRemoteFileTransport()
    remote_client = _client(tmp_path, transport)
    task_id, approval_id = _create_task(
        factory,
        settings,
        user_id,
        conversation_id,
        remote_file_client=remote_client,
    )
    _approve(factory, settings, user_id, approval_id)
    current = datetime(2026, 12, 24, 1, 0, tzinfo=UTC)
    slurm = FakeSlurmClient()
    staging = _execution_service(
        factory,
        settings,
        slurm_client=slurm,
        remote_file_client=remote_client,
        clock=lambda: current,
        mode=HpcExecutionMode.STAGING_ONLY,
    )
    assert staging.run_once() is True
    paths = build_dmrg_run_paths(REMOTE_ROOT, task_id)
    del transport.files[paths.spec_path]

    submit = _execution_service(
        factory,
        settings,
        slurm_client=slurm,
        remote_file_client=remote_client,
        clock=lambda: current,
        mode=HpcExecutionMode.SUBMIT,
    )
    assert submit.run_once() is True
    assert slurm.submit_calls == []
    with factory() as db:
        task = db.get(Task, task_id)
        job = db.scalar(
            select(HpcJob).where(HpcJob.task_id == task_id)
        )
        assert task is not None and job is not None
        assert task.status == "failed"
        assert job.state == "failed"
        assert job.state != "submission_unknown"
        assert job.submission_attempted_at is None
        assert job.last_error == "remote_file_not_found"


def test_submit_remote_sha256_retries_after_backoff_on_ssh_failure(
    dmrg_store,
    tmp_path,
    monkeypatch,
):
    _engine, factory = dmrg_store
    settings = _settings(tmp_path)
    user_id, conversation_id = _seed_subject(factory)
    transport = FakeRemoteFileTransport()
    remote_client = _client(tmp_path, transport)
    task_id, approval_id = _create_task(
        factory,
        settings,
        user_id,
        conversation_id,
        remote_file_client=remote_client,
    )
    _approve(factory, settings, user_id, approval_id)
    current = [
        datetime(2026, 12, 24, 1, 0, tzinfo=UTC)
    ]
    slurm = FakeSlurmClient()
    staging = _execution_service(
        factory,
        settings,
        slurm_client=slurm,
        remote_file_client=remote_client,
        clock=lambda: current[0],
        mode=HpcExecutionMode.STAGING_ONLY,
    )
    assert staging.run_once() is True
    submit = _execution_service(
        factory,
        settings,
        slurm_client=slurm,
        remote_file_client=remote_client,
        clock=lambda: current[0],
        mode=HpcExecutionMode.SUBMIT,
    )
    original_run_command = transport.run_command

    def fail_stat(program, args=(), *, timeout=None):
        if program in {"stat", "sha256sum"}:
            raise SshTransportError("ssh_timeout")
        return original_run_command(
            program,
            args,
            timeout=timeout,
        )

    with monkeypatch.context() as patch:
        patch.setattr(transport, "run_command", fail_stat)
        assert submit.run_once() is True
    assert slurm.submit_calls == []
    with factory() as db:
        task = db.get(Task, task_id)
        job = db.scalar(
            select(HpcJob).where(HpcJob.task_id == task_id)
        )
        assert task is not None and job is not None
        assert task.status == "queued"
        assert job.state == "pending_submit"
        assert job.submission_attempted_at is None
        assert job.claim_owner is None
        assert job.last_error == "remote_stat_unavailable"
        assert job.last_polled_at == current[0]

    assert submit.run_once() is False
    assert slurm.submit_calls == []
    current[0] += timedelta(
        seconds=settings.hpc_runtime_backoff_seconds
    )
    assert submit.run_once() is True
    assert len(slurm.submit_calls) == 1
    with factory() as db:
        job = db.scalar(
            select(HpcJob).where(HpcJob.task_id == task_id)
        )
        assert job is not None
        assert job.state == "submitted"
        assert job.submission_attempted_at == current[0]


def test_remote_sha256_verification_precedes_submission_cas(
    dmrg_store,
    tmp_path,
    monkeypatch,
):
    _engine, factory = dmrg_store
    settings = _settings(tmp_path)
    user_id, conversation_id = _seed_subject(factory)
    transport = FakeRemoteFileTransport()
    remote_client = _client(tmp_path, transport)
    task_id, approval_id = _create_task(
        factory,
        settings,
        user_id,
        conversation_id,
        remote_file_client=remote_client,
    )
    _approve(factory, settings, user_id, approval_id)
    current = datetime(2026, 12, 24, 1, 0, tzinfo=UTC)
    slurm = FakeSlurmClient()
    staging = _execution_service(
        factory,
        settings,
        slurm_client=slurm,
        remote_file_client=remote_client,
        clock=lambda: current,
        mode=HpcExecutionMode.STAGING_ONLY,
    )
    assert staging.run_once() is True
    submit = _execution_service(
        factory,
        settings,
        slurm_client=slurm,
        remote_file_client=remote_client,
        clock=lambda: current,
        mode=HpcExecutionMode.SUBMIT,
    )
    original_verify = remote_client.verify_remote_sha256
    verified_paths: list[str] = []

    def verifying(task_id_arg, relative_path):
        with factory() as db:
            job = db.scalar(
                select(HpcJob).where(HpcJob.task_id == task_id)
            )
            assert job is not None
            assert job.state == "pending_submit"
            assert job.submission_attempted_at is None
            assert job.claim_owner == submit.owner_id
        verified_paths.append(relative_path)
        return original_verify(task_id_arg, relative_path)

    monkeypatch.setattr(
        remote_client,
        "verify_remote_sha256",
        verifying,
    )
    assert submit._submit_next() is True
    assert verified_paths == [
        "inputs/params.json",
        "inputs/spec.json",
        "run.sbatch",
    ]
    assert len(slurm.submit_calls) == 1
    with factory() as db:
        job = db.scalar(
            select(HpcJob).where(HpcJob.task_id == task_id)
        )
        assert job is not None
        assert job.state == "submitted"
        assert job.submission_attempted_at == current


@pytest.mark.parametrize(
    ("tamper", "expected_error"),
    [
        ("approval", "hpc_dmrg_approval_mismatch"),
        ("frozen", "hpc_dmrg_artifacts_invalid"),
        ("staged", "hpc_files_staged_mismatch"),
    ],
)
def test_submit_revalidates_frozen_approval_and_staged_binding(
    dmrg_store,
    tmp_path,
    tamper,
    expected_error,
):
    _engine, factory = dmrg_store
    settings = _settings(tmp_path)
    user_id, conversation_id = _seed_subject(factory)
    transport = FakeRemoteFileTransport()
    remote_client = _client(tmp_path, transport)
    task_id, approval_id = _create_task(
        factory,
        settings,
        user_id,
        conversation_id,
        remote_file_client=remote_client,
    )
    _approve(factory, settings, user_id, approval_id)
    current = datetime(2026, 12, 24, 1, 0, tzinfo=UTC)
    slurm = FakeSlurmClient()
    staging = _execution_service(
        factory,
        settings,
        slurm_client=slurm,
        remote_file_client=remote_client,
        clock=lambda: current,
        mode=HpcExecutionMode.STAGING_ONLY,
    )
    assert staging.run_once() is True
    with factory() as db:
        if tamper == "approval":
            approval = db.get(Approval, approval_id)
            assert approval is not None
            details = dict(approval.request_details)
            hpc_details = dict(details["hpc"])
            hashes = dict(hpc_details["artifact_sha256"])
            hashes["spec.json"] = "0" * 64
            hpc_details["artifact_sha256"] = hashes
            details["hpc"] = hpc_details
            approval.request_details = details
        elif tamper == "frozen":
            event = db.scalar(
                select(TaskEvent).where(
                    TaskEvent.task_id == task_id,
                    TaskEvent.event_type
                    == FROZEN_ARTIFACTS_EVENT,
                )
            )
            assert event is not None
            metadata = dict(event.metadata_json)
            run_spec = dict(metadata["run_spec"])
            run_spec["lx"] = 7
            metadata["run_spec"] = run_spec
            event.metadata_json = metadata
        else:
            event = db.scalar(
                select(TaskEvent).where(
                    TaskEvent.task_id == task_id,
                    TaskEvent.event_type == "hpc.files_staged",
                )
            )
            assert event is not None
            metadata = dict(event.metadata_json)
            hashes = dict(metadata["artifact_sha256"])
            hashes["spec.json"] = "0" * 64
            metadata["artifact_sha256"] = hashes
            event.metadata_json = metadata
        db.commit()

    submit = _execution_service(
        factory,
        settings,
        slurm_client=slurm,
        remote_file_client=remote_client,
        clock=lambda: current,
        mode=HpcExecutionMode.SUBMIT,
    )
    assert submit.run_once() is True
    assert slurm.submit_calls == []
    with factory() as db:
        task = db.get(Task, task_id)
        job = db.scalar(
            select(HpcJob).where(HpcJob.task_id == task_id)
        )
        assert task is not None and job is not None
        assert task.status == "failed"
        assert job.state == "failed"
        assert job.submission_attempted_at is None
        assert job.last_error == expected_error


def test_staging_event_and_claim_update_are_atomic(
    dmrg_store,
    tmp_path,
    monkeypatch,
):
    _engine, factory = dmrg_store
    settings = _settings(tmp_path)
    user_id, conversation_id = _seed_subject(factory)
    transport = FakeRemoteFileTransport()
    remote_client = _client(tmp_path, transport)
    task_id, approval_id = _create_task(
        factory,
        settings,
        user_id,
        conversation_id,
        remote_file_client=remote_client,
    )
    _approve(factory, settings, user_id, approval_id)
    current = datetime(2026, 12, 24, 1, 0, tzinfo=UTC)
    slurm = FakeSlurmClient()
    service = _execution_service(
        factory,
        settings,
        slurm_client=slurm,
        remote_file_client=remote_client,
        clock=lambda: current,
        mode=HpcExecutionMode.STAGING_ONLY,
    )
    claim = service._claim_next_staging()
    assert claim is not None
    artifacts = service._prepare_staging_artifacts(claim)
    assert artifacts is not None
    service._ensure_and_upload_staging(claim, artifacts)

    def fail_event(*_args, **_kwargs):
        raise RuntimeError("event insert failed")

    with monkeypatch.context() as patch:
        patch.setattr(
            "backend.hpc.hpc_execution_service.append_event",
            fail_event,
        )
        with pytest.raises(RuntimeError, match="event insert failed"):
            service._complete_staging(claim, artifacts)

    with factory() as db:
        job = db.scalar(
            select(HpcJob).where(HpcJob.task_id == task_id)
        )
        assert job is not None
        assert job.claim_token == claim.claim_token
        assert job.state == "pending_submit"
        assert job.submission_attempted_at is None
        assert db.scalar(
            select(func.count()).select_from(TaskEvent).where(
                TaskEvent.task_id == task_id,
                TaskEvent.event_type == "hpc.files_staged",
            )
        ) == 0

    assert service._complete_staging(claim, artifacts) is True
    assert slurm.submit_calls == []
    with factory() as db:
        job = db.scalar(
            select(HpcJob).where(HpcJob.task_id == task_id)
        )
        assert job is not None
        assert job.claim_owner is None
        assert job.state == "pending_submit"
        assert job.submission_attempted_at is None
        assert db.scalar(
            select(func.count()).select_from(TaskEvent).where(
                TaskEvent.task_id == task_id,
                TaskEvent.event_type == "hpc.files_staged",
            )
        ) == 1


def test_staging_transient_failure_releases_claim_and_recovers(
    dmrg_store,
    tmp_path,
):
    _engine, factory = dmrg_store
    settings = _settings(tmp_path)
    user_id, conversation_id = _seed_subject(factory)
    transport = FakeRemoteFileTransport()
    remote_client = _client(tmp_path, transport)
    task_id, approval_id = _create_task(
        factory,
        settings,
        user_id,
        conversation_id,
        remote_file_client=remote_client,
    )
    _approve(factory, settings, user_id, approval_id)
    current = datetime(2026, 12, 24, 1, 0, tzinfo=UTC)
    slurm = FakeSlurmClient()
    service = _execution_service(
        factory,
        settings,
        slurm_client=slurm,
        remote_file_client=remote_client,
        clock=lambda: current,
    )

    transport.upload_error = SshTransportError("ssh_timeout")
    service._stage_next()
    with factory() as db:
        job = db.scalar(
            select(HpcJob).where(HpcJob.task_id == task_id)
        )
        assert job is not None
        assert job.state == "pending_submit"
        assert job.claim_owner is None
        assert job.submission_attempted_at is None
        assert job.last_error == "remote_scp_upload_failed"
    assert slurm.submit_calls == []

    transport.upload_error = None
    service._stage_next()
    with factory() as db:
        job = db.scalar(
            select(HpcJob).where(HpcJob.task_id == task_id)
        )
        events = list(
            db.scalars(
                select(TaskEvent.event_type).where(
                    TaskEvent.task_id == task_id
                )
            )
        )
        assert job is not None
        assert job.state == "pending_submit"
        assert job.claim_owner is None
        assert job.submission_attempted_at is None
        assert "hpc.files_staged" in events
    assert slurm.submit_calls == []


def test_staging_hash_conflict_fails_without_sbatch(
    dmrg_store,
    tmp_path,
):
    _engine, factory = dmrg_store
    settings = _settings(tmp_path)
    user_id, conversation_id = _seed_subject(factory)
    transport = FakeRemoteFileTransport()
    transport.upload_transform = lambda value: value[:-1] + b"X"
    remote_client = _client(tmp_path, transport)
    task_id, approval_id = _create_task(
        factory,
        settings,
        user_id,
        conversation_id,
        remote_file_client=remote_client,
    )
    _approve(factory, settings, user_id, approval_id)
    current = datetime(2026, 12, 24, 1, 0, tzinfo=UTC)
    slurm = FakeSlurmClient()
    service = _execution_service(
        factory,
        settings,
        slurm_client=slurm,
        remote_file_client=remote_client,
        clock=lambda: current,
    )

    service._stage_next()
    assert slurm.submit_calls == []
    with factory() as db:
        task = db.get(Task, task_id)
        job = db.scalar(
            select(HpcJob).where(HpcJob.task_id == task_id)
        )
        events = list(
            db.scalars(
                select(TaskEvent)
                .where(TaskEvent.task_id == task_id)
                .order_by(TaskEvent.sequence)
            )
        )
        assistant = db.scalar(
            select(ConversationMessage).where(
                ConversationMessage.task_id == task_id,
                ConversationMessage.role == "assistant",
            )
        )
        assert task is not None and job is not None
        assert task.status == "failed"
        assert job.state == "failed"
        assert job.submission_attempted_at is None
        assert job.last_error == "remote_sha256_mismatch"
        assert job.state != "submission_unknown"
        assert "hpc.files_staged" not in {
            item.event_type for item in events
        }
        assert any(
            item.event_type == "hpc.staging_failed"
            for item in events
        )
        assert assistant is not None
        assert assistant.status == "failed"


def test_expired_staging_lease_recovers_without_submission(
    dmrg_store,
    tmp_path,
):
    _engine, factory = dmrg_store
    settings = _settings(tmp_path)
    user_id, conversation_id = _seed_subject(factory)
    transport = FakeRemoteFileTransport()
    remote_client = _client(tmp_path, transport)
    task_id, approval_id = _create_task(
        factory,
        settings,
        user_id,
        conversation_id,
        remote_file_client=remote_client,
    )
    _approve(factory, settings, user_id, approval_id)
    current = [
        datetime(2026, 12, 24, 1, 0, tzinfo=UTC)
    ]
    first = _execution_service(
        factory,
        settings,
        slurm_client=FakeSlurmClient(),
        remote_file_client=remote_client,
        clock=lambda: current[0],
    )
    claim = first._claim_next_staging()
    assert claim is not None
    with factory() as db:
        job = db.scalar(
            select(HpcJob).where(HpcJob.task_id == task_id)
        )
        assert job is not None
        assert job.state == "pending_submit"
        assert job.claim_token is not None
        assert job.submission_attempted_at is None
    assert transport.calls == []

    current[0] += timedelta(seconds=6)
    slurm = FakeSlurmClient()
    second = _execution_service(
        factory,
        settings,
        slurm_client=slurm,
        remote_file_client=remote_client,
        clock=lambda: current[0],
    )
    assert second._recover_expired_staging() is True
    with factory() as db:
        job = db.scalar(
            select(HpcJob).where(HpcJob.task_id == task_id)
        )
        assert job is not None
        assert job.state == "pending_submit"
        assert job.claim_token is None
        assert job.submission_attempted_at is None
        assert job.last_error == "staging_lease_expired"
    assert slurm.submit_calls == []

    assert second._stage_next() is True
    with factory() as db:
        job = db.scalar(
            select(HpcJob).where(HpcJob.task_id == task_id)
        )
        assert job is not None
        assert job.submission_attempted_at is None
    assert slurm.submit_calls == []


def test_submission_unknown_preserves_attempt_time_and_never_resubmits(
    dmrg_store,
    tmp_path,
):
    _engine, factory = dmrg_store
    settings = _settings(tmp_path)
    user_id, conversation_id = _seed_subject(factory)
    transport = FakeRemoteFileTransport()
    remote_client = _client(tmp_path, transport)
    task_id, approval_id = _create_task(
        factory,
        settings,
        user_id,
        conversation_id,
        remote_file_client=remote_client,
    )
    _approve(factory, settings, user_id, approval_id)
    current = datetime(2026, 12, 24, 1, 0, tzinfo=UTC)
    slurm = FakeSlurmClient()
    slurm.submit_error = SlurmClientError(
        "slurm_submit_result_unknown"
    )
    service = _execution_service(
        factory,
        settings,
        slurm_client=slurm,
        remote_file_client=remote_client,
        clock=lambda: current,
    )
    service._stage_next()
    service._submit_next()
    with factory() as db:
        job = db.scalar(
            select(HpcJob).where(HpcJob.task_id == task_id)
        )
        assert job is not None
        assert job.state == "submission_unknown"
        assert job.submission_attempted_at == current
    assert len(slurm.submit_calls) == 1

    service.run_once()
    with factory() as db:
        job = db.scalar(
            select(HpcJob).where(HpcJob.task_id == task_id)
        )
        task = db.get(Task, task_id)
        assert job is not None and task is not None
        assert task.status == "queued"
        assert job.state == "submission_unknown"
        assert job.submission_attempted_at == current
    assert len(slurm.submit_calls) == 1
    assert slurm.cancel_calls == []

    with factory() as db:
        user = db.get(User, user_id)
        assert user is not None
        TaskService(db, settings).cancel(user, task_id)
    service.run_once()
    with factory() as db:
        job = db.scalar(
            select(HpcJob).where(HpcJob.task_id == task_id)
        )
        assert job is not None
        assert job.state == "submission_unknown"
        assert job.submission_attempted_at == current
    assert len(slurm.submit_calls) == 1
    assert slurm.cancel_calls == []


def test_expired_submitting_lease_keeps_attempt_time_when_unknown(
    dmrg_store,
    tmp_path,
):
    _engine, factory = dmrg_store
    settings = _settings(tmp_path)
    user_id, conversation_id = _seed_subject(factory)
    transport = FakeRemoteFileTransport()
    remote_client = _client(tmp_path, transport)
    task_id, approval_id = _create_task(
        factory,
        settings,
        user_id,
        conversation_id,
        remote_file_client=remote_client,
    )
    _approve(factory, settings, user_id, approval_id)
    current = [
        datetime(2026, 12, 24, 1, 0, tzinfo=UTC)
    ]
    first = _execution_service(
        factory,
        settings,
        slurm_client=FakeSlurmClient(),
        remote_file_client=remote_client,
        clock=lambda: current[0],
    )
    first._stage_next()
    claim = first._claim_next_submission()
    assert claim is not None
    assert first._promote_submission_claim(claim) is True
    attempted_at = current[0]
    with factory() as db:
        job = db.scalar(
            select(HpcJob).where(HpcJob.task_id == task_id)
        )
        assert job is not None
        assert job.state == "submitting"
        assert job.submission_attempted_at == attempted_at

    current[0] += timedelta(
        seconds=settings.hpc_command_timeout_seconds + 6
    )
    second = _execution_service(
        factory,
        settings,
        slurm_client=FakeSlurmClient(),
        remote_file_client=remote_client,
        clock=lambda: current[0],
    )
    assert second._recover_expired_submissions() is True
    with factory() as db:
        job = db.scalar(
            select(HpcJob).where(HpcJob.task_id == task_id)
        )
        assert job is not None
        assert job.state == "submission_unknown"
        assert job.submission_attempted_at == attempted_at
        assert job.claim_owner is None


def test_single_staging_claim_and_single_submit_claim(
    dmrg_store,
    tmp_path,
):
    _engine, factory = dmrg_store
    settings = _settings(tmp_path)
    user_id, conversation_id = _seed_subject(factory)
    transport = FakeRemoteFileTransport()
    remote_client = _client(tmp_path, transport)
    task_id, approval_id = _create_task(
        factory,
        settings,
        user_id,
        conversation_id,
        remote_file_client=remote_client,
    )
    _approve(factory, settings, user_id, approval_id)
    current = datetime(2026, 12, 24, 1, 0, tzinfo=UTC)
    first = _execution_service(
        factory,
        settings,
        slurm_client=FakeSlurmClient(),
        remote_file_client=remote_client,
        clock=lambda: current,
    )
    second = _execution_service(
        factory,
        settings,
        slurm_client=FakeSlurmClient(),
        remote_file_client=remote_client,
        clock=lambda: current,
    )

    claim = first._claim_next_staging()
    assert claim is not None
    assert second._claim_next_staging() is None
    with factory() as db:
        count = db.scalar(
            select(func.count()).select_from(TaskEvent).where(
                TaskEvent.task_id == task_id,
                TaskEvent.event_type == "hpc.staging_started",
            )
        )
        assert count == 1
    artifacts = first._prepare_staging_artifacts(claim)
    assert artifacts is not None
    first._ensure_and_upload_staging(claim, artifacts)
    assert first._complete_staging(claim, artifacts) is True

    submit_claim = first._claim_next_submission()
    assert submit_claim is not None
    assert second._claim_next_submission() is None
    with factory() as db:
        job = db.scalar(
            select(HpcJob).where(HpcJob.task_id == task_id)
        )
        assert job is not None
        assert job.state == "pending_submit"
        assert job.submission_attempted_at is None
        assert job.claim_owner == first.owner_id
        assert job.claim_token == submit_claim.claim_token
    assert first._promote_submission_claim(submit_claim) is True
    assert second._promote_submission_claim(submit_claim) is False
    with factory() as db:
        job = db.scalar(
            select(HpcJob).where(HpcJob.task_id == task_id)
        )
        assert job is not None
        assert job.state == "submitting"
        assert job.submission_attempted_at == current
        assert job.claim_token == submit_claim.claim_token


def test_configuration_change_after_approval_fails_staging_before_remote_write(
    dmrg_store,
    tmp_path,
):
    _engine, factory = dmrg_store
    settings = _settings(tmp_path)
    user_id, conversation_id = _seed_subject(factory)
    transport = FakeRemoteFileTransport()
    remote_client = _client(tmp_path, transport)
    task_id, approval_id = _create_task(
        factory,
        settings,
        user_id,
        conversation_id,
        remote_file_client=remote_client,
    )
    _approve(factory, settings, user_id, approval_id)
    changed_settings = _settings(
        tmp_path,
        binary_sha256="2" * 64,
    )
    slurm = FakeSlurmClient()
    service = _execution_service(
        factory,
        changed_settings,
        slurm_client=slurm,
        remote_file_client=remote_client,
        clock=lambda: datetime(2026, 12, 24, 1, 0, tzinfo=UTC),
    )

    service._stage_next()
    assert transport.calls == []
    assert slurm.submit_calls == []
    with factory() as db:
        task = db.get(Task, task_id)
        job = db.scalar(
            select(HpcJob).where(HpcJob.task_id == task_id)
        )
        assert task is not None and job is not None
        assert task.status == "failed"
        assert job.state == "failed"
        assert job.submission_attempted_at is None
        assert job.last_error == "hpc_dmrg_configuration_changed"


def test_artifact_download_requires_owner_and_uses_stable_ids(
    dmrg_store,
    tmp_path,
):
    _engine, factory = dmrg_store
    settings = _settings(tmp_path)
    user_id, conversation_id = _seed_subject(factory)
    other_user_id, _other_conversation_id = _seed_subject(factory)
    transport = FakeRemoteFileTransport()
    remote_client = _client(tmp_path, transport)
    task_id, approval_id = _create_task(
        factory,
        settings,
        user_id,
        conversation_id,
        remote_file_client=remote_client,
    )
    _approve(factory, settings, user_id, approval_id)
    current = datetime(2026, 12, 24, 1, 0, tzinfo=UTC)
    service = _execution_service(
        factory,
        settings,
        slurm_client=FakeSlurmClient(),
        remote_file_client=remote_client,
        clock=lambda: current,
    )
    service._stage_next()
    paths = build_dmrg_run_paths(REMOTE_ROOT, task_id)
    transport.add_file(paths.stdout_path, b"hpc-log-tail\n")

    with factory() as db:
        user = db.get(User, user_id)
        other_user = db.get(User, other_user_id)
        assert user is not None and other_user is not None
        manager = DmrgTaskService(
            db,
            settings=settings,
            remote_file_client=remote_client,
        )
        manifest = manager.build_artifact_manifest(
            user,
            task_id,
        )
        artifact = next(
            item
            for item in manifest.artifacts
            if item.relative_path == "inputs/params.json"
        )
        with pytest.raises(DomainError) as error:
            manager.build_artifact_manifest(other_user, task_id)
        assert error.value.status_code == 404
        with pytest.raises(DomainError) as error:
            manager.read_log_tail(other_user, task_id, "stdout")
        assert error.value.status_code == 404
        with pytest.raises(DomainError) as error:
            manager.download_artifact(
                other_user,
                task_id,
                artifact.artifact_id,
            )
        assert error.value.status_code == 404

        tail = manager.read_log_tail(
            user,
            task_id,
            "stdout",
            max_bytes=32,
        )
        assert tail.text == "hpc-log-tail\n"
        assert tail.relative_path == "logs/stdout.log"

        downloaded = manager.download_artifact(
            user,
            task_id,
            artifact.artifact_id,
            download_id=uuid4(),
        )
        assert Path(downloaded.local_path).is_file()

        restarted_client = RemoteFileClient(
            transport,
            remote_root=REMOTE_ROOT,
            local_root=tmp_path / "restarted",
        )
        restarted = DmrgTaskService(
            db,
            settings=settings,
            remote_file_client=restarted_client,
        )
        second = restarted.download_artifact(
            user,
            task_id,
            artifact.artifact_id,
            download_id=uuid4(),
        )
        assert Path(second.local_path).read_bytes() == (
            Path(downloaded.local_path).read_bytes()
        )
        with pytest.raises(RemoteFileError) as error:
            manager.download_artifact(
                user,
                task_id,
                f"art-{uuid4().hex}",
            )
        assert error.value.code == "remote_artifact_unknown"


def test_dmrg_terminal_projection_and_outbox_use_existing_chain(
    dmrg_store,
    tmp_path,
):
    _engine, factory = dmrg_store
    settings = _settings(tmp_path)
    user_id, conversation_id = _seed_subject(factory)
    transport = FakeRemoteFileTransport()
    remote_client = _client(tmp_path, transport)
    task_id, approval_id = _create_task(
        factory,
        settings,
        user_id,
        conversation_id,
        remote_file_client=remote_client,
    )
    _approve(factory, settings, user_id, approval_id)
    current = datetime(2026, 12, 24, 1, 0, tzinfo=UTC)
    slurm = FakeSlurmClient()
    service = _execution_service(
        factory,
        settings,
        slurm_client=slurm,
        remote_file_client=remote_client,
        clock=lambda: current,
    )
    service._stage_next()
    service._submit_next()
    slurm.accounting_by_id["123456"] = [
        _accounting("123456", f"ra-{task_id.hex[:24]}")
    ]
    service.run_once()

    with factory() as db:
        task = db.get(Task, task_id)
        job = db.scalar(
            select(HpcJob).where(HpcJob.task_id == task_id)
        )
        assistant = db.scalar(
            select(ConversationMessage).where(
                ConversationMessage.task_id == task_id,
                ConversationMessage.role == "assistant",
            )
        )
        connector = ChannelConnector(
            channel_type="wecom",
            enabled=True,
            bot_id=f"dmrg-bot-{uuid4()}",
            secret_target=f"RemoteAgent/Channels/WeCom/{uuid4()}",
        )
        db.add(connector)
        db.flush()
        identity = ChannelIdentity(
            connector_id=connector.id,
            platform_user_id=f"dmrg-platform-{uuid4().hex}",
            user_id=user_id,
        )
        db.add(identity)
        db.flush()
        inbound = ChannelInboundMessage(
            connector_id=connector.id,
            identity_id=identity.id,
            platform_message_id=f"dmrg-message-{uuid4()}",
            command_status="completed",
            result_code="conversation_message_created",
        )
        db.add(inbound)
        db.flush()
        db.add(
            ChannelTaskLink(
                task_id=task_id,
                connector_id=connector.id,
                identity_id=identity.id,
                origin_inbound_message_id=inbound.id,
            )
        )
        db.commit()
        assert task is not None and job is not None
        assert assistant is not None
        assert task.status == "succeeded"
        assert job.state == "succeeded"
        assert assistant.status == "completed"
        connector_id = connector.id

    scan = ChannelTaskEventScanner(
        factory,
        connector_id,
    ).scan_once()
    assert scan.created_count == 2
    with factory() as db:
        notices = list(
            db.scalars(
                select(ChannelOutboxMessage).order_by(
                    ChannelOutboxMessage.created_at
                )
            )
        )
        assert {item.message_kind for item in notices} == {
            "task_started",
            "task_succeeded",
        }
        assert all(item.task_id == task_id for item in notices)
