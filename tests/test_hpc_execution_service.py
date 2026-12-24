from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from threading import Event, Lock, Thread
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, event, func, select
from sqlalchemy.orm import sessionmaker

from backend.channels.task_event_scanner import ChannelTaskEventScanner
from backend.hpc.hpc_execution_service import (
    HpcExecutionMode,
    HpcExecutionService,
)
from backend.hpc.hpc_task_service import HpcTaskService
from backend.hpc.slurm_client import (
    SlurmAccounting,
    SlurmClientError,
    SlurmJobDetails,
    SlurmQueueJob,
)
from backend.hpc.ssh_transport import (
    SshCommandResult,
    SshTransportError,
)
from backend.services.approval_service import ApprovalService
from backend.services.conversation_service import ConversationService
from backend.services.task_service import TaskService
from backend.services.task_state_machine import TaskStateMachine
from backend.settings import Settings
from backend.storage.models import (
    Base,
    ChannelConnector,
    ChannelIdentity,
    ChannelInboundMessage,
    ChannelOutboxMessage,
    ChannelTaskLink,
    ConversationMessage,
    HpcJob,
    HpcJobSpec,
    Task,
    TaskEvent,
    User,
)
from backend.storage.models.base import utc_now


REMOTE_ROOT = "/share/home/zhangkun/RemoteAgent"


def _settings(tmp_path):
    return Settings(
        _env_file=None,
        app_env="test",
        worker_adapter="mock",
        conversation_workspace_root=str(tmp_path / "workspaces"),
        hpc_remote_root=REMOTE_ROOT,
        hpc_runtime_mode="disabled",
        hpc_poll_interval_seconds=0.01,
        hpc_runtime_backoff_seconds=0.01,
        hpc_lease_seconds=5,
    )


def _spec(suffix: str = "job") -> HpcJobSpec:
    directory = f"{REMOTE_ROOT}/runs/{suffix}"
    return HpcJobSpec(
        remote_workdir=directory,
        script_path=f"{directory}/run.sbatch",
        stdout_path=f"{directory}/stdout.log",
        stderr_path=f"{directory}/stderr.log",
    )


def _queue_job(
    job_id: str,
    *,
    name: str,
    state: str = "RUNNING",
) -> SlurmQueueJob:
    return SlurmQueueJob(
        job_id=job_id,
        raw_state=state,
        state=state,
        name=name,
        node_list="c077" if state == "RUNNING" else "",
        elapsed="00:01:00" if state == "RUNNING" else "00:00:00",
    )


def _accounting(
    job_id: str,
    *,
    name: str,
    state: str = "COMPLETED",
    exit_status: int | None = 0,
    signal: int | None = 0,
    partition: str = "256G56c",
    work_dir: str | None = None,
    submit_time: datetime | None = None,
    is_step: bool = False,
    job_id_raw: str | None = None,
    include_submit_time: bool = True,
) -> SlurmAccounting:
    raw_state = "TIMEOUT" if state == "TIMED_OUT" else state
    return SlurmAccounting(
        job_id=job_id,
        job_name=name,
        raw_state=raw_state,
        state=state,
        exit_code_raw=f"{exit_status}:{signal}",
        exit_status=exit_status,
        signal=signal,
        elapsed="00:02:00",
        alloc_cpus=2,
        req_mem="1G",
        partition=partition,
        node_list="c077",
        start="2026-12-24T00:00:00",
        end="2026-12-24T00:02:00",
        work_dir=work_dir or f"{REMOTE_ROOT}/runs/job",
        is_step=is_step,
        job_id_raw=job_id_raw or job_id,
        submit_time=(
            (submit_time or utc_now())
            if include_submit_time
            else None
        ),
    )


def _details(
    job_id: str,
    *,
    name: str,
    spec: HpcJobSpec,
    state: str = "RUNNING",
    partition: str = "256G56c",
    submit_time: datetime | None = None,
) -> SlurmJobDetails:
    return SlurmJobDetails(
        job_id=job_id,
        job_name=name,
        work_dir=spec.remote_workdir,
        command=spec.script_path,
        stdout_path=spec.stdout_path,
        stderr_path=spec.stderr_path,
        raw_state=state,
        partition=partition,
        submit_time=submit_time or utc_now(),
    )


def _recovery_rows(
    seed,
    job_id: str,
    submit_time: datetime | None,
):
    base = _accounting(
        job_id,
        name=seed["job_name"],
        state="RUNNING",
        work_dir=seed["spec"].remote_workdir,
        submit_time=submit_time,
        include_submit_time=submit_time is not None,
    )
    batch = replace(
        _accounting(
            f"{job_id}.batch",
            name="batch",
            state="RUNNING",
            job_id_raw=f"{job_id}.batch",
            is_step=True,
        ),
        partition="",
        work_dir="",
    )
    step = replace(
        _accounting(
            f"{job_id}.0",
            name="dmrg",
            state="RUNNING",
            job_id_raw=f"{job_id}.0",
            is_step=True,
        ),
        partition="",
        work_dir="",
    )
    return [base, batch, step]


class FakeSlurmClient:
    def __init__(self, *, submit_job_id: str = "123456"):
        self.submit_job_id = submit_job_id
        self.submit_error: BaseException | None = None
        self.submit_calls: list[dict] = []
        self.squeue_return: list[SlurmQueueJob] = []
        self.squeue_error: BaseException | None = None
        self.squeue_by_id: dict[str, SlurmQueueJob] = {}
        self.squeue_job_errors: dict[str, BaseException] = {}
        self.squeue_job_calls: list[str] = []
        self.accounting_by_id: dict[str, list[SlurmAccounting]] = {}
        self.sacct_calls: list[str] = []
        self.sacct_by_name_rows: dict[str, list[SlurmAccounting]] = {}
        self.sacct_by_name_errors: dict[str, BaseException] = {}
        self.sacct_by_name_calls: list[tuple[str, int]] = []
        self.details_by_id: dict[str, SlurmJobDetails] = {}
        self.inspect_calls: list[str] = []
        self.cancel_calls: list[str] = []
        self.cancel_error: BaseException | None = None
        self._lock = Lock()

    def submit(self, script_path, **metadata):
        with self._lock:
            self.submit_calls.append(
                {"script_path": script_path, **metadata}
            )
        if self.submit_error is not None:
            raise self.submit_error
        return self.submit_job_id

    def squeue(self):
        if self.squeue_error is not None:
            raise self.squeue_error
        return list(self.squeue_return)

    def squeue_job(self, job_id):
        self.squeue_job_calls.append(job_id)
        error = self.squeue_job_errors.get(job_id)
        if error is not None:
            raise error
        return self.squeue_by_id.get(job_id)

    def sacct(self, job_id):
        self.sacct_calls.append(job_id)
        return list(self.accounting_by_id.get(job_id, []))

    def sacct_by_name(self, job_name, *, lookback_days=90):
        self.sacct_by_name_calls.append((job_name, lookback_days))
        error = self.sacct_by_name_errors.get(job_name)
        if error is not None:
            raise error
        return list(self.sacct_by_name_rows.get(job_name, []))

    def inspect_job(self, job_id):
        self.inspect_calls.append(job_id)
        details = self.details_by_id.get(job_id)
        if details is None:
            raise SlurmClientError("slurm_inspect_output_invalid")
        return details

    def cancel(self, job_id):
        with self._lock:
            self.cancel_calls.append(job_id)
        if self.cancel_error is not None:
            raise self.cancel_error
        return SshCommandResult(
            program="scancel",
            args=(job_id,),
            stdout="",
            stderr="",
            exit_code=0,
        )


@pytest.fixture
def hpc_store(tmp_path):
    engine = create_engine(
        f"sqlite:///{(tmp_path / 'hpc-execution.db').as_posix()}",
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


def _seed_task(
    factory,
    settings,
    *,
    approve: bool = True,
    suffix: str = "job",
):
    spec = _spec(suffix)
    with factory() as db:
        user = User(
            username=f"hpc-user-{uuid4().hex}",
            display_name="HPC User",
            status="active",
        )
        db.add(user)
        db.commit()
        conversation = ConversationService(db).create(
            user,
            title="HPC Execution",
        )
        turn = HpcTaskService(
            db,
            settings=settings,
        ).create_for_conversation(
            user,
            conversation.id,
            content="Run the registered HPC test script",
            client_message_id=f"hpc-{uuid4()}",
            hpc_job_spec=spec,
        )
        if approve:
            ApprovalService(db).decide(
                user,
                turn.approval_id,
                approve=True,
                reason="Reviewed",
            )
        job = db.scalar(
            select(HpcJob).where(HpcJob.task_id == turn.task_id)
        )
        assert job is not None
        return {
            "user_id": user.id,
            "conversation_id": conversation.id,
            "task_id": turn.task_id,
            "assistant_message_id": turn.assistant_message.id,
            "approval_id": turn.approval_id,
            "job_id": job.id,
            "job_name": job.job_name,
            "spec": spec,
        }


def _set_task_running(
    factory,
    seed,
    *,
    slurm_job_id: str = "123456",
):
    with factory() as db:
        job = db.get(HpcJob, seed["job_id"])
        assert job is not None
        job.slurm_job_id = slurm_job_id
        job.state = "submitted"
        job.last_slurm_state = "SUBMITTED"
        job.submitted_at = utc_now()
        db.flush()
        TaskStateMachine(db).transition(
            seed["task_id"],
            "running",
            "task.started",
            metadata={
                "execution_backend": "hpc",
                "job_name": seed["job_name"],
                "slurm_job_id": slurm_job_id,
            },
        )
        db.commit()


def _set_submission_unknown(
    factory,
    seed,
    *,
    submission_attempted_at: datetime | None,
):
    with factory() as db:
        job = db.get(HpcJob, seed["job_id"])
        assert job is not None
        job.state = "submission_unknown"
        job.slurm_job_id = None
        job.last_error = "slurm_submit_result_unknown"
        job.submission_attempted_at = submission_attempted_at
        db.commit()


def _event_types(factory, task_id):
    with factory() as db:
        return [
            item.event_type
            for item in db.scalars(
                select(TaskEvent)
                .where(TaskEvent.task_id == task_id)
                .order_by(TaskEvent.sequence)
            )
        ]


def test_staging_only_blocks_all_slurm_side_effect_entries(
    hpc_store,
    tmp_path,
):
    _engine, factory = hpc_store
    settings = _settings(tmp_path)
    seed = _seed_task(factory, settings)
    fake = FakeSlurmClient()
    service = HpcExecutionService(
        factory,
        settings,
        slurm_client=fake,
        owner_id="staging-only-guards",
        mode=HpcExecutionMode.STAGING_ONLY,
    )
    ref = SimpleNamespace(
        job_id=seed["job_id"],
        task_id=seed["task_id"],
        slurm_job_id="123456",
        job_name=seed["job_name"],
    )

    assert service._recover_expired_submissions() is False
    assert service._claim_next_submission() is None
    assert service._submit_next() is False
    assert service._reconcile_unknown_submissions() is False
    assert service._poll_active_jobs() is False
    assert service._poll_one(ref) is False
    assert service._maybe_scancel(ref) is False
    assert service._claim_scancel(ref) is None
    assert fake.submit_calls == []
    assert fake.squeue_job_calls == []
    assert fake.sacct_calls == []
    assert fake.cancel_calls == []

    with factory() as db:
        task = db.get(Task, seed["task_id"])
        job = db.get(HpcJob, seed["job_id"])
        assert task is not None and job is not None
        assert task.status == "queued"
        assert job.state == "pending_submit"
        assert job.submission_attempted_at is None


def test_execution_service_requires_explicit_execution_mode(
    hpc_store,
    tmp_path,
):
    _engine, factory = hpc_store
    settings = _settings(tmp_path)
    fake = FakeSlurmClient()
    with pytest.raises(TypeError, match="mode"):
        HpcExecutionService(
            factory,
            settings,
            slurm_client=fake,
        )
    with pytest.raises(TypeError, match="HpcExecutionMode"):
        HpcExecutionService(
            factory,
            settings,
            slurm_client=fake,
            mode="submit",
        )


@pytest.mark.parametrize(
    "mutation",
    [
        "claim_token",
        "claim_owner",
        "lease",
        "job_state",
        "attempted_at",
        "task_status",
        "task_backend",
    ],
)
def test_promote_submission_claim_cas_checks_all_guards(
    hpc_store,
    tmp_path,
    mutation,
):
    _engine, factory = hpc_store
    settings = _settings(tmp_path)
    seed = _seed_task(factory, settings)
    current = datetime(2026, 12, 24, 1, 0, tzinfo=UTC)
    fake = FakeSlurmClient()
    service = HpcExecutionService(
        factory,
        settings,
        slurm_client=fake,
        clock=lambda: current,
        mode=HpcExecutionMode.SUBMIT,
    )
    claim = service._claim_next_submission()
    assert claim is not None
    with factory() as db:
        job = db.get(HpcJob, seed["job_id"])
        task = db.get(Task, seed["task_id"])
        assert job is not None and task is not None
        if mutation == "claim_token":
            job.claim_token = uuid4()
        elif mutation == "claim_owner":
            job.claim_owner = "other-owner"
        elif mutation == "lease":
            job.lease_expires_at = current - timedelta(seconds=1)
        elif mutation == "job_state":
            job.state = "cancelled"
        elif mutation == "attempted_at":
            job.submission_attempted_at = current
        elif mutation == "task_status":
            task.status = "cancelled"
        elif mutation == "task_backend":
            task.execution_backend = "local"
        db.commit()

    assert service._promote_submission_claim(claim) is False
    assert service._submit_next() is False
    assert fake.submit_calls == []
    with factory() as db:
        job = db.get(HpcJob, seed["job_id"])
        assert job is not None
        assert job.state != "submitting"


def test_submission_persists_job_id_and_queues_polling_without_retry(
    hpc_store,
    tmp_path,
):
    _engine, factory = hpc_store
    settings = _settings(tmp_path)
    seed = _seed_task(factory, settings)
    fake = FakeSlurmClient()
    fake.squeue_by_id["123456"] = _queue_job(
        "123456",
        name=seed["job_name"],
        state="PENDING",
    )
    service = HpcExecutionService(
        factory,
        settings,
        slurm_client=fake,
        owner_id="runtime-a",
        mode=HpcExecutionMode.SUBMIT,
    )

    service.run_once()
    assert len(fake.submit_calls) == 1
    assert fake.submit_calls[0]["script_path"] == seed["spec"].script_path
    assert fake.submit_calls[0]["job_name"] == seed["job_name"]
    assert fake.submit_calls[0]["remote_workdir"] == seed["spec"].remote_workdir
    assert fake.submit_calls[0]["stdout_path"] == seed["spec"].stdout_path
    assert fake.submit_calls[0]["stderr_path"] == seed["spec"].stderr_path

    with factory() as db:
        task = db.get(Task, seed["task_id"])
        job = db.get(HpcJob, seed["job_id"])
        assert task is not None and job is not None
        assert task.status == "running"
        assert job.slurm_job_id == "123456"
        assert job.state == "pending"
        assert job.submission_attempted_at is not None
        assert job.claim_owner is None
        assert job.claim_token is None
        assert job.lease_expires_at is None

    service.run_once()
    assert len(fake.submit_calls) == 1
    event_types = _event_types(factory, seed["task_id"])
    assert "task.started" in event_types
    assert "hpc.job_submitted" in event_types


def test_submission_transition_rolls_back_job_identity_on_atomic_failure(
    hpc_store,
    tmp_path,
    monkeypatch,
):
    _engine, factory = hpc_store
    settings = _settings(tmp_path)
    seed = _seed_task(factory, settings)
    fake = FakeSlurmClient()
    service = HpcExecutionService(
        factory,
        settings,
        slurm_client=fake,
        owner_id="runtime-atomic",
        mode=HpcExecutionMode.SUBMIT,
    )

    def fail_transition(*_args, **_kwargs):
        raise RuntimeError("injected transition failure")

    monkeypatch.setattr(TaskStateMachine, "transition", fail_transition)
    with pytest.raises(RuntimeError, match="injected"):
        service._submit_next()

    with factory() as db:
        task = db.get(Task, seed["task_id"])
        job = db.get(HpcJob, seed["job_id"])
        assert task is not None and job is not None
        assert task.status == "queued"
        assert job.slurm_job_id is None
        assert job.state == "submitting"
        assert job.submission_attempted_at is not None
        assert job.claim_token is not None
    assert len(fake.submit_calls) == 1

    # The claimed but unresolved submission is not sent a second time.
    assert service.run_once() is False
    assert len(fake.submit_calls) == 1


@pytest.mark.parametrize(
    "error_code",
    ["slurm_script_path_invalid", "slurm_submit_rejected"],
)
def test_explicit_submission_rejection_fails_task_without_retry(
    hpc_store,
    tmp_path,
    error_code,
):
    _engine, factory = hpc_store
    settings = _settings(tmp_path)
    seed = _seed_task(factory, settings)
    fake = FakeSlurmClient()
    fake.submit_error = SlurmClientError(error_code)
    service = HpcExecutionService(
        factory,
        settings,
        slurm_client=fake,
        mode=HpcExecutionMode.SUBMIT,
    )

    assert service.run_once() is True
    with factory() as db:
        task = db.get(Task, seed["task_id"])
        job = db.get(HpcJob, seed["job_id"])
        assistant = db.get(
            ConversationMessage,
            seed["assistant_message_id"],
        )
        assert task is not None and job is not None and assistant is not None
        assert task.status == "failed"
        assert job.state == "failed"
        assert job.slurm_job_id is None
        assert job.last_error == error_code
        assert assistant.status == "failed"

    assert service.run_once() is False
    assert len(fake.submit_calls) == 1


def test_unapproved_hpc_task_cannot_be_submitted_even_if_queued(
    hpc_store,
    tmp_path,
):
    _engine, factory = hpc_store
    settings = _settings(tmp_path)
    seed = _seed_task(factory, settings, approve=False)
    fake = FakeSlurmClient()
    service = HpcExecutionService(
        factory,
        settings,
        slurm_client=fake,
        mode=HpcExecutionMode.SUBMIT,
    )

    assert service.run_once() is False
    assert fake.submit_calls == []
    with factory() as db:
        task = db.get(Task, seed["task_id"])
        job = db.get(HpcJob, seed["job_id"])
        assert task is not None and job is not None
        assert task.status == "pending_approval"
        assert job.state == "pending_submit"
        # Simulate any future caller that tries to skip the normal queue gate.
        task.status = "queued"
        db.commit()

    service.run_once()
    assert fake.submit_calls == []
    with factory() as db:
        task = db.get(Task, seed["task_id"])
        job = db.get(HpcJob, seed["job_id"])
        assert task is not None and job is not None
        assert task.status == "failed"
        assert job.state == "failed"
        assert job.last_error == "approved_owner_approval_missing"


def test_submission_unknown_never_retries_and_requires_verified_identity(
    hpc_store,
    tmp_path,
):
    _engine, factory = hpc_store
    settings = _settings(tmp_path)
    seed = _seed_task(factory, settings)
    fake = FakeSlurmClient()
    fake.submit_error = SlurmClientError(
        "slurm_submit_result_unknown"
    )
    service = HpcExecutionService(
        factory,
        settings,
        slurm_client=fake,
        mode=HpcExecutionMode.SUBMIT,
    )

    assert service.run_once() is True
    with factory() as db:
        task = db.get(Task, seed["task_id"])
        job = db.get(HpcJob, seed["job_id"])
        assert task is not None and job is not None
        assert task.status == "queued"
        assert job.state == "submission_unknown"
        assert job.slurm_job_id is None

    # No candidate is found: keep the durable unknown state and never resubmit.
    assert service.run_once() is False
    assert len(fake.submit_calls) == 1
    with factory() as db:
        job = db.get(HpcJob, seed["job_id"])
        assert job is not None
        assert job.state == "submission_unknown"
        assert job.last_error == "submission_unconfirmed"

    # A name-only candidate whose workdir/script identity differs is rejected.
    candidate = _queue_job(
        "777777",
        name=seed["job_name"],
        state="RUNNING",
    )
    fake.squeue_return = [candidate]
    fake.details_by_id["777777"] = _details(
        "777777",
        name=seed["job_name"],
        spec=HpcJobSpec(
            remote_workdir=f"{REMOTE_ROOT}/runs/other",
            script_path=f"{REMOTE_ROOT}/runs/other/run.sbatch",
            stdout_path=f"{REMOTE_ROOT}/runs/other/stdout.log",
            stderr_path=f"{REMOTE_ROOT}/runs/other/stderr.log",
        ),
    )
    assert service.run_once() is False
    assert fake.inspect_calls == ["777777"]
    assert len(fake.submit_calls) == 1

    # Only the exact persisted job identity is allowed to resume monitoring.
    fake.details_by_id["777777"] = _details(
        "777777",
        name=seed["job_name"],
        spec=seed["spec"],
    )
    fake.squeue_by_id["777777"] = candidate
    assert service.run_once() is True
    with factory() as db:
        task = db.get(Task, seed["task_id"])
        job = db.get(HpcJob, seed["job_id"])
        assert task is not None and job is not None
        assert task.status == "running"
        assert job.state == "running"
        assert job.slurm_job_id == "777777"
    assert len(fake.submit_calls) == 1


def test_submission_unknown_recovers_from_unique_sacct_base_job(
    hpc_store,
    tmp_path,
):
    _engine, factory = hpc_store
    settings = _settings(tmp_path)
    current = datetime(2026, 12, 24, 1, 0, tzinfo=UTC)
    created_at = current - timedelta(minutes=1)
    seed = _seed_task(factory, settings)
    _set_submission_unknown(
        factory,
        seed,
        submission_attempted_at=created_at,
    )
    fake = FakeSlurmClient()
    fake.squeue_return = []
    rows = _recovery_rows(
        seed,
        "777777",
        current - timedelta(seconds=30),
    )
    fake.sacct_by_name_rows[seed["job_name"]] = rows
    fake.accounting_by_id["777777"] = [rows[0]]
    service = HpcExecutionService(
        factory,
        settings,
        slurm_client=fake,
        clock=lambda: current,
        mode=HpcExecutionMode.SUBMIT,
    )

    assert service.run_once() is True
    assert fake.sacct_by_name_calls == [(seed["job_name"], 90)]
    assert fake.submit_calls == []
    assert fake.cancel_calls == []
    with factory() as db:
        task = db.get(Task, seed["task_id"])
        job = db.get(HpcJob, seed["job_id"])
        assert task is not None and job is not None
        assert task.status == "running"
        assert job.state == "running"
        assert job.slurm_job_id == "777777"
        assert job.last_error is None

    service.run_once()
    assert fake.sacct_by_name_calls == [(seed["job_name"], 90)]
    assert fake.submit_calls == []
    assert fake.cancel_calls == []


def test_legacy_submission_unknown_without_attempt_time_stays_unknown(
    hpc_store,
    tmp_path,
):
    _engine, factory = hpc_store
    settings = _settings(tmp_path)
    current = datetime(2026, 12, 24, 1, 0, tzinfo=UTC)
    seed = _seed_task(factory, settings)
    _set_submission_unknown(
        factory,
        seed,
        submission_attempted_at=None,
    )
    fake = FakeSlurmClient()
    fake.sacct_by_name_rows[seed["job_name"]] = _recovery_rows(
        seed,
        "777777",
        current - timedelta(seconds=30),
    )
    service = HpcExecutionService(
        factory,
        settings,
        slurm_client=fake,
        clock=lambda: current,
        mode=HpcExecutionMode.SUBMIT,
    )

    service.run_once()
    with factory() as db:
        task = db.get(Task, seed["task_id"])
        job = db.get(HpcJob, seed["job_id"])
        assert task is not None and job is not None
        assert task.status == "queued"
        assert job.state == "submission_unknown"
        assert job.slurm_job_id is None
        assert job.submission_attempted_at is None
        assert job.last_error == "submission_attempt_unavailable"
    assert fake.sacct_by_name_calls == []
    assert fake.submit_calls == []
    assert fake.cancel_calls == []


@pytest.mark.parametrize(
    ("scenario", "expected_error"),
    [
        ("no_match", "submission_unconfirmed"),
        ("multiple", "ambiguous_submission"),
        ("workdir", "submission_unconfirmed"),
        ("partition", "submission_unconfirmed"),
        ("job_name", "submission_unconfirmed"),
        ("outside_window", "submission_outside_window"),
        ("missing_submit", "sacct_identity_incomplete"),
        ("missing_workdir", "sacct_identity_incomplete"),
        ("missing_partition", "sacct_identity_incomplete"),
        ("ssh_error", "ssh_timeout"),
    ],
)
def test_sacct_recovery_fails_closed_and_never_resubmits(
    hpc_store,
    tmp_path,
    scenario,
    expected_error,
):
    _engine, factory = hpc_store
    settings = _settings(tmp_path)
    current = datetime(2026, 12, 24, 1, 0, tzinfo=UTC)
    created_at = current - timedelta(minutes=1)
    seed = _seed_task(factory, settings)
    _set_submission_unknown(
        factory,
        seed,
        submission_attempted_at=created_at,
    )
    fake = FakeSlurmClient()
    fake.squeue_return = []
    submit_time = current - timedelta(seconds=30)
    rows = _recovery_rows(seed, "777777", submit_time)
    if scenario == "no_match":
        rows = []
    elif scenario == "multiple":
        rows.insert(
            1,
            _accounting(
                "888888",
                name=seed["job_name"],
                state="RUNNING",
                work_dir=seed["spec"].remote_workdir,
                submit_time=submit_time,
            ),
        )
    elif scenario == "workdir":
        rows[0] = replace(rows[0], work_dir="/share/home/other")
    elif scenario == "partition":
        rows[0] = replace(rows[0], partition="other")
    elif scenario == "job_name":
        rows[0] = replace(
            rows[0],
            job_name="ra-ffffffffffffffffffffffff",
        )
    elif scenario == "outside_window":
        rows[0] = replace(
            rows[0],
            submit_time=current - timedelta(hours=1),
        )
    elif scenario == "missing_submit":
        rows = _recovery_rows(seed, "777777", None)
    elif scenario == "missing_workdir":
        rows[0] = replace(rows[0], work_dir="")
    elif scenario == "missing_partition":
        rows[0] = replace(rows[0], partition="")
    fake.sacct_by_name_rows[seed["job_name"]] = rows
    if scenario == "ssh_error":
        fake.sacct_by_name_errors[seed["job_name"]] = SshTransportError(
            "ssh_timeout"
        )
    service = HpcExecutionService(
        factory,
        settings,
        slurm_client=fake,
        clock=lambda: current,
        mode=HpcExecutionMode.SUBMIT,
    )

    service.run_once()
    with factory() as db:
        task = db.get(Task, seed["task_id"])
        job = db.get(HpcJob, seed["job_id"])
        assert task is not None and job is not None
        assert task.status == "queued"
        assert job.state == "submission_unknown"
        assert job.slurm_job_id is None
        assert job.last_error == expected_error
    assert fake.submit_calls == []
    assert fake.cancel_calls == []

    # Repeating recovery is still read-only and cannot submit or cancel.
    service.run_once()
    with factory() as db:
        job = db.get(HpcJob, seed["job_id"])
        assert job is not None
        assert job.state == "submission_unknown"
        assert job.slurm_job_id is None
    assert fake.submit_calls == []
    assert fake.cancel_calls == []


def test_squeue_failure_keeps_unknown_without_sacct_or_submit(
    hpc_store,
    tmp_path,
):
    _engine, factory = hpc_store
    settings = _settings(tmp_path)
    current = datetime(2026, 12, 24, 1, 0, tzinfo=UTC)
    seed = _seed_task(factory, settings)
    _set_submission_unknown(
        factory,
        seed,
        submission_attempted_at=current - timedelta(minutes=1),
    )
    fake = FakeSlurmClient()
    fake.squeue_error = SshTransportError("ssh_timeout")
    service = HpcExecutionService(
        factory,
        settings,
        slurm_client=fake,
        clock=lambda: current,
        mode=HpcExecutionMode.SUBMIT,
    )

    service.run_once()
    with factory() as db:
        task = db.get(Task, seed["task_id"])
        job = db.get(HpcJob, seed["job_id"])
        assert task is not None and job is not None
        assert task.status == "queued"
        assert job.state == "submission_unknown"
        assert job.slurm_job_id is None
        assert job.last_error == "ssh_timeout"
    assert fake.sacct_by_name_calls == []
    assert fake.submit_calls == []
    assert fake.cancel_calls == []


@pytest.mark.parametrize(
    (
        "remote_state",
        "exit_status",
        "signal",
        "expected_task",
        "expected_job",
        "expected_exit",
    ),
    [
        ("PENDING", None, None, "running", "pending", None),
        ("RUNNING", None, None, "running", "running", None),
        ("COMPLETED", 0, 0, "succeeded", "succeeded", 0),
        ("COMPLETED", 7, 0, "failed", "failed", 7),
        ("COMPLETED", 0, 9, "failed", "failed", 137),
        ("FAILED", 2, 0, "failed", "failed", 2),
        ("TIMED_OUT", None, None, "timed_out", "timed_out", None),
        ("CANCELLED", None, None, "cancelled", "cancelled", None),
    ],
)
def test_squeue_miss_falls_back_to_sacct_and_maps_terminal_states(
    hpc_store,
    tmp_path,
    remote_state,
    exit_status,
    signal,
    expected_task,
    expected_job,
    expected_exit,
):
    _engine, factory = hpc_store
    settings = _settings(tmp_path)
    seed = _seed_task(factory, settings)
    _set_task_running(factory, seed)
    fake = FakeSlurmClient()
    fake.accounting_by_id["123456"] = [
        _accounting(
            "123456",
            name=seed["job_name"],
            state=remote_state,
            exit_status=exit_status,
            signal=signal,
        )
    ]
    service = HpcExecutionService(
        factory,
        settings,
        slurm_client=fake,
        mode=HpcExecutionMode.SUBMIT,
    )

    service.run_once()
    with factory() as db:
        task = db.get(Task, seed["task_id"])
        job = db.get(HpcJob, seed["job_id"])
        assistant = db.get(
            ConversationMessage,
            seed["assistant_message_id"],
        )
        assert task is not None and job is not None and assistant is not None
        assert task.status == expected_task
        assert job.state == expected_job
        assert job.exit_code == expected_exit
        expected_assistant = {
            "succeeded": "completed",
            "failed": "failed",
            "timed_out": "failed",
            "cancelled": "cancelled",
        }.get(expected_task, "pending")
        assert assistant.status == expected_assistant
    assert "123456" in fake.squeue_job_calls
    assert "123456" in fake.sacct_calls


def test_temporary_ssh_poll_failure_keeps_task_running_and_recovers(
    hpc_store,
    tmp_path,
):
    _engine, factory = hpc_store
    settings = _settings(tmp_path)
    seed = _seed_task(factory, settings)
    _set_task_running(factory, seed)
    fake = FakeSlurmClient()
    fake.squeue_job_errors["123456"] = SshTransportError("ssh_timeout")
    service = HpcExecutionService(
        factory,
        settings,
        slurm_client=fake,
        mode=HpcExecutionMode.SUBMIT,
    )

    assert service.run_once() is False
    with factory() as db:
        task = db.get(Task, seed["task_id"])
        job = db.get(HpcJob, seed["job_id"])
        assert task is not None and job is not None
        assert task.status == "running"
        assert job.state == "submitted"
        assert job.last_error == "ssh_timeout"

    fake.squeue_job_errors.clear()
    fake.squeue_by_id["123456"] = _queue_job(
        "123456",
        name=seed["job_name"],
        state="RUNNING",
    )
    assert service.run_once() is True
    with factory() as db:
        job = db.get(HpcJob, seed["job_id"])
        task = db.get(Task, seed["task_id"])
        assert job is not None and task is not None
        assert task.status == "running"
        assert job.state == "running"
        assert job.last_error is None


def test_expired_submission_review_claim_is_released_without_attempt(
    hpc_store,
    tmp_path,
):
    _engine, factory = hpc_store
    settings = _settings(tmp_path)
    seed = _seed_task(factory, settings)
    current = [datetime(2026, 12, 24, 1, 0, tzinfo=UTC)]
    fake = FakeSlurmClient()
    first = HpcExecutionService(
        factory,
        settings,
        slurm_client=fake,
        owner_id="runtime-review-a",
        clock=lambda: current[0],
        mode=HpcExecutionMode.SUBMIT,
    )
    claim = first._claim_next_submission()
    assert claim is not None
    assert fake.submit_calls == []
    current[0] += timedelta(
        seconds=max(
            settings.hpc_lease_seconds,
            3 * settings.hpc_command_timeout_seconds + 5,
        )
        + 1
    )
    second = HpcExecutionService(
        factory,
        settings,
        slurm_client=fake,
        owner_id="runtime-review-b",
        clock=lambda: current[0],
        mode=HpcExecutionMode.SUBMIT,
    )
    assert second._recover_expired_staging() is False
    assert second._recover_expired_submission_reviews() is True
    with factory() as db:
        job = db.get(HpcJob, seed["job_id"])
        task = db.get(Task, seed["task_id"])
        assert job is not None and task is not None
        assert task.status == "queued"
        assert job.state == "pending_submit"
        assert job.submission_attempted_at is None
        assert job.claim_owner is None
        assert job.claim_token is None
        assert job.last_error == "submission_review_lease_expired"
    assert fake.submit_calls == []


def test_expired_submission_lease_becomes_unknown_without_resubmit(
    hpc_store,
    tmp_path,
):
    _engine, factory = hpc_store
    settings = _settings(tmp_path)
    seed = _seed_task(factory, settings)
    current = [datetime(2026, 12, 24, 1, 0, tzinfo=UTC)]
    fake = FakeSlurmClient()
    first = HpcExecutionService(
        factory,
        settings,
        slurm_client=fake,
        owner_id="runtime-lease-a",
        clock=lambda: current[0],
        mode=HpcExecutionMode.SUBMIT,
    )
    claim = first._claim_next_submission()
    assert claim is not None
    assert first._promote_submission_claim(claim) is True
    assert fake.submit_calls == []

    current[0] += timedelta(
        seconds=settings.hpc_command_timeout_seconds + 6
    )
    second = HpcExecutionService(
        factory,
        settings,
        slurm_client=fake,
        owner_id="runtime-lease-b",
        clock=lambda: current[0],
        mode=HpcExecutionMode.SUBMIT,
    )
    assert second.run_once() is True
    with factory() as db:
        task = db.get(Task, seed["task_id"])
        job = db.get(HpcJob, seed["job_id"])
        assert task is not None and job is not None
        assert task.status == "queued"
        assert job.state == "submission_unknown"
        assert job.submission_attempted_at == datetime(
            2026,
            12,
            24,
            1,
            0,
            tzinfo=UTC,
        )
        assert job.claim_owner is None
        assert job.claim_token is None
        assert job.lease_expires_at is None
    assert fake.submit_calls == []
    unknown_events = [
        item
        for item in _event_types(factory, seed["task_id"])
        if item == "hpc.submission_unknown"
    ]
    assert len(unknown_events) == 1


def test_two_execution_services_compete_for_one_submission_claim(
    hpc_store,
    tmp_path,
):
    _engine, factory = hpc_store
    settings = _settings(tmp_path)
    seed = _seed_task(factory, settings)

    class BlockingSlurmClient(FakeSlurmClient):
        def __init__(self):
            super().__init__()
            self.started = Event()
            self.release = Event()

        def submit(self, script_path, **metadata):
            with self._lock:
                self.submit_calls.append(
                    {"script_path": script_path, **metadata}
                )
            self.started.set()
            if not self.release.wait(5):
                raise AssertionError("test did not release submit")
            return self.submit_job_id

    fake = BlockingSlurmClient()
    first = HpcExecutionService(
        factory,
        settings,
        slurm_client=fake,
        owner_id="runtime-competition-a",
        mode=HpcExecutionMode.SUBMIT,
    )
    second = HpcExecutionService(
        factory,
        settings,
        slurm_client=fake,
        owner_id="runtime-competition-b",
        mode=HpcExecutionMode.SUBMIT,
    )
    worker = Thread(target=first._submit_next)
    worker.start()
    try:
        assert fake.started.wait(5)
        assert second.run_once() is False
        assert len(fake.submit_calls) == 1
    finally:
        fake.release.set()
        worker.join(timeout=5)
    assert not worker.is_alive()

    with factory() as db:
        task = db.get(Task, seed["task_id"])
        job = db.get(HpcJob, seed["job_id"])
        assert task is not None and job is not None
        assert task.status == "running"
        assert job.state == "submitted"
        assert job.slurm_job_id == "123456"
    assert len(fake.submit_calls) == 1


def test_cancel_requests_are_leased_and_wait_for_remote_confirmation(
    hpc_store,
    tmp_path,
):
    _engine, factory = hpc_store
    settings = _settings(tmp_path)
    seed = _seed_task(factory, settings)
    _set_task_running(factory, seed)
    with factory() as db:
        user = db.get(User, seed["user_id"])
        assert user is not None
        TaskService(db, settings).cancel(user, seed["task_id"])
    fake = FakeSlurmClient()
    fake.squeue_by_id["123456"] = _queue_job(
        "123456",
        name=seed["job_name"],
        state="RUNNING",
    )
    service = HpcExecutionService(
        factory,
        settings,
        slurm_client=fake,
        owner_id="runtime-cancel",
        mode=HpcExecutionMode.SUBMIT,
    )

    assert service.run_once() is True
    assert fake.cancel_calls == ["123456"]
    with factory() as db:
        task = db.get(Task, seed["task_id"])
        job = db.get(HpcJob, seed["job_id"])
        assert task is not None and job is not None
        assert task.status == "running"
        assert job.state == "running"
        assert job.claim_owner is None
    assert _event_types(factory, seed["task_id"]).count(
        "hpc.scancel_requested"
    ) == 1

    # Repeated polling does not issue scancel twice.
    service.run_once()
    assert fake.cancel_calls == ["123456"]

    # Even the terminal transition awaits squeue/sacct confirmation.
    with factory() as db:
        task = db.get(Task, seed["task_id"])
        assert task is not None and task.status == "running"
    fake.squeue_by_id.clear()
    fake.accounting_by_id["123456"] = [
        _accounting(
            "123456",
            name=seed["job_name"],
            state="CANCELLED",
            exit_status=None,
            signal=None,
        )
    ]
    assert service.run_once() is True
    with factory() as db:
        task = db.get(Task, seed["task_id"])
        job = db.get(HpcJob, seed["job_id"])
        assistant = db.get(
            ConversationMessage,
            seed["assistant_message_id"],
        )
        assert task is not None and job is not None and assistant is not None
        assert task.status == "cancelled"
        assert job.state == "cancelled"
        assert assistant.status == "cancelled"


def test_cancel_ssh_failure_keeps_request_and_retries_later(
    hpc_store,
    tmp_path,
):
    _engine, factory = hpc_store
    settings = _settings(tmp_path)
    seed = _seed_task(factory, settings)
    _set_task_running(factory, seed)
    with factory() as db:
        user = db.get(User, seed["user_id"])
        assert user is not None
        TaskService(db, settings).cancel(user, seed["task_id"])
    fake = FakeSlurmClient()
    fake.squeue_by_id["123456"] = _queue_job(
        "123456",
        name=seed["job_name"],
        state="RUNNING",
    )
    fake.cancel_error = SshTransportError("ssh_timeout")
    service = HpcExecutionService(
        factory,
        settings,
        slurm_client=fake,
        owner_id="runtime-cancel-retry",
        mode=HpcExecutionMode.SUBMIT,
    )

    service.run_once()
    assert fake.cancel_calls == ["123456"]
    with factory() as db:
        task = db.get(Task, seed["task_id"])
        job = db.get(HpcJob, seed["job_id"])
        assert task is not None and job is not None
        assert task.status == "running"
        assert job.state == "running"
        assert job.last_error == "ssh_timeout"
        assert job.claim_owner is None
    assert "hpc.scancel_requested" not in _event_types(
        factory,
        seed["task_id"],
    )

    fake.cancel_error = None
    service.run_once()
    assert fake.cancel_calls == ["123456", "123456"]
    assert _event_types(factory, seed["task_id"]).count(
        "hpc.scancel_requested"
    ) == 1


def test_cancel_race_with_completed_job_records_actual_success(
    hpc_store,
    tmp_path,
):
    _engine, factory = hpc_store
    settings = _settings(tmp_path)
    seed = _seed_task(factory, settings)
    _set_task_running(factory, seed)
    with factory() as db:
        user = db.get(User, seed["user_id"])
        assert user is not None
        TaskService(db, settings).cancel(user, seed["task_id"])
    fake = FakeSlurmClient()
    fake.accounting_by_id["123456"] = [
        _accounting(
            "123456",
            name=seed["job_name"],
            state="COMPLETED",
            exit_status=0,
            signal=0,
        )
    ]
    service = HpcExecutionService(
        factory,
        settings,
        slurm_client=fake,
        owner_id="runtime-cancel-race",
        mode=HpcExecutionMode.SUBMIT,
    )

    assert service.run_once() is True
    assert fake.cancel_calls == []
    with factory() as db:
        task = db.get(Task, seed["task_id"])
        job = db.get(HpcJob, seed["job_id"])
        assert task is not None and job is not None
        assert task.status == "succeeded"
        assert job.state == "succeeded"


def test_submission_unknown_cancel_does_not_blindly_scancel(
    hpc_store,
    tmp_path,
):
    _engine, factory = hpc_store
    settings = _settings(tmp_path)
    seed = _seed_task(factory, settings)
    fake = FakeSlurmClient()
    fake.submit_error = SlurmClientError(
        "slurm_submit_result_unknown"
    )
    service = HpcExecutionService(
        factory,
        settings,
        slurm_client=fake,
        mode=HpcExecutionMode.SUBMIT,
    )
    service.run_once()
    with factory() as db:
        user = db.get(User, seed["user_id"])
        assert user is not None
        TaskService(db, settings).cancel(user, seed["task_id"])

    service.run_once()
    assert fake.cancel_calls == []
    assert len(fake.submit_calls) == 1
    with factory() as db:
        task = db.get(Task, seed["task_id"])
        job = db.get(HpcJob, seed["job_id"])
        assert task is not None and job is not None
        assert task.status == "queued"
        assert job.state == "submission_unknown"


def test_ownership_guard_only_accepts_persisted_active_remote_agent_jobs(
    hpc_store,
    tmp_path,
):
    _engine, factory = hpc_store
    settings = _settings(tmp_path)
    seed = _seed_task(factory, settings)
    _set_task_running(factory, seed, slurm_job_id="123456")
    fake = FakeSlurmClient()
    service = HpcExecutionService(
        factory,
        settings,
        slurm_client=fake,
        mode=HpcExecutionMode.SUBMIT,
    )

    assert service._is_remote_agent_job_owned("123456") is True
    assert service._is_remote_agent_job_owned("999999") is False
    assert service._is_remote_agent_job_owned("123;rm") is False


def test_terminal_result_projects_message_and_scans_outbox_consistently(
    hpc_store,
    tmp_path,
):
    _engine, factory = hpc_store
    settings = _settings(tmp_path)
    seed = _seed_task(factory, settings)
    fake = FakeSlurmClient(submit_job_id="765432")
    fake.squeue_by_id["765432"] = _queue_job(
        "765432",
        name=seed["job_name"],
        state="PENDING",
    )
    service = HpcExecutionService(
        factory,
        settings,
        slurm_client=fake,
        mode=HpcExecutionMode.SUBMIT,
    )
    service.run_once()
    fake.squeue_by_id.clear()
    fake.accounting_by_id["765432"] = [
        _accounting(
            "765432",
            name=seed["job_name"],
            state="COMPLETED",
            exit_status=0,
            signal=0,
        )
    ]
    service.run_once()

    with factory() as db:
        connector = ChannelConnector(
            channel_type="wecom",
            enabled=True,
            bot_id=f"hpc-bot-{uuid4()}",
            secret_target=f"RemoteAgent/Channels/WeCom/{uuid4()}",
        )
        db.add(connector)
        db.flush()
        identity = ChannelIdentity(
            connector_id=connector.id,
            platform_user_id=f"hpc-platform-{uuid4().hex}",
            user_id=seed["user_id"],
        )
        db.add(identity)
        db.flush()
        inbound = ChannelInboundMessage(
            connector_id=connector.id,
            identity_id=identity.id,
            platform_message_id=f"hpc-message-{uuid4()}",
            command_status="completed",
            result_code="conversation_message_created",
        )
        db.add(inbound)
        db.flush()
        db.add(
            ChannelTaskLink(
                task_id=seed["task_id"],
                connector_id=connector.id,
                identity_id=identity.id,
                origin_inbound_message_id=inbound.id,
            )
        )
        db.commit()
        connector_id = connector.id
        identity_id = identity.id
        assistant = db.get(
            ConversationMessage,
            seed["assistant_message_id"],
        )
        task = db.get(Task, seed["task_id"])
        job = db.get(HpcJob, seed["job_id"])
        assert assistant is not None and task is not None and job is not None
        assert job.state == "succeeded"
        assert task.status == "succeeded"
        assert assistant.status == "completed"
        assert "completed successfully" in assistant.content

    scan = ChannelTaskEventScanner(
        factory,
        connector_id,
    ).scan_once()
    assert scan.created_count == 2
    with factory() as db:
        outbox = list(
            db.scalars(
                select(ChannelOutboxMessage).order_by(
                    ChannelOutboxMessage.created_at
                )
            )
        )
        assert len(outbox) == 2
        assert {item.message_kind for item in outbox} == {
            "task_started",
            "task_succeeded",
        }
        assert all(
            item.task_id == seed["task_id"]
            and item.connector_id == connector_id
            and item.identity_id == identity_id
            and item.status == "pending"
            for item in outbox
        )
        assert db.scalar(
            select(func.count()).select_from(TaskEvent).where(
                TaskEvent.task_id == seed["task_id"],
                TaskEvent.event_type.in_(
                    ("task.started", "task.succeeded")
                ),
            )
        ) == 2
