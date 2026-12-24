from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from threading import Event, Lock, get_ident
import time
from uuid import uuid4

from fastapi import FastAPI
from pydantic import ValidationError
import pytest
from sqlalchemy import create_engine, event, select, text
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from backend.channels.parent_runtime import (
    ConnectorParentRuntimeSnapshot,
    ConnectorParentRuntimeState,
)
from backend.hpc.hpc_execution_service import (
    HpcExecutionMode,
    HpcExecutionService,
)
from backend.hpc.hpc_task_service import HpcTaskService
from backend.hpc.runtime import (
    HpcRuntime,
    HpcRuntimePreflightError,
    HpcRuntimeSnapshot,
    HpcRuntimeState,
    HpcRuntimeStartupReport,
    HPC_RUNTIME_SCHEMA_REVISION,
    create_hpc_runtime_lifespan,
    validate_hpc_runtime_startup,
)
from backend.hpc import runtime as runtime_module
from backend.hpc.slurm_client import (
    SlurmAccounting,
    SlurmClientError,
    SlurmQueueJob,
)
from backend.hpc.ssh_transport import SshCommandResult
from backend.main import create_application_lifespan
from backend.services.approval_service import ApprovalService
from backend.services.conversation_service import ConversationService
from backend.services.task_state_machine import TaskStateMachine
from backend.settings import HpcRuntimeMode, Settings
from backend.storage.models import (
    Base,
    ConversationMessage,
    HpcJob,
    HpcJobSpec,
    Task,
    TaskEvent,
    User,
)


REMOTE_ROOT = "/share/home/zhangkun/RemoteAgent"
BINARY_PATH = "/share/home/zhangkun/DMRGtJModel/build/dmrg"
BINARY_SHA256 = (
    "b750ad64630f61ecf216188cf39690b051f46a6c574ab401bab20e7003d9c07d"
)


def _settings(tmp_path, **overrides) -> Settings:
    values = {
        "_env_file": None,
        "app_env": "test",
        "worker_adapter": "mock",
        "conversation_workspace_root": str(tmp_path / "workspaces"),
        "hpc_remote_root": REMOTE_ROOT,
        "hpc_dmrg_binary_path": BINARY_PATH,
        "hpc_dmrg_binary_sha256": BINARY_SHA256,
        "hpc_local_file_root": str(tmp_path / "hpc-local"),
        "hpc_runtime_mode": HpcRuntimeMode.SUBMIT,
        "hpc_poll_interval_seconds": 0.01,
        "hpc_runtime_backoff_seconds": 0.01,
        "hpc_lease_seconds": 5,
    }
    values.update(overrides)
    return Settings(**values)


def _stub_startup_validator(
    _settings,
    _session_factory,
    mode,
):
    return HpcRuntimeStartupReport(
        mode=HpcRuntimeMode(mode),
        actionable_task_count=0,
        staged_task_count=0,
        active_job_count=0,
        unknown_submission_count=0,
    )


def _stamp_runtime_revision(engine, revision=HPC_RUNTIME_SCHEMA_REVISION):
    with engine.begin() as connection:
        connection.execute(
            text(
                "CREATE TABLE alembic_version "
                "(version_num VARCHAR(32) NOT NULL)"
            )
        )
        connection.execute(
            text(
                "INSERT INTO alembic_version (version_num) "
                "VALUES (:revision)"
            ),
            {"revision": revision},
        )


def _wait_until(predicate, *, timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.01)
    raise AssertionError("condition was not reached before timeout")


class RecordingExecutionService:
    def __init__(self, *, failures: int = 0):
        self.failures = failures
        self.calls = 0
        self.thread_ids: set[int] = set()
        self.cancel_calls = 0

    def run_once(self):
        self.calls += 1
        self.thread_ids.add(get_ident())
        if self.calls <= self.failures:
            raise RuntimeError("transient runtime failure")
        return False

    def cancel(self, _job_id):
        self.cancel_calls += 1


def test_enabled_runtime_requires_a_configured_remote_root(tmp_path):
    with pytest.raises(ValueError, match="hpc_remote_root"):
        HpcRuntime(
            _settings(
                tmp_path,
                hpc_remote_root=None,
            ),
            session_factory=lambda: None,
            execution_service=RecordingExecutionService(),
        )


def test_runtime_mode_defaults_disabled_and_rejects_unknown_value(
    tmp_path,
):
    assert (
        Settings.model_fields["hpc_runtime_mode"].default
        is HpcRuntimeMode.DISABLED
    )
    with pytest.raises(ValidationError):
        _settings(
            tmp_path,
            hpc_runtime_mode="monitor-only",
        )


def test_enabled_runtime_requires_explicit_dmrg_binary_configuration(
    tmp_path,
):
    with pytest.raises(ValueError, match="DMRG binary"):
        HpcRuntime(
            _settings(
                tmp_path,
                hpc_dmrg_binary_path=None,
                hpc_dmrg_binary_sha256=None,
            ),
            session_factory=lambda: None,
            execution_service=RecordingExecutionService(),
        )


def test_runtime_preflight_rejects_wrong_revision(tmp_path):
    engine = _empty_engine()
    factory = sessionmaker(
        bind=engine,
        expire_on_commit=False,
        autoflush=False,
    )
    try:
        with engine.begin() as connection:
            connection.execute(
                text(
                    "UPDATE alembic_version "
                    "SET version_num='9c6a4e2b7d10'"
                )
            )
        with pytest.raises(
            HpcRuntimePreflightError,
            match="schema revision mismatch",
        ):
            validate_hpc_runtime_startup(
                _settings(tmp_path),
                factory,
                HpcRuntimeMode.SUBMIT,
            )
    finally:
        engine.dispose()


def test_runtime_preflight_rejects_missing_table_and_column(tmp_path):
    table_engine = _empty_engine()
    table_factory = sessionmaker(
        bind=table_engine,
        expire_on_commit=False,
        autoflush=False,
    )
    try:
        with table_engine.begin() as connection:
            connection.execute(text("DROP TABLE conversation_messages"))
        with pytest.raises(
            HpcRuntimePreflightError,
            match="table missing: conversation_messages",
        ):
            validate_hpc_runtime_startup(
                _settings(tmp_path),
                table_factory,
                HpcRuntimeMode.STAGING_ONLY,
            )
    finally:
        table_engine.dispose()

    column_engine = _empty_engine()
    column_factory = sessionmaker(
        bind=column_engine,
        expire_on_commit=False,
        autoflush=False,
    )
    try:
        with column_engine.begin() as connection:
            connection.execute(
                text(
                    "ALTER TABLE hpc_jobs "
                    "DROP COLUMN last_error"
                )
            )
        with pytest.raises(
            HpcRuntimePreflightError,
            match="hpc_jobs=last_error",
        ):
            validate_hpc_runtime_startup(
                _settings(tmp_path),
                column_factory,
                HpcRuntimeMode.SUBMIT,
            )
    finally:
        column_engine.dispose()


def test_runtime_preflight_counts_actions_and_logs_them(
    tmp_path,
    monkeypatch,
):
    engine, factory = _file_store(tmp_path)
    settings = _settings(tmp_path)
    try:
        seed = _seed_pending_job(factory, settings)
        with factory() as db:
            task = db.get(Task, seed["task_id"])
            assert task is not None
            task.task_type = "hpc_dmrg"
            db.commit()

        staging_report = validate_hpc_runtime_startup(
            settings,
            factory,
            HpcRuntimeMode.STAGING_ONLY,
        )
        assert staging_report.actionable_task_count == 1
        assert staging_report.staged_task_count == 0

        with factory() as db:
            db.add(
                TaskEvent(
                    task_id=seed["task_id"],
                    sequence=99,
                    event_type="hpc.files_staged",
                    content="staged for preflight count",
                    metadata_json={},
                    created_at=datetime.now(UTC),
                )
            )
            db.commit()

        staging_report = validate_hpc_runtime_startup(
            settings,
            factory,
            HpcRuntimeMode.STAGING_ONLY,
        )
        submit_report = validate_hpc_runtime_startup(
            settings,
            factory,
            HpcRuntimeMode.SUBMIT,
        )
        assert staging_report.actionable_task_count == 0
        assert staging_report.staged_task_count == 1
        assert submit_report.actionable_task_count == 1
        assert submit_report.staged_task_count == 1

        log_messages: list[str] = []

        def capture_log(message, *args):
            log_messages.append(
                message % args if args else str(message)
            )

        monkeypatch.setattr(runtime_module.logger, "info", capture_log)
        monkeypatch.setattr(runtime_module.logger, "warning", capture_log)
        runtime = HpcRuntime(
            settings,
            session_factory=factory,
            execution_service=RecordingExecutionService(),
        )
        snapshot = runtime.start()
        try:
            assert snapshot.mode is HpcRuntimeMode.SUBMIT
            assert snapshot.actionable_task_count == 1
            assert any(
                "actionable_tasks=1" in message
                for message in log_messages
            )
            assert any(
                "stage and automatically submit" in message
                for message in log_messages
            )
        finally:
            runtime.stop(timeout=2)
    finally:
        engine.dispose()


def test_hpc_preflight_failure_happens_before_connector_start(
    tmp_path,
):
    engine = _empty_engine()
    factory = sessionmaker(
        bind=engine,
        expire_on_commit=False,
        autoflush=False,
    )
    events: list[str] = []
    try:
        with engine.begin() as connection:
            connection.execute(
                text(
                    "UPDATE alembic_version "
                    "SET version_num='9c6a4e2b7d10'"
                )
            )
        settings = _settings(tmp_path)

        def connector_factory(_settings):
            events.append("connector.factory")
            raise AssertionError(
                "connector must not be constructed"
            )

        def hpc_factory(runtime_settings):
            return HpcRuntime(
                runtime_settings,
                session_factory=factory,
                execution_service=RecordingExecutionService(),
            )

        app = FastAPI(
            lifespan=create_application_lifespan(
                settings,
                connector_runtime_factory=connector_factory,
                hpc_runtime_factory=hpc_factory,
            )
        )

        async def run():
            async with app.router.lifespan_context(app):
                raise AssertionError("lifespan must fail")

        with pytest.raises(
            HpcRuntimePreflightError,
            match="schema revision mismatch",
        ):
            asyncio.run(run())
        assert events == []
    finally:
        engine.dispose()


def test_hpc_config_failure_happens_before_connector_start(
    tmp_path,
):
    events: list[str] = []
    settings = _settings(
        tmp_path,
        hpc_remote_root=None,
    )

    def connector_factory(_settings):
        events.append("connector.factory")
        raise AssertionError(
            "connector must not be constructed"
        )

    app = FastAPI(
        lifespan=create_application_lifespan(
            settings,
            connector_runtime_factory=connector_factory,
        )
    )

    async def run():
        async with app.router.lifespan_context(app):
            raise AssertionError("lifespan must fail")

    with pytest.raises(ValueError, match="hpc_remote_root"):
        asyncio.run(run())
    assert events == []


def test_runtime_recovers_after_thread_exceptions_and_stop_only_stops_polling(
    tmp_path,
):
    service = RecordingExecutionService(failures=2)
    runtime = HpcRuntime(
        _settings(tmp_path),
        session_factory=lambda: None,
        execution_service=service,
        startup_validator=_stub_startup_validator,
    )
    runtime.start()
    try:
        _wait_until(
            lambda: runtime.snapshot().poll_count >= 2
            and runtime.snapshot().failure_count >= 2
        )
        snapshot = runtime.snapshot()
        assert snapshot.state is HpcRuntimeState.RUNNING
        assert snapshot.worker_alive is True
        assert snapshot.poll_count >= 2
        assert snapshot.failure_count >= 2
        assert service.thread_ids
        assert get_ident() not in service.thread_ids
    finally:
        stopped = runtime.stop(timeout=2)
    assert stopped.state is HpcRuntimeState.STOPPED
    assert stopped.worker_alive is False
    assert service.cancel_calls == 0


def test_runtime_does_not_start_a_second_worker_after_unconfirmed_stop(
    tmp_path,
):
    class BlockingExecutionService:
        def __init__(self):
            self.entered = Event()
            self.release = Event()
            self.entries = 0

        def run_once(self):
            self.entries += 1
            self.entered.set()
            if not self.release.wait(5):
                raise AssertionError("test did not release execution")
            return False

    service = BlockingExecutionService()
    runtime = HpcRuntime(
        _settings(tmp_path),
        session_factory=lambda: None,
        execution_service=service,
        startup_validator=_stub_startup_validator,
    )
    runtime.start()
    assert service.entered.wait(5)
    snapshot = runtime.stop(timeout=0.01)
    assert snapshot.state is HpcRuntimeState.DEGRADED
    assert snapshot.worker_alive is True

    restarted = runtime.start()
    assert restarted.worker_alive is True
    assert service.entries == 1

    service.release.set()
    _wait_until(lambda: not runtime.snapshot().worker_alive)
    final = runtime.stop(timeout=2)
    assert final.state is HpcRuntimeState.STOPPED
    assert service.entries == 1


def test_runtime_stop_then_start_launches_a_fresh_polling_thread(tmp_path):
    service = RecordingExecutionService()
    runtime = HpcRuntime(
        _settings(tmp_path),
        session_factory=lambda: None,
        execution_service=service,
        startup_validator=_stub_startup_validator,
    )
    runtime.start()
    _wait_until(lambda: service.calls >= 1)
    first = runtime.stop(timeout=2)
    assert first.state is HpcRuntimeState.STOPPED
    runtime.start()
    try:
        _wait_until(lambda: service.calls >= 2)
        assert runtime.snapshot().state is HpcRuntimeState.RUNNING
    finally:
        runtime.stop(timeout=2)
    assert len(service.thread_ids) >= 1


def test_disabled_lifespan_does_not_construct_or_start_runtime(tmp_path):
    app = FastAPI(
        lifespan=create_hpc_runtime_lifespan(
            _settings(
                tmp_path,
                hpc_runtime_mode=HpcRuntimeMode.DISABLED,
            ),
            runtime_factory=lambda _settings: (_ for _ in ()).throw(
                AssertionError("factory must not be called")
            ),
        )
    )

    async def run():
        async with app.router.lifespan_context(app):
            assert not hasattr(app.state, "hpc_runtime")

    asyncio.run(run())


class FakeHpcRuntimeLifecycle:
    def __init__(self):
        self.start_calls = 0
        self.stop_calls = 0

    def start(self):
        self.start_calls += 1
        return HpcRuntimeSnapshot(
            state=HpcRuntimeState.RUNNING,
            worker_alive=True,
            poll_count=0,
            failure_count=0,
            last_error=None,
        )

    def stop(self):
        self.stop_calls += 1
        return HpcRuntimeSnapshot(
            state=HpcRuntimeState.STOPPED,
            worker_alive=False,
            poll_count=0,
            failure_count=0,
            last_error=None,
        )


def test_application_lifespan_starts_and_stops_hpc_before_connector(tmp_path):
    events: list[str] = []

    class FakeConnectorRuntime:
        def start(self):
            events.append("connector.start")
            return ConnectorParentRuntimeSnapshot(
                state=ConnectorParentRuntimeState.RUNNING,
                cleanup_confirmed=False,
                failure_code=None,
                connectors=(),
                monitor_failure_count=0,
                monitor_failure_code=None,
                monitor_alive=True,
                monitor_degraded=False,
            )

        def stop(self):
            events.append("connector.stop")
            return ConnectorParentRuntimeSnapshot(
                state=ConnectorParentRuntimeState.STOPPED,
                cleanup_confirmed=True,
                failure_code=None,
                connectors=(),
                monitor_failure_count=0,
                monitor_failure_code=None,
                monitor_alive=False,
                monitor_degraded=False,
            )

    class FakeHpcRuntime:
        def start(self):
            events.append("hpc.start")
            return FakeHpcRuntimeLifecycle().start()

        def stop(self):
            events.append("hpc.stop")
            return FakeHpcRuntimeLifecycle().stop()

    settings = _settings(
        tmp_path,
        connector_runtime_enabled=True,
        hpc_runtime_mode=HpcRuntimeMode.SUBMIT,
        database_url=(
            f"sqlite:///{(tmp_path / 'lifespan.db').as_posix()}"
        ),
    )
    app = FastAPI(
        lifespan=create_application_lifespan(
            settings,
            connector_runtime_factory=lambda _settings: FakeConnectorRuntime(),
            hpc_runtime_factory=lambda _settings: FakeHpcRuntime(),
        )
    )

    async def run():
        async with app.router.lifespan_context(app):
            assert events == ["hpc.start", "connector.start"]
            assert app.state.hpc_runtime is not None

    asyncio.run(run())
    assert events == [
        "hpc.start",
        "connector.start",
        "connector.stop",
        "hpc.stop",
    ]


class TrackedSessionContext:
    def __init__(self, factory, records, lock):
        self._context = factory()
        self._records = records
        self._lock = lock
        self._record = None

    def __enter__(self):
        self._record = {
            "session_token": uuid4().hex,
            "thread_id": get_ident(),
            "closed": False,
        }
        with self._lock:
            self._records.append(self._record)
        return self._context.__enter__()

    def __exit__(self, exc_type, exc, traceback):
        try:
            return self._context.__exit__(exc_type, exc, traceback)
        finally:
            self._record["closed"] = True


class TrackingSessionFactory:
    def __init__(self, factory):
        self._factory = factory
        self._records: list[dict] = []
        self._lock = Lock()

    def __call__(self):
        return TrackedSessionContext(
            self._factory,
            self._records,
            self._lock,
        )

    @property
    def records(self):
        with self._lock:
            return list(self._records)


def _empty_engine():
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )

    @event.listens_for(engine, "connect")
    def configure(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("PRAGMA busy_timeout=5000")

    Base.metadata.create_all(engine)
    _stamp_runtime_revision(engine)
    return engine


def test_runtime_uses_fresh_closed_sessions_only_on_worker_thread(tmp_path):
    engine = _empty_engine()
    try:
        tracked = TrackingSessionFactory(
            sessionmaker(bind=engine, expire_on_commit=False, autoflush=False)
        )
        service = HpcExecutionService(
            tracked,
            _settings(tmp_path),
            slurm_client=object(),
            mode=HpcExecutionMode.SUBMIT,
        )
        runtime = HpcRuntime(
            _settings(tmp_path),
            session_factory=tracked,
            execution_service=service,
        )
        main_thread = get_ident()
        runtime.start()
        try:
            _wait_until(lambda: runtime.snapshot().poll_count >= 2)
        finally:
            runtime.stop(timeout=2)

        records = tracked.records
        assert len(records) >= 8
        assert len({item["session_token"] for item in records}) == len(records)
        main_records = [
            item for item in records
            if item["thread_id"] == main_thread
        ]
        worker_records = [
            item for item in records
            if item["thread_id"] != main_thread
        ]
        assert len(main_records) == 1
        assert worker_records
        assert all(item["closed"] is True for item in records)
    finally:
        engine.dispose()


class BlockingSubmitSlurm:
    def __init__(self, job_name):
        self.job_name = job_name
        self.started = Event()
        self.release = Event()
        self.lock = Lock()
        self.submit_calls = 0

    def submit(self, script_path, **metadata):
        with self.lock:
            self.submit_calls += 1
        self.started.set()
        if not self.release.wait(5):
            raise AssertionError("test did not release submit")
        return "123456"

    def squeue(self):
        return []

    def squeue_job(self, job_id):
        return None

    def sacct(self, job_id):
        return []

    def inspect_job(self, job_id):
        raise SlurmClientError("slurm_inspect_output_invalid")

    def cancel(self, job_id):
        return SshCommandResult(
            program="scancel",
            args=(job_id,),
            stdout="",
            stderr="",
            exit_code=0,
        )


def _file_store(tmp_path):
    engine = create_engine(
        f"sqlite:///{(tmp_path / 'competing-runtimes.db').as_posix()}",
        connect_args={"check_same_thread": False},
    )

    @event.listens_for(engine, "connect")
    def configure(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("PRAGMA busy_timeout=5000")

    Base.metadata.create_all(engine)
    _stamp_runtime_revision(engine)
    factory = sessionmaker(
        bind=engine,
        expire_on_commit=False,
        autoflush=False,
    )
    return engine, factory


def _seed_running_job(factory, settings, suffix="runtime-restart"):
    spec = HpcJobSpec(
        remote_workdir=f"{REMOTE_ROOT}/runs/{suffix}",
        script_path=f"{REMOTE_ROOT}/runs/{suffix}/run.sbatch",
        stdout_path=f"{REMOTE_ROOT}/runs/{suffix}/stdout.log",
        stderr_path=f"{REMOTE_ROOT}/runs/{suffix}/stderr.log",
    )
    with factory() as db:
        user = User(
            username=f"runtime-user-{uuid4().hex}",
            display_name="Runtime User",
            status="active",
        )
        db.add(user)
        db.commit()
        conversation = ConversationService(db).create(user)
        turn = HpcTaskService(
            db,
            settings=settings,
        ).create_for_conversation(
            user,
            conversation.id,
            content="Restart recovery",
            client_message_id=f"runtime-restart-{uuid4()}",
            hpc_job_spec=spec,
        )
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
        job.slurm_job_id = "123456"
        job.state = "submitted"
        job.last_slurm_state = "SUBMITTED"
        job.submitted_at = datetime.now(UTC)
        db.flush()
        TaskStateMachine(db).transition(
            turn.task_id,
            "running",
            "task.started",
            metadata={
                "execution_backend": "hpc",
                "job_name": job.job_name,
                "slurm_job_id": "123456",
            },
        )
        db.commit()
        return {
            "task_id": turn.task_id,
            "job_id": job.id,
            "job_name": job.job_name,
            "assistant_message_id": turn.assistant_message.id,
        }


def _seed_pending_job(factory, settings, suffix="runtime-pending"):
    spec = HpcJobSpec(
        remote_workdir=f"{REMOTE_ROOT}/runs/{suffix}",
        script_path=f"{REMOTE_ROOT}/runs/{suffix}/run.sbatch",
        stdout_path=f"{REMOTE_ROOT}/runs/{suffix}/stdout.log",
        stderr_path=f"{REMOTE_ROOT}/runs/{suffix}/stderr.log",
    )
    with factory() as db:
        user = User(
            username=f"runtime-pending-{uuid4().hex}",
            display_name="Runtime Pending User",
            status="active",
        )
        db.add(user)
        db.commit()
        conversation = ConversationService(db).create(user)
        turn = HpcTaskService(
            db,
            settings=settings,
        ).create_for_conversation(
            user,
            conversation.id,
            content="Pending runtime task",
            client_message_id=f"runtime-pending-{uuid4()}",
            hpc_job_spec=spec,
        )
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
            "task_id": turn.task_id,
            "job_id": job.id,
            "job_name": job.job_name,
        }


class RestartRecoverySlurm:
    def __init__(self, job_name):
        self.job_name = job_name
        self.state = "RUNNING"
        self.cancel_calls = 0

    def submit(self, *_args, **_kwargs):
        raise AssertionError("restart recovery must not resubmit")

    def squeue(self):
        if self.state == "RUNNING":
            return [
                SlurmQueueJob(
                    job_id="123456",
                    raw_state="RUNNING",
                    state="RUNNING",
                    name=self.job_name,
                    node_list="c077",
                    elapsed="00:01:00",
                )
            ]
        return []

    def squeue_job(self, job_id):
        if self.state == "RUNNING":
            return SlurmQueueJob(
                job_id=job_id,
                raw_state="RUNNING",
                state="RUNNING",
                name=self.job_name,
                node_list="c077",
                elapsed="00:01:00",
            )
        return None

    def sacct(self, job_id):
        if self.state != "COMPLETED":
            return []
        return [
            SlurmAccounting(
                job_id=job_id,
                job_name=self.job_name,
                raw_state="COMPLETED",
                state="COMPLETED",
                exit_code_raw="0:0",
                exit_status=0,
                signal=0,
                elapsed="00:02:00",
                alloc_cpus=2,
                req_mem="1G",
                partition="256G56c",
                node_list="c077",
                start="2026-12-24T00:00:00",
                end="2026-12-24T00:02:00",
                work_dir=f"{REMOTE_ROOT}/runs/runtime-restart",
                is_step=False,
            )
        ]

    def inspect_job(self, _job_id):
        raise SlurmClientError("slurm_inspect_output_invalid")

    def cancel(self, _job_id):
        self.cancel_calls += 1
        return SshCommandResult(
            program="scancel",
            args=(_job_id,),
            stdout="",
            stderr="",
            exit_code=0,
        )


def test_runtime_restart_resumes_existing_nonterminal_job(tmp_path):
    engine, factory = _file_store(tmp_path)
    settings = _settings(tmp_path)
    try:
        seed = _seed_running_job(factory, settings)
        fake = RestartRecoverySlurm(seed["job_name"])

        first = HpcRuntime(
            settings,
            session_factory=factory,
            execution_service=HpcExecutionService(
                factory,
                settings,
                slurm_client=fake,
                owner_id="runtime-before-restart",
                mode=HpcExecutionMode.SUBMIT,
            ),
        )
        first.start()
        _wait_until(lambda: first.snapshot().poll_count >= 1)
        assert first.stop(timeout=2).state is HpcRuntimeState.STOPPED
        with factory() as db:
            task = db.get(Task, seed["task_id"])
            job = db.get(HpcJob, seed["job_id"])
            assert task is not None and job is not None
            assert task.status == "running"
            assert job.state == "running"
        assert fake.cancel_calls == 0

        fake.state = "COMPLETED"
        second = HpcRuntime(
            settings,
            session_factory=factory,
            execution_service=HpcExecutionService(
                factory,
                settings,
                slurm_client=fake,
                owner_id="runtime-after-restart",
                mode=HpcExecutionMode.SUBMIT,
            ),
        )
        second.start()
        try:
            _wait_until(
                lambda: _task_status(factory, seed["task_id"])
                == "succeeded"
            )
        finally:
            second.stop(timeout=2)

        with factory() as db:
            task = db.get(Task, seed["task_id"])
            job = db.get(HpcJob, seed["job_id"])
            message = db.get(
                ConversationMessage,
                seed["assistant_message_id"],
            )
            assert task is not None and job is not None and message is not None
            assert task.status == "succeeded"
            assert job.state == "succeeded"
            assert message.status == "completed"
        assert fake.cancel_calls == 0
    finally:
        engine.dispose()


def _task_status(factory, task_id):
    with factory() as db:
        task = db.get(Task, task_id)
        return None if task is None else task.status


def test_two_runtime_instances_compete_for_one_submission(tmp_path):
    engine, factory = _file_store(tmp_path)
    settings = _settings(tmp_path)
    try:
        spec = HpcJobSpec(
            remote_workdir=f"{REMOTE_ROOT}/runs/runtime-race",
            script_path=f"{REMOTE_ROOT}/runs/runtime-race/run.sbatch",
            stdout_path=f"{REMOTE_ROOT}/runs/runtime-race/stdout.log",
            stderr_path=f"{REMOTE_ROOT}/runs/runtime-race/stderr.log",
        )
        with factory() as db:
            user = User(
                username=f"runtime-user-{uuid4().hex}",
                display_name="Runtime User",
                status="active",
            )
            db.add(user)
            db.commit()
            conversation = ConversationService(db).create(user)
            turn = HpcTaskService(
                db,
                settings=settings,
            ).create_for_conversation(
                user,
                conversation.id,
                content="Runtime competition",
                client_message_id=f"runtime-race-{uuid4()}",
                hpc_job_spec=spec,
            )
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
            task_id = turn.task_id
            job_id = job.id
            job_name = job.job_name

        fake = BlockingSubmitSlurm(job_name)
        first = HpcRuntime(
            settings,
            session_factory=factory,
            execution_service=HpcExecutionService(
                factory,
                settings,
                slurm_client=fake,
                owner_id="runtime-race-a",
                mode=HpcExecutionMode.SUBMIT,
            ),
        )
        second = HpcRuntime(
            settings,
            session_factory=factory,
            execution_service=HpcExecutionService(
                factory,
                settings,
                slurm_client=fake,
                owner_id="runtime-race-b",
                mode=HpcExecutionMode.SUBMIT,
            ),
        )
        first.start()
        try:
            assert fake.started.wait(5)
            second.start()
            try:
                _wait_until(lambda: second.snapshot().poll_count >= 1)
                assert fake.submit_calls == 1
            finally:
                fake.release.set()
                first.stop(timeout=2)
                second.stop(timeout=2)
        finally:
            fake.release.set()
            first.stop(timeout=2)

        with factory() as db:
            task = db.get(Task, task_id)
            job = db.get(HpcJob, job_id)
            assert task is not None and job is not None
            assert task.status == "running"
            assert job.slurm_job_id == "123456"
            assert job.state in {"submitted", "pending", "running"}
        assert fake.submit_calls == 1
    finally:
        engine.dispose()
