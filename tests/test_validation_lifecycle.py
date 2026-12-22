import hashlib
import sqlite3
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, event, select
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import sessionmaker

from backend.adapters.base import AdapterResult, TaskTimedOut
from backend.adapters.mock_adapter import MockAdapter
from backend.process.ipc import SupervisorUnavailable
from backend.process.supervisor import ProcessSupervisor
from backend.services.result_validator import ResultValidator, ValidationReport
from backend.security.policy_runtime import resolve_execution_profile
from backend.services.task_service import TaskService
from backend.services.task_state_machine import append_event
from backend.settings import Settings
from backend.storage.models import (
    Base,
    Project,
    SessionRecord,
    Task,
    TaskEvent,
    User,
    Worker as WorkerRecord,
)
from backend.storage.models.base import utc_now
from backend.workers.scheduler import ExecutionClaim, Scheduler
from backend.workers.worker import (
    PendingFinalization,
    ValidationSpecInvalid,
    ValidationSpecStorageTransient,
    ValidationSpecStorageUnavailable,
    Worker,
)

MOCK_RUNTIME_PROFILE = resolve_execution_profile(
    Settings(app_env="test", worker_adapter="mock")
)


@pytest.fixture
def file_store(tmp_path):
    engine = create_engine(
        f"sqlite:///{(tmp_path / 'validation-lifecycle.sqlite3').as_posix()}",
        connect_args={"check_same_thread": False},
    )

    @event.listens_for(engine, "connect")
    def configure_sqlite(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("PRAGMA busy_timeout=5000")

    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, expire_on_commit=False, autoflush=False)
    yield engine, factory
    engine.dispose()


def make_worker(factory, worker_id, **kwargs):
    settings = Settings(worker_heartbeat_interval=0.1, worker_stale_after=1)
    kwargs.setdefault(
        "adapter", MockAdapter(progress_interval=settings.worker_progress_interval)
    )
    return Worker(
        factory,
        settings,
        process_supervisor=ProcessSupervisor(),
        worker_id=worker_id,
        **kwargs,
    )


def add_task(factory, *, description="Task", spec=None, status="queued"):
    with factory() as db:
        user = User(username=f"u-{uuid4().hex}", display_name="t", status="active")
        project = Project(
            owner=user,
            name=f"p-{uuid4().hex[:8]}",
            root_path="D:/RemoteAgent/projects/x",
            project_type="managed",
            status="active",
        )
        remote_session = SessionRecord(user=user, project=project, status="active", title="t")
        db.add_all([user, project, remote_session])
        db.flush()
        task = TaskService(
            db,
            Settings(app_env="test", worker_adapter="mock"),
        ).create_registered_mock_task(
            user,
            project_id=project.id,
            session_id=remote_session.id,
            task_type="mock",
            description=description,
            priority=5,
            timeout_seconds=None,
        )
        if status != "queued":
            task.status = status
        if spec is not None:
            append_event(db, task, "task.validation_spec", metadata=spec)
        db.commit()
        return task.id, user.id, project.id, remote_session.id


def normalized_spec(rules):
    return ResultValidator().validate_spec({"version": 1, "mode": "all", "rules": rules})


def seed_running(factory, worker_id, instance_id, *, stop_confirmed=False, extra_events=()):
    with factory() as db:
        user = User(username=f"u-{uuid4().hex}", display_name="t", status="active")
        project = Project(
            owner=user,
            name=f"p-{uuid4().hex[:8]}",
            root_path="D:/RemoteAgent/projects/x",
            project_type="managed",
            status="active",
        )
        remote_session = SessionRecord(user=user, project=project, status="active", title="t")
        task = Task(
            user=user,
            project=project,
            session=remote_session,
            task_type="mock",
            description="running task",
            priority=5,
            timeout_seconds=None,
            status="running",
            queued_at=utc_now(),
            started_at=utc_now(),
            policy_decision_required=False,
        )
        db.add_all([user, project, remote_session, task])
        db.flush()
        execution_id = uuid4()
        job_id = uuid4()
        events = [
            TaskEvent(
                task_id=task.id,
                sequence=1,
                event_type="execution.created",
                metadata_json={
                    "execution_id": str(execution_id),
                    "job_id": str(job_id),
                    "worker_id": worker_id,
                    "worker_instance_id": str(instance_id),
                },
                created_at=utc_now(),
            )
        ]
        sequence = 2
        if stop_confirmed:
            events.append(
                TaskEvent(
                    task_id=task.id,
                    sequence=sequence,
                    event_type="process.stop_confirmed",
                    metadata_json={
                        "execution_id": str(execution_id),
                        "job_id": str(job_id),
                        "reason": "execution_finished",
                    },
                    created_at=utc_now(),
                )
            )
            sequence += 1
        for event_type, metadata in extra_events:
            events.append(
                TaskEvent(
                    task_id=task.id,
                    sequence=sequence,
                    event_type=event_type,
                    metadata_json=metadata,
                    created_at=utc_now(),
                )
            )
            sequence += 1
        db.add_all(events)
        db.add(
            WorkerRecord(
                worker_id=worker_id,
                instance_id=instance_id,
                process_id=1234,
                process_started_at=utc_now(),
                status="running",
                current_task_id=task.id,
                last_heartbeat=utc_now(),
            )
        )
        db.commit()
        return task.id, execution_id, job_id


class FixedAdapter(MockAdapter):
    def __init__(self, result):
        self.result = result
        self.calls = 0

    def execute(self, _task, *, emit, cancellation_requested, process_supervisor):
        self.calls += 1
        return self.result


class TimedOutAdapter(MockAdapter):
    def execute(self, _task, *, emit, cancellation_requested, process_supervisor):
        raise TaskTimedOut("mock timeout")


class FailingCloseSupervisor:
    def active_processes(self):
        return 0

    def close(self):
        raise SupervisorUnavailable("simulated supervisor outage")


def task_events(factory, task_id, event_type):
    with factory() as db:
        return list(
            db.scalars(
                select(TaskEvent)
                .where(
                    TaskEvent.task_id == task_id,
                    TaskEvent.event_type == event_type,
                )
                .order_by(TaskEvent.sequence)
            )
        )


def run_once_with(worker):
    worker.start()
    try:
        return worker.run_once()
    finally:
        worker.stop()
        worker._shutdown()


def test_legacy_task_without_validation_succeeds(file_store):
    _engine, factory = file_store
    task_id, *_ = add_task(factory)
    worker = make_worker(
        factory,
        f"legacy-{uuid4().hex}",
        adapter=FixedAdapter(AdapterResult(True, "done", exit_code=0)),
    )
    assert run_once_with(worker) is True
    with factory() as db:
        assert db.get(Task, task_id).status == "succeeded"
    assert task_events(factory, task_id, "task.validation_report") == []
    execution_events = task_events(factory, task_id, "task.execution_result")
    assert len(execution_events) == 1
    assert execution_events[0].metadata_json["succeeded"] is True
    assert execution_events[0].metadata_json["final_answer_digest"] is None


def test_validation_pass_succeeds_and_persists_report(file_store):
    _engine, factory = file_store
    spec = normalized_spec([{"id": "probe_id", "type": "contains", "value": "RA-2026-001"}])
    task_id, *_ = add_task(factory, spec=spec)
    answer = "Probe ID is RA-2026-001"
    adapter = FixedAdapter(
        AdapterResult(True, answer, exit_code=0, final_answer=answer)
    )
    worker = make_worker(
        factory,
        f"pass-{uuid4().hex}",
        adapter=adapter,
    )
    assert run_once_with(worker) is True
    assert adapter.calls == 1
    with factory() as db:
        assert db.get(Task, task_id).status == "succeeded"

    report = task_events(factory, task_id, "task.validation_report")
    assert len(report) == 1
    metadata = report[0].metadata_json
    assert metadata["validation_status"] == "passed"
    assert metadata["validator_version"] == "r5-1"
    assert metadata["error_code"] is None
    assert metadata["answer_digest"] == "sha256:" + hashlib.sha256(answer.encode("utf-8")).hexdigest()
    assert answer not in str(metadata)

    execution = task_events(factory, task_id, "task.execution_result")
    assert len(execution) == 1
    assert execution[0].metadata_json["final_answer_digest"].startswith("sha256:")
    assert answer not in str(execution[0].metadata_json)


def test_contains_mismatch_fails(file_store):
    _engine, factory = file_store
    spec = normalized_spec([{"id": "probe_id", "type": "contains", "value": "RA-2026-001"}])
    task_id, *_ = add_task(factory, spec=spec)
    answer = "nothing useful"
    worker = make_worker(
        factory,
        f"mismatch-{uuid4().hex}",
        adapter=FixedAdapter(
            AdapterResult(True, answer, exit_code=0, final_answer=answer)
        ),
    )
    assert run_once_with(worker) is True
    with factory() as db:
        task = db.get(Task, task_id)
        assert task.status == "failed"
        assert task.exit_code == 0
        assert "required text not found" in task.error_message
    report = task_events(factory, task_id, "task.validation_report")
    assert len(report) == 1
    assert report[0].metadata_json["validation_status"] == "failed"


def test_json_validation_failure(file_store):
    _engine, factory = file_store
    spec = normalized_spec(
        [
            {
                "id": "json_result",
                "type": "json",
                "required_fields": ["probe_value"],
                "expected_values": {"probe_value": 42},
                "allow_extra_fields": False,
            }
        ]
    )
    task_id, *_ = add_task(factory, spec=spec)
    answer = '{"probe_value": 43}'
    worker = make_worker(
        factory,
        f"json-fail-{uuid4().hex}",
        adapter=FixedAdapter(
            AdapterResult(True, answer, exit_code=0, final_answer=answer)
        ),
    )
    assert run_once_with(worker) is True
    with factory() as db:
        assert db.get(Task, task_id).status == "failed"
    report = task_events(factory, task_id, "task.validation_report")
    assert report[0].metadata_json["validation_status"] == "failed"
    assert report[0].metadata_json["rule_results"][0]["status"] == "failed"


def test_validator_internal_exception_fails_closed(file_store, monkeypatch):
    _engine, factory = file_store
    spec = normalized_spec([{"id": "a", "type": "contains", "value": "x"}])
    task_id, *_ = add_task(factory, spec=spec)

    class ExplodingValidator(ResultValidator):
        def validate(self, spec, *, final_answer, final_answer_truncated=False):
            raise RuntimeError("boom")

    worker = make_worker(
        factory,
        f"validator-error-{uuid4().hex}",
        adapter=FixedAdapter(
            AdapterResult(True, "x", exit_code=0, final_answer="x")
        ),
        validator=ExplodingValidator(),
    )
    assert run_once_with(worker) is True
    with factory() as db:
        assert db.get(Task, task_id).status == "failed"
    report = task_events(factory, task_id, "task.validation_report")
    assert report[0].metadata_json["validation_status"] == "error"
    assert report[0].metadata_json["error_code"] == "validator_error"


def test_missing_final_answer_fails(file_store):
    _engine, factory = file_store
    spec = normalized_spec([{"id": "a", "type": "contains", "value": "x"}])
    task_id, *_ = add_task(factory, spec=spec)
    worker = make_worker(
        factory,
        f"missing-answer-{uuid4().hex}",
        adapter=FixedAdapter(AdapterResult(True, "done", exit_code=0)),
    )
    assert run_once_with(worker) is True
    with factory() as db:
        assert db.get(Task, task_id).status == "failed"
    report = task_events(factory, task_id, "task.validation_report")
    assert report[0].metadata_json["validation_status"] == "failed"
    assert report[0].metadata_json["answer_digest"] is None


def test_truncated_final_answer_fails(file_store):
    _engine, factory = file_store
    spec = normalized_spec([{"id": "a", "type": "contains", "value": "x"}])
    task_id, *_ = add_task(factory, spec=spec)
    worker = make_worker(
        factory,
        f"truncated-{uuid4().hex}",
        adapter=FixedAdapter(
            AdapterResult(True, "done", exit_code=0, final_answer="x", final_answer_truncated=True)
        ),
    )
    assert run_once_with(worker) is True
    with factory() as db:
        assert db.get(Task, task_id).status == "failed"
    report = task_events(factory, task_id, "task.validation_report")
    assert report[0].metadata_json["validation_status"] == "failed"
    execution = task_events(factory, task_id, "task.execution_result")
    assert execution[0].metadata_json["final_answer_truncated"] is True


def test_execution_failure_skips_validation(file_store):
    _engine, factory = file_store
    spec = normalized_spec([{"id": "a", "type": "contains", "value": "x"}])
    task_id, *_ = add_task(factory, spec=spec)
    worker = make_worker(
        factory,
        f"exec-failure-{uuid4().hex}",
        adapter=FixedAdapter(
            AdapterResult(False, "boom", exit_code=1, error_message="boom")
        ),
    )
    assert run_once_with(worker) is True
    with factory() as db:
        task = db.get(Task, task_id)
        assert task.status == "failed"
        assert task.error_message == "boom"
    assert task_events(factory, task_id, "task.validation_report") == []
    execution = task_events(factory, task_id, "task.execution_result")
    assert len(execution) == 1
    assert execution[0].metadata_json["succeeded"] is False


def test_supervisor_unavailable_runs_no_validation_and_retains_lock(file_store):
    _engine, factory = file_store
    spec = normalized_spec([{"id": "a", "type": "contains", "value": "x"}])
    task_id, *_ = add_task(factory, spec=spec)
    worker = Worker(
        factory,
        Settings(worker_heartbeat_interval=0.1, worker_stale_after=1),
        process_supervisor=FailingCloseSupervisor(),
        worker_id=f"supervisor-down-{uuid4().hex}",
        adapter=FixedAdapter(
            AdapterResult(True, "done", exit_code=0, final_answer="x")
        ),
    )
    worker.start()
    try:
        assert worker.run_once() is True
    finally:
        worker.stop()
        worker._shutdown()
    with factory() as db:
        assert db.get(Task, task_id).status == "running"
        record = db.scalar(select(WorkerRecord).where(WorkerRecord.worker_id == worker.worker_id))
        assert record.current_task_id == task_id
    assert task_events(factory, task_id, "task.validation_report") == []
    assert task_events(factory, task_id, "task.execution_result") == []


def test_finish_requires_stop_confirmed_before_persisting_report(file_store):
    _engine, factory = file_store
    worker_id = f"remote-{uuid4().hex}"
    worker = make_worker(factory, worker_id)
    task_id, execution_id, job_id = seed_running(
        factory, worker_id, worker.instance_id, stop_confirmed=False
    )
    worker._remote_supervisor = True
    report = ValidationReport(
        status="passed",
        validator_version="r5-1",
        rule_results=[],
        answer_digest=None,
    )
    with pytest.raises(RuntimeError, match="durable process.stop_confirmed"):
        worker._finish(
            task_id,
            "succeeded",
            "task.succeeded",
            content="done",
            claim=ExecutionClaim(task_id, execution_id, job_id),
            execution_result=AdapterResult(True, "done", exit_code=0, final_answer="x"),
            validation_report=report,
        )
    with factory() as db:
        assert db.get(Task, task_id).status == "running"
        record = db.scalar(select(WorkerRecord).where(WorkerRecord.worker_id == worker_id))
        assert record.current_task_id == task_id
    assert task_events(factory, task_id, "task.execution_result") == []
    assert task_events(factory, task_id, "task.validation_report") == []


def test_finalization_transaction_failure_rolls_back_events_and_lock(file_store):
    engine, factory = file_store
    worker_id = f"tx-fail-{uuid4().hex}"
    worker = make_worker(factory, worker_id)
    task_id, execution_id, job_id = seed_running(
        factory, worker_id, worker.instance_id, stop_confirmed=True
    )
    worker._remote_supervisor = True

    def fail_terminal_event_insert(_connection, _cursor, statement, _parameters, _context, _many):
        if statement.lstrip().upper().startswith("INSERT INTO TASK_EVENTS"):
            raise sqlite3.OperationalError("injected terminal event write failure")

    event.listen(engine, "before_cursor_execute", fail_terminal_event_insert)
    try:
        with pytest.raises(OperationalError, match="injected terminal event write failure"):
            worker._finish(
                task_id,
                "succeeded",
                "task.succeeded",
                content="done",
                claim=ExecutionClaim(task_id, execution_id, job_id),
                execution_result=AdapterResult(True, "done", exit_code=0, final_answer="x"),
                validation_report=ValidationReport(
                    status="passed",
                    validator_version="r5-1",
                    rule_results=[],
                    answer_digest=None,
                ),
            )
    finally:
        event.remove(engine, "before_cursor_execute", fail_terminal_event_insert)

    with factory() as db:
        assert db.get(Task, task_id).status == "running"
        record = db.scalar(select(WorkerRecord).where(WorkerRecord.worker_id == worker_id))
        assert record.current_task_id == task_id
    assert task_events(factory, task_id, "task.execution_result") == []
    assert task_events(factory, task_id, "task.validation_report") == []
    assert task_events(factory, task_id, "task.succeeded") == []


def test_finish_retries_transient_database_error_without_rerunning_adapter(file_store):
    engine, factory = file_store
    worker_id = f"retry-{uuid4().hex}"
    worker = make_worker(factory, worker_id)
    task_id, execution_id, job_id = seed_running(
        factory, worker_id, worker.instance_id, stop_confirmed=True
    )
    worker._remote_supervisor = True
    failures = {"count": 0}

    def fail_once(_connection, _cursor, statement, _parameters, _context, _many):
        if statement.lstrip().upper().startswith("INSERT INTO TASK_EVENTS"):
            if failures["count"] == 0:
                failures["count"] += 1
                raise sqlite3.OperationalError("transient busy")

    event.listen(engine, "before_cursor_execute", fail_once)
    try:
        worker._finish_with_retry(
            task_id=task_id,
            status="succeeded",
            event_type="task.succeeded",
            content="done",
            claim=ExecutionClaim(task_id, execution_id, job_id),
            execution_result=AdapterResult(True, "done", exit_code=0, final_answer="x"),
            validation_report=ValidationReport(
                status="passed",
                validator_version="r5-1",
                rule_results=[],
                answer_digest=None,
            ),
        )
    finally:
        event.remove(engine, "before_cursor_execute", fail_once)
    assert failures["count"] == 1
    with factory() as db:
        assert db.get(Task, task_id).status == "succeeded"
    assert len(task_events(factory, task_id, "task.execution_result")) == 1
    assert len(task_events(factory, task_id, "task.validation_report")) == 1
    assert len(task_events(factory, task_id, "task.succeeded")) == 1


def test_cancel_requested_wins_over_passed_validation(file_store):
    _engine, factory = file_store
    spec = normalized_spec([{"id": "a", "type": "contains", "value": "x"}])
    task_id, user_id, _project_id, _session_id = add_task(factory, spec=spec)
    with factory() as db:
        append_event(db, db.get(Task, task_id), "task.cancel_requested", "cancel")
        db.commit()
    worker = make_worker(
        factory,
        f"cancel-win-{uuid4().hex}",
        adapter=FixedAdapter(
            AdapterResult(True, "done", exit_code=0, final_answer="x")
        ),
    )
    assert run_once_with(worker) is True
    with factory() as db:
        assert db.get(Task, task_id).status == "cancelled"
    report = task_events(factory, task_id, "task.validation_report")
    assert len(report) == 1
    assert report[0].metadata_json["validation_status"] == "passed"
    assert len(task_events(factory, task_id, "task.cancelled")) == 1


def test_timeout_skips_validation(file_store):
    _engine, factory = file_store
    spec = normalized_spec([{"id": "a", "type": "contains", "value": "x"}])
    task_id, *_ = add_task(factory, spec=spec)
    worker = make_worker(
        factory,
        f"timeout-{uuid4().hex}",
        adapter=TimedOutAdapter(),
    )
    assert run_once_with(worker) is True
    with factory() as db:
        assert db.get(Task, task_id).status == "timed_out"
    assert task_events(factory, task_id, "task.validation_report") == []
    assert task_events(factory, task_id, "task.execution_result") == []


def test_multiple_validation_spec_events_fail_closed(file_store):
    _engine, factory = file_store
    spec = normalized_spec([{"id": "a", "type": "contains", "value": "x"}])
    task_id, *_ = add_task(factory, spec=spec)
    with factory() as db:
        task = db.get(Task, task_id)
        append_event(db, task, "task.validation_spec", metadata=spec)
        db.commit()
    worker = make_worker(
        factory,
        f"multi-spec-{uuid4().hex}",
        adapter=FixedAdapter(
            AdapterResult(True, "done", exit_code=0, final_answer="x")
        ),
    )
    assert run_once_with(worker) is True
    with factory() as db:
        assert db.get(Task, task_id).status == "failed"
    report = task_events(factory, task_id, "task.validation_report")
    assert report[-1].metadata_json["validation_status"] == "error"
    assert report[-1].metadata_json["error_code"] == "spec_invalid"


def test_finish_is_idempotent_after_success(file_store):
    _engine, factory = file_store
    spec = normalized_spec([{"id": "a", "type": "contains", "value": "x"}])
    task_id, *_ = add_task(factory, spec=spec)
    worker = make_worker(
        factory,
        f"idempotent-{uuid4().hex}",
        adapter=FixedAdapter(
            AdapterResult(True, "done", exit_code=0, final_answer="x")
        ),
    )
    assert run_once_with(worker) is True

    claim = ExecutionClaim(
        task_id,
        uuid4(),
        uuid4(),
    )
    # A conflicting terminal write is a no-op and must not duplicate events.
    worker._finish(
        task_id,
        "succeeded",
        "task.succeeded",
        content="duplicate",
        claim=claim,
    )
    assert len(task_events(factory, task_id, "task.succeeded")) == 1
    assert len(task_events(factory, task_id, "task.execution_result")) == 1
    assert len(task_events(factory, task_id, "task.validation_report")) == 1


class ExplodingSession:
    def __init__(self, exc):
        self.exc = exc

    def __enter__(self):
        raise self.exc

    def __exit__(self, *_args):
        return False


def sqlalchemy_operational_error(busy):
    orig = sqlite3.OperationalError("injected database error")
    if busy:
        orig.sqlite_errorcode = sqlite3.SQLITE_BUSY
    return OperationalError("SELECT task_events", None, orig)


def test_pending_cleared_after_success(file_store):
    _engine, factory = file_store
    spec = normalized_spec([{"id": "a", "type": "contains", "value": "x"}])
    task_id, *_ = add_task(factory, spec=spec)
    worker = make_worker(
        factory,
        f"pending-clear-{uuid4().hex}",
        adapter=FixedAdapter(AdapterResult(True, "done", exit_code=0, final_answer="x")),
    )
    assert run_once_with(worker) is True
    assert worker._pending_finalization is None
    with factory() as db:
        assert db.get(Task, task_id).status == "succeeded"


def test_pending_survives_finish_exhaustion_and_resumes(file_store):
    engine, factory = file_store
    spec = normalized_spec([{"id": "a", "type": "contains", "value": "x"}])
    task_id, *_ = add_task(factory, spec=spec)
    adapter = FixedAdapter(AdapterResult(True, "done", exit_code=0, final_answer="x"))
    worker = make_worker(
        factory,
        f"pending-exhaust-{uuid4().hex}",
        adapter=adapter,
    )
    worker.start()
    try:
        with factory() as db:
            claim = Scheduler(
                db, runtime_profile=MOCK_RUNTIME_PROFILE
            ).claim_next(worker.worker_id, worker.instance_id)
        assert claim is not None

        failures = {"count": 0}

        def fail_all_events(_connection, _cursor, statement, _parameters, _context, _many):
            if statement.lstrip().upper().startswith("INSERT INTO TASK_EVENTS"):
                failures["count"] += 1
                raise sqlite3.OperationalError("injected persistent event write failure")

        event.listen(engine, "before_cursor_execute", fail_all_events)
        try:
            with pytest.raises(OperationalError):
                worker._execute(claim)
        finally:
            event.remove(engine, "before_cursor_execute", fail_all_events)

        assert failures["count"] == 3
        assert worker._pending_finalization is not None
        assert worker._pending_finalization.claim == claim
        assert worker._pending_finalization.result.final_answer == "x"
        assert worker._pending_finalization.validation_resolved is True
        with factory() as db:
            assert db.get(Task, task_id).status == "running"
            record = db.scalar(
                select(WorkerRecord).where(WorkerRecord.worker_id == worker.worker_id)
            )
            assert record.current_task_id == task_id
        assert task_events(factory, task_id, "task.interrupted") == []

        # The database recovers; run_once must resume pending, not enter recovery.
        assert worker.run_once() is True
        assert adapter.calls == 1
        assert worker._pending_finalization is None
        with factory() as db:
            task = db.get(Task, task_id)
            assert task.status == "succeeded"
            assert task.final_answer == "x"
            assert task.final_answer_truncated is False
            record = db.scalar(
                select(WorkerRecord).where(WorkerRecord.worker_id == worker.worker_id)
            )
            assert record.current_task_id is None
        assert len(task_events(factory, task_id, "task.execution_result")) == 1
        assert len(task_events(factory, task_id, "task.validation_report")) == 1
        assert task_events(factory, task_id, "task.interrupted") == []
    finally:
        worker.stop()
        worker._shutdown()


def test_validation_spec_read_error_classification(file_store, monkeypatch):
    _engine, factory = file_store
    worker = make_worker(factory, f"read-err-{uuid4().hex}")

    monkeypatch.setattr(
        worker, "session_factory", lambda: ExplodingSession(sqlalchemy_operational_error(busy=True))
    )
    with pytest.raises(ValidationSpecStorageTransient):
        worker._load_validation_spec(uuid4())

    monkeypatch.setattr(
        worker, "session_factory", lambda: ExplodingSession(sqlalchemy_operational_error(busy=False))
    )
    with pytest.raises(ValidationSpecStorageUnavailable):
        worker._load_validation_spec(uuid4())

    monkeypatch.setattr(
        worker, "session_factory", lambda: ExplodingSession(RuntimeError("session gone"))
    )
    with pytest.raises(ValidationSpecStorageUnavailable):
        worker._load_validation_spec(uuid4())


def test_storage_error_keeps_pending_unresolved(file_store, monkeypatch):
    _engine, factory = file_store
    worker = make_worker(factory, f"storage-pending-{uuid4().hex}")
    pending = PendingFinalization(
        claim=ExecutionClaim(uuid4(), uuid4(), uuid4()),
        result=AdapterResult(True, "done", exit_code=0, final_answer="x"),
    )
    monkeypatch.setattr(
        worker, "session_factory", lambda: ExplodingSession(sqlalchemy_operational_error(busy=True))
    )
    with pytest.raises(ValidationSpecStorageTransient):
        worker._attempt_pending_finalization(pending)
    assert pending.validation_resolved is False
    assert pending.report is None


def test_invalid_persisted_spec_fails_closed(file_store):
    _engine, factory = file_store
    task_id, *_ = add_task(factory)
    with factory() as db:
        task = db.get(Task, task_id)
        append_event(
            db,
            task,
            "task.validation_spec",
            metadata={
                "version": 2,
                "mode": "all",
                "rules": [{"id": "a", "type": "contains", "value": "x"}],
            },
        )
        db.commit()
    worker = make_worker(
        factory,
        f"invalid-persisted-{uuid4().hex}",
        adapter=FixedAdapter(AdapterResult(True, "done", exit_code=0, final_answer="x")),
    )
    assert run_once_with(worker) is True
    with factory() as db:
        assert db.get(Task, task_id).status == "failed"
    report = task_events(factory, task_id, "task.validation_report")
    assert report[-1].metadata_json["validation_status"] == "error"
    assert report[-1].metadata_json["error_code"] == "spec_invalid"


def test_persisted_file_absent_spec_fails_closed(file_store):
    _engine, factory = file_store
    task_id, *_ = add_task(factory)
    with factory() as db:
        task = db.get(Task, task_id)
        append_event(
            db,
            task,
            "task.validation_spec",
            metadata={
                "version": 1,
                "mode": "all",
                "rules": [{"id": "f", "type": "file_absent", "path": "tmp.txt"}],
            },
        )
        db.commit()
    worker = make_worker(
        factory,
        f"persisted-file-absent-{uuid4().hex}",
        adapter=FixedAdapter(AdapterResult(True, "done", exit_code=0, final_answer="x")),
    )
    assert run_once_with(worker) is True
    with factory() as db:
        assert db.get(Task, task_id).status == "failed"
    report = task_events(factory, task_id, "task.validation_report")
    assert report[-1].metadata_json["validation_status"] == "error"
    assert report[-1].metadata_json["error_code"] == "spec_invalid"


def test_manual_review_blocks_pending_finalization(file_store):
    _engine, factory = file_store
    worker_id = f"mr-pending-{uuid4().hex}"
    worker = make_worker(factory, worker_id)
    task_id, execution_id, job_id = seed_running(
        factory,
        worker_id,
        worker.instance_id,
        stop_confirmed=True,
    )
    with factory() as db:
        db.add(
            TaskEvent(
                task_id=task_id,
                sequence=3,
                event_type="recovery.manual_review_required",
                metadata_json={
                    "execution_id": str(execution_id),
                    "job_id": str(job_id),
                },
                created_at=utc_now(),
            )
        )
        db.commit()
    worker._remote_supervisor = True
    worker._pending_finalization = PendingFinalization(
        claim=ExecutionClaim(task_id, execution_id, job_id),
        result=AdapterResult(True, "done", exit_code=0, final_answer="x"),
        report=ValidationReport(
            status="passed",
            validator_version="r5-1",
            rule_results=[],
            answer_digest=None,
        ),
        validation_resolved=True,
    )
    assert worker._resume_pending_finalization() is False
    assert worker._pending_finalization is not None
    with factory() as db:
        assert db.get(Task, task_id).status == "running"
        record = db.scalar(select(WorkerRecord).where(WorkerRecord.worker_id == worker_id))
        assert record.current_task_id == task_id
    assert task_events(factory, task_id, "task.validation_report") == []


def test_wrong_execution_identity_blocks_pending(file_store):
    _engine, factory = file_store
    worker_id = f"wrong-pending-{uuid4().hex}"
    worker = make_worker(factory, worker_id)
    task_id, execution_id, job_id = seed_running(
        factory, worker_id, worker.instance_id, stop_confirmed=True
    )
    worker._remote_supervisor = True
    worker._pending_finalization = PendingFinalization(
        claim=ExecutionClaim(task_id, uuid4(), uuid4()),
        result=AdapterResult(True, "done", exit_code=0, final_answer="x"),
        report=ValidationReport(
            status="passed",
            validator_version="r5-1",
            rule_results=[],
            answer_digest=None,
        ),
        validation_resolved=True,
    )
    assert worker._resume_pending_finalization() is False
    assert worker._pending_finalization is not None
    with factory() as db:
        assert db.get(Task, task_id).status == "running"


def test_file_rule_worker_integration(file_store, tmp_path):
    _engine, factory = file_store
    root = tmp_path / "project"
    root.mkdir()
    (root / "report.txt").write_text("x", encoding="utf-8")
    spec = normalized_spec([{"id": "f", "type": "file_exists", "path": "report.txt"}])
    task_id, *_ = add_task(factory, spec=spec)
    with factory() as db:
        task = db.get(Task, task_id)
        project = db.get(Project, task.project_id)
        project.root_path = str(root)
        db.commit()

    worker = make_worker(
        factory,
        f"file-rule-{uuid4().hex}",
        adapter=FixedAdapter(AdapterResult(True, "done", exit_code=0, final_answer="x")),
    )
    assert run_once_with(worker) is True
    with factory() as db:
        assert db.get(Task, task_id).status == "succeeded"
    report = task_events(factory, task_id, "task.validation_report")
    assert report[-1].metadata_json["validation_status"] == "passed"


def test_file_rule_failure_fails_task(file_store, tmp_path):
    _engine, factory = file_store
    root = tmp_path / "project"
    root.mkdir()
    spec = normalized_spec([{"id": "f", "type": "file_exists", "path": "missing.txt"}])
    task_id, *_ = add_task(factory, spec=spec)
    with factory() as db:
        task = db.get(Task, task_id)
        project = db.get(Project, task.project_id)
        project.root_path = str(root)
        db.commit()

    worker = make_worker(
        factory,
        f"file-rule-fail-{uuid4().hex}",
        adapter=FixedAdapter(AdapterResult(True, "done", exit_code=0, final_answer="x")),
    )
    assert run_once_with(worker) is True
    with factory() as db:
        assert db.get(Task, task_id).status == "failed"
    report = task_events(factory, task_id, "task.validation_report")
    assert report[-1].metadata_json["validation_status"] == "failed"
    assert report[-1].metadata_json["rule_results"][0]["reason"] == "required file does not exist"
