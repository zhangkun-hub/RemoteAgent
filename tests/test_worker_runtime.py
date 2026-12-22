import json
import asyncio
import os
import signal
import subprocess
import sys
import threading
import time
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from uuid import UUID, uuid4

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import create_engine, event, select, update
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import sessionmaker

from backend.adapters.base import AdapterResult
from backend.adapters.mock_adapter import MockAdapter
from backend.services.approval_service import ApprovalService
from backend.services.db import transaction
from backend.services.errors import DomainError
from backend.services.task_service import TaskService
from backend.services.task_state_machine import TaskStateMachine, append_event
from backend.process.supervisor import ProcessSupervisor
from backend.security.policy_runtime import resolve_execution_profile
from backend.process.identity import process_identity_matches, process_started_at
from backend.process.ipc import NamedPipe, SupervisorClient, SupervisorNotReady, SupervisorUnavailable
from backend.settings import Settings
from backend.storage.models import Approval, Project, SessionRecord, Task, TaskEvent, User, Worker as WorkerRecord
from backend.storage.models.base import utc_now
from backend.workers.recovery import WorkerRecovery
from backend.workers.scheduler import ExecutionClaim, Scheduler
from backend.workers.worker import Worker

MOCK_RUNTIME_PROFILE = resolve_execution_profile(
    Settings(app_env="test", worker_adapter="mock")
)


def make_worker(factory, settings, worker_id, **kwargs):
    # Unit tests use an in-process controller; Named Pipe behavior is tested
    # with an independent Supervisor process in Windows integration tests.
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


def test_worker_retains_ownership_and_does_not_reclaim_after_supervisor_outage(file_store):
    _engine, factory = file_store
    task_id, *_ = add_task(factory)

    class UnavailableAdapter(MockAdapter):
        def execute(self, _task, *, emit, cancellation_requested, process_supervisor):
            raise SupervisorUnavailable("simulated supervisor outage during execution")

    worker = make_worker(
        factory,
        Settings(worker_heartbeat_interval=0.1, worker_stale_after=1),
        f"retain-{uuid4().hex}",
        adapter=UnavailableAdapter(),
    )
    worker.start()
    try:
        assert worker.run_once() is True
        with factory() as db:
            assert db.get(Task, task_id).status == "running"
            record = db.scalar(select(WorkerRecord).where(WorkerRecord.worker_id == worker.worker_id))
            assert record.current_task_id == task_id

        # A second run_once must not claim a new task and must not crash.
        assert worker.run_once() is False
        with factory() as db:
            assert db.get(Task, task_id).status == "running"
            record = db.scalar(select(WorkerRecord).where(WorkerRecord.worker_id == worker.worker_id))
            assert record.current_task_id == task_id
    finally:
        worker.stop()
        worker._shutdown()


@pytest.fixture
def file_store(tmp_path):
    engine = create_engine(
        f"sqlite:///{(tmp_path / 'worker-runtime.sqlite3').as_posix()}",
        connect_args={"check_same_thread": False},
    )

    @event.listens_for(engine, "connect")
    def configure_sqlite(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("PRAGMA busy_timeout=5000")

    from backend.storage.models import Base

    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, expire_on_commit=False, autoflush=False)
    yield engine, factory
    engine.dispose()


def add_task(
    factory,
    *,
    project_name="project-a",
    description="Task",
    priority=5,
    timeout=None,
    approval=False,
    shared_context=None,
):
    with factory() as db:
        if shared_context is None:
            user = User(username=f"user-{uuid4().hex}", display_name="Worker test", status="active")
            project = Project(
                owner=user,
                name=f"{project_name}-{uuid4().hex[:8]}",
                root_path=f"D:/RemoteAgent/projects/{uuid4().hex}",
                project_type="managed",
                status="active",
            )
            remote_session = SessionRecord(user=user, project=project, status="active", title="test")
            db.add_all([user, project, remote_session])
            db.flush()
        else:
            user_id, project_id, session_id = shared_context
            user = db.get(User, user_id)
            project = db.get(Project, project_id)
            remote_session = db.get(SessionRecord, session_id)
        if approval:
            task = TaskService(
                db,
                Settings(
                    app_env="development",
                    worker_adapter="codex",
                ),
            ).create(
                user,
                project_id=project.id,
                session_id=remote_session.id,
                agent_type="codex",
                task_type="mock",
                description=description,
                priority=priority,
                timeout_seconds=timeout,
            )
        else:
            task = TaskService(
                db,
                Settings(app_env="test", worker_adapter="mock"),
            ).create_registered_mock_task(
                user,
                project_id=project.id,
                session_id=remote_session.id,
                task_type="mock",
                description=description,
                priority=priority,
                timeout_seconds=timeout,
            )
        db.commit()
        return task.id, user.id, project.id, remote_session.id


def add_worker(factory, worker_id):
    instance_id = uuid4()
    with factory.begin() as db:
        db.add(
            WorkerRecord(
                worker_id=worker_id,
                instance_id=instance_id,
                status="idle",
                process_id=None,
                process_started_at=None,
                last_heartbeat=utc_now(),
            )
        )
    return instance_id


def test_worker_registers_heartbeats_executes_and_stops(file_store):
    _engine, factory = file_store
    task_id, _user_id, _project_id, _session_id = add_task(
        factory,
        description=json.dumps({"mode": "success", "duration_seconds": 0.12, "message": "done"}),
    )
    settings = Settings(worker_heartbeat_interval=0.05, worker_stale_after=0.5, worker_progress_interval=0.03)
    worker = make_worker(factory, settings, f"test-{uuid4().hex}")
    worker.start()
    with factory() as db:
        before = db.scalar(select(WorkerRecord).where(WorkerRecord.worker_id == worker.worker_id)).last_heartbeat
    time.sleep(0.08)
    with factory() as db:
        after = db.scalar(select(WorkerRecord).where(WorkerRecord.worker_id == worker.worker_id)).last_heartbeat
    assert after >= before
    assert worker.run_once() is True
    with factory() as db:
        task = db.get(Task, task_id)
        record = db.scalar(select(WorkerRecord).where(WorkerRecord.worker_id == worker.worker_id))
        events = list(db.scalars(select(TaskEvent).where(TaskEvent.task_id == task_id).order_by(TaskEvent.sequence)))
        assert task.status == "succeeded" and task.result_summary == "done"
        assert record.current_task_id is None and record.status == "idle"
        assert [item.sequence for item in events] == list(range(1, len(events) + 1))
        assert "task.started" in [item.event_type for item in events]
        assert "task.succeeded" == events[-1].event_type
        assert any(item.event_type == "task.progress" for item in events)
    worker.stop()
    worker._shutdown()
    with factory() as db:
        assert db.scalar(select(WorkerRecord).where(WorkerRecord.worker_id == worker.worker_id)).status == "stopped"


@pytest.mark.parametrize(
    ("adapter_answer", "adapter_truncated", "expected_answer", "expected_truncated"),
    [
        ("complete persisted answer", False, "complete persisted answer", False),
        (None, False, None, False),
        ("", False, "", False),
        ("already capped", True, "already capped", True),
    ],
)
def test_worker_finalization_persists_final_answer_values(
    file_store,
    adapter_answer,
    adapter_truncated,
    expected_answer,
    expected_truncated,
):
    _engine, factory = file_store
    task_id, *_ = add_task(factory)

    class ResultAdapter(MockAdapter):
        def execute(self, _task, *, emit, cancellation_requested, process_supervisor):
            return AdapterResult(
                True,
                "summary unchanged",
                exit_code=0,
                final_answer=adapter_answer,
                final_answer_truncated=adapter_truncated,
            )

    worker = make_worker(
        factory,
        Settings(worker_heartbeat_interval=0.1, worker_stale_after=1),
        f"final-answer-{uuid4().hex}",
        adapter=ResultAdapter(),
    )
    worker.start()
    try:
        assert worker.run_once() is True
    finally:
        worker.stop()
        worker._shutdown()
    with factory() as db:
        task = db.get(Task, task_id)
        assert task.status == "succeeded"
        assert task.result_summary == "summary unchanged"
        assert task.final_answer == expected_answer
        assert task.final_answer_truncated is expected_truncated


def test_worker_finalization_caps_overlong_final_answer(file_store):
    _engine, factory = file_store
    task_id, *_ = add_task(factory)
    overlong = "x" * 100_001

    class OverlongAdapter(MockAdapter):
        def execute(self, _task, *, emit, cancellation_requested, process_supervisor):
            return AdapterResult(
                True,
                "summary",
                exit_code=0,
                final_answer=overlong,
                final_answer_truncated=False,
            )

    worker = make_worker(
        factory,
        Settings(worker_heartbeat_interval=0.1, worker_stale_after=1),
        f"overlong-{uuid4().hex}",
        adapter=OverlongAdapter(),
    )
    worker.start()
    try:
        assert worker.run_once() is True
    finally:
        worker.stop()
        worker._shutdown()
    with factory() as db:
        task = db.get(Task, task_id)
        assert task.final_answer == overlong[:100_000]
        assert len(task.final_answer) == 100_000
        assert task.final_answer_truncated is True


def test_cancelled_finalization_clears_answer_and_repeated_finish_keeps_first(file_store):
    _engine, factory = file_store
    task_id, *_ = add_task(factory)
    worker = make_worker(
        factory,
        Settings(worker_heartbeat_interval=0.1, worker_stale_after=1),
        f"finish-idempotency-{uuid4().hex}",
    )
    with factory() as db:
        TaskStateMachine(db).transition(task_id, "running", "task.started")
        task = db.get(Task, task_id)
        append_event(db, task, "task.cancel_requested")
        db.add(
            WorkerRecord(
                worker_id=worker.worker_id,
                instance_id=worker.instance_id,
                status="running",
                current_task_id=task_id,
                last_heartbeat=utc_now(),
            )
        )
        db.commit()

    result = AdapterResult(
        True,
        "summary",
        exit_code=0,
        final_answer="must be cleared by cancelled status",
        final_answer_truncated=True,
    )
    worker._finish(
        task_id,
        "succeeded",
        "task.succeeded",
        content="done",
        result_summary="summary",
        execution_result=result,
    )
    with factory() as db:
        task = db.get(Task, task_id)
        assert task.status == "cancelled"
        assert task.final_answer is None
        assert task.final_answer_truncated is False

    success_task_id, *_ = add_task(factory)
    with factory() as db:
        TaskStateMachine(db).transition(
            success_task_id,
            "running",
            "task.started",
        )
        record = db.scalar(
            select(WorkerRecord).where(
                WorkerRecord.worker_id == worker.worker_id,
                WorkerRecord.instance_id == worker.instance_id,
            )
        )
        record.status = "running"
        record.current_task_id = success_task_id
        record.last_heartbeat = utc_now()
        db.commit()
    first = AdapterResult(
        True,
        "first",
        exit_code=0,
        final_answer="first persisted answer",
    )
    second = AdapterResult(
        True,
        "second",
        exit_code=0,
        final_answer="second must not overwrite",
        final_answer_truncated=True,
    )
    worker._finish(
        success_task_id,
        "succeeded",
        "task.succeeded",
        content="first",
        result_summary="first",
        execution_result=first,
    )
    worker._finish(
        success_task_id,
        "failed",
        "task.failed",
        content="second",
        result_summary="second",
        execution_result=second,
    )
    with factory() as db:
        task = db.get(Task, success_task_id)
        assert task.status == "succeeded"
        assert task.final_answer == "first persisted answer"
        assert task.final_answer_truncated is False
        events = list(
            db.scalars(
                select(TaskEvent).where(
                    TaskEvent.task_id == success_task_id,
                    TaskEvent.event_type.in_(
                        ["task.succeeded", "task.failed"]
                    ),
                )
            )
        )
        assert len(events) == 1


def test_finalization_without_execution_result_clears_only_cancelled_answer(file_store):
    _engine, factory = file_store
    worker = make_worker(
        factory,
        Settings(worker_heartbeat_interval=0.1, worker_stale_after=1),
        f"missing-result-{uuid4().hex}",
    )

    cancelled_task_id, *_ = add_task(factory)
    failed_task_id, *_ = add_task(factory)
    with factory() as db:
        TaskStateMachine(db).transition(
            cancelled_task_id,
            "running",
            "task.started",
        )
        cancelled_task = db.get(Task, cancelled_task_id)
        cancelled_task.final_answer = "stale answer from an invalid transition"
        cancelled_task.final_answer_truncated = True
        TaskStateMachine(db).transition(
            failed_task_id,
            "running",
            "task.started",
        )
        db.add(
            WorkerRecord(
                worker_id=worker.worker_id,
                instance_id=worker.instance_id,
                status="running",
                current_task_id=cancelled_task_id,
                last_heartbeat=utc_now(),
            )
        )
        db.commit()

    worker._finish(
        cancelled_task_id,
        "cancelled",
        "task.cancelled",
        content="cancelled",
    )
    with factory() as db:
        cancelled_task = db.get(Task, cancelled_task_id)
        assert cancelled_task.status == "cancelled"
        assert cancelled_task.final_answer is None
        assert cancelled_task.final_answer_truncated is False
        record = db.scalar(
            select(WorkerRecord).where(WorkerRecord.worker_id == worker.worker_id)
        )
        record.status = "running"
        record.current_task_id = failed_task_id
        db.commit()

    worker._finish(
        failed_task_id,
        "failed",
        "task.failed",
        content="failed without an adapter result",
        error_message="adapter failed before returning a result",
    )
    with factory() as db:
        failed_task = db.get(Task, failed_task_id)
        assert failed_task.status == "failed"
        assert failed_task.final_answer is None
        assert failed_task.final_answer_truncated is False


@pytest.mark.parametrize(
    ("mode", "expected"),
    [("failure", "failed"), ("exception", "failed"), ("timeout", "timed_out")],
)
def test_mock_adapter_failure_exception_and_timeout(file_store, mode, expected):
    _engine, factory = file_store
    task_id, *_ = add_task(
        factory,
        description=json.dumps({"mode": mode, "duration_seconds": 0.1, "message": "mock outcome"}),
        timeout=10 if mode == "timeout" else None,
    )
    worker = make_worker(factory, Settings(worker_heartbeat_interval=0.1, worker_stale_after=1), f"test-{uuid4().hex}")
    worker.start()
    try:
        assert worker.run_once()
    finally:
        worker.stop()
        worker._shutdown()
    with factory() as db:
        task = db.get(Task, task_id)
        assert task.status == expected
        assert db.scalar(select(TaskEvent).where(TaskEvent.task_id == task_id, TaskEvent.event_type == f"task.{expected}") ) is not None


def test_task_timeout_stops_mock_execution(file_store):
    _engine, factory = file_store
    task_id, *_ = add_task(
        factory,
        description=json.dumps({"mode": "delay", "duration_seconds": 2}),
        timeout=1,
    )
    worker = make_worker(factory, Settings(worker_heartbeat_interval=0.1, worker_stale_after=1), f"test-{uuid4().hex}")
    worker.start()
    try:
        assert worker.run_once()
    finally:
        worker.stop()
        worker._shutdown()
    with factory() as db:
        assert db.get(Task, task_id).status == "timed_out"


def test_running_cancel_waits_for_mock_execution_to_stop(file_store):
    _engine, factory = file_store
    task_id, user_id, _project_id, _session_id = add_task(
        factory,
        description=json.dumps({"mode": "delay", "duration_seconds": 3}),
    )
    worker = make_worker(factory, Settings(worker_heartbeat_interval=0.1, worker_stale_after=1), f"test-{uuid4().hex}")
    worker.start()
    runner = threading.Thread(target=worker.run_once)
    runner.start()
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        with factory() as db:
            task = db.get(Task, task_id)
            if task.status == "running":
                user = db.get(User, user_id)
                returned = TaskService(db).cancel(user, task_id)
                assert returned.status == "running"  # Request is not a false termination claim.
                break
        time.sleep(0.02)
    else:
        pytest.fail("Worker did not start the queued task")
    runner.join(timeout=5)
    assert not runner.is_alive()
    worker.stop()
    worker._shutdown()
    with factory() as db:
        assert db.get(Task, task_id).status == "cancelled"
        events = list(db.scalars(select(TaskEvent).where(TaskEvent.task_id == task_id)))
        assert {event.event_type for event in events} >= {"task.cancel_requested", "task.cancelled"}


def test_scheduler_respects_priority_and_project_serialization(file_store):
    _engine, factory = file_store
    low_id, user_id, project_id, session_id = add_task(factory, project_name="shared", description="low", priority=2)
    shared_context = (user_id, project_id, session_id)
    high_id, _user, _project_id, _session_id = add_task(factory, project_name="shared", description="high", priority=9, shared_context=shared_context)
    other_id, _user, other_project, _session_id = add_task(factory, project_name="other", description="other")
    worker_a = f"a-{uuid4().hex}"
    worker_b = f"b-{uuid4().hex}"
    worker_c = f"c-{uuid4().hex}"
    instance_a = add_worker(factory, worker_a)
    instance_b = add_worker(factory, worker_b)
    instance_c = add_worker(factory, worker_c)

    with factory() as db:
        first = Scheduler(
            db, runtime_profile=MOCK_RUNTIME_PROFILE
        ).claim_next(worker_a, instance_a)
    with factory() as db:
        second = Scheduler(
            db, runtime_profile=MOCK_RUNTIME_PROFILE
        ).claim_next(worker_b, instance_b)
    with factory() as db:
        third = Scheduler(
            db, runtime_profile=MOCK_RUNTIME_PROFILE
        ).claim_next(worker_c, instance_c)
    assert first.task_id == high_id
    assert second.task_id == other_id
    assert third is None  # The remaining queued task shares an active project.
    with factory() as db:
        assert db.get(Task, low_id).status == "queued"
        running_projects = set(db.scalars(select(Task.project_id).where(Task.status == "running")))
        assert running_projects == {project_id, other_project}


def test_scheduler_aging_prevents_old_low_priority_starvation(file_store):
    _engine, factory = file_store
    old_id, user_id, project_id, session_id = add_task(factory, description="old low priority", priority=1)
    with factory.begin() as db:
        db.execute(update(Task).where(Task.id == old_id).values(created_at=utc_now() - timedelta(hours=24)))
    high_id, *_ = add_task(
        factory,
        description="new high priority",
        priority=9,
        shared_context=(user_id, project_id, session_id),
    )
    worker_id = f"aging-{uuid4().hex}"
    instance_id = add_worker(factory, worker_id)
    with factory() as db:
        assert (
            Scheduler(
                db, runtime_profile=MOCK_RUNTIME_PROFILE
            ).claim_next(worker_id, instance_id).task_id
            == old_id
        )
    with factory() as db:
        assert db.get(Task, high_id).status == "queued"


def test_different_projects_execute_concurrently(file_store):
    _engine, factory = file_store
    task_ids = [
        add_task(factory, project_name=f"parallel-{index}", description="Parallel task")[0]
        for index in range(2)
    ]
    rendezvous = threading.Barrier(2)

    class RendezvousAdapter(MockAdapter):
        def execute(self, _task, *, emit, cancellation_requested, process_supervisor):
            rendezvous.wait(timeout=5)
            return AdapterResult(True, "finished", exit_code=0)

    workers = [
        make_worker(
            factory,
            Settings(worker_heartbeat_interval=0.1, worker_stale_after=1),
            f"parallel-worker-{uuid4().hex}",
            adapter=RendezvousAdapter(),
        )
        for _ in range(2)
    ]
    for worker in workers:
        worker.start()
    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(worker.run_once) for worker in workers]
            assert [future.result(timeout=10) for future in futures] == [True, True]
    finally:
        for worker in workers:
            worker.stop()
            worker._shutdown()
    with factory() as db:
        assert {db.get(Task, item).status for item in task_ids} == {"succeeded"}


def test_two_workers_cannot_claim_the_same_task(file_store):
    _engine, factory = file_store
    task_id, *_ = add_task(factory)
    worker_ids = [f"race-{uuid4().hex}" for _ in range(2)]
    instances = [add_worker(factory, worker_id) for worker_id in worker_ids]
    barrier = threading.Barrier(2)

    def claim(index):
        barrier.wait()
        try:
            with factory() as db:
                        return Scheduler(
                            db, runtime_profile=MOCK_RUNTIME_PROFILE
                        ).claim_next(
                            worker_ids[index], instances[index]
                        )
        except DomainError as exc:
            if exc.status_code == 409:
                return None
            raise

    with ThreadPoolExecutor(max_workers=2) as pool:
        claims = list(pool.map(claim, range(2)))
    assert sum(claim.task_id == task_id for claim in claims if claim is not None) == 1
    assert claims.count(None) == 1
    with factory() as db:
        assert db.scalar(select(Task).where(Task.id == task_id)).status == "running"
        assert db.scalar(select(WorkerRecord).where(WorkerRecord.current_task_id == task_id)) is not None


def test_sqlite_busy_returns_conflict_without_partial_state(file_store):
    engine, factory = file_store
    task_id, *_ = add_task(factory)
    blocker = engine.connect()
    blocker.exec_driver_sql("BEGIN IMMEDIATE")
    blocked = engine.connect()
    blocked.exec_driver_sql("PRAGMA busy_timeout=50")
    db = factory(bind=blocked)
    try:
        with pytest.raises(DomainError) as error:
            TaskStateMachine(db).transition(task_id, "running", "task.started")
        assert error.value.status_code == 409
        db.rollback()
        with factory() as check:
            assert check.get(Task, task_id).status == "queued"
            event_types = list(
                check.scalars(
                    select(TaskEvent.event_type).where(
                        TaskEvent.task_id == task_id
                    )
                )
            )
            assert event_types == [
                "task.created",
                "task.policy_decision",
                "task.queued",
            ]
    finally:
        db.close()
        blocker.rollback()
        blocker.close()


def test_event_sequence_is_safe_across_independent_connections(file_store):
    _engine, factory = file_store
    task_id, *_ = add_task(factory)
    barrier = threading.Barrier(8)

    def write_event(index):
        barrier.wait()
        with factory() as db:
            with transaction(db):
                db.execute(update(Task).where(Task.id == task_id).values(updated_at=Task.updated_at))
                task = db.get(Task, task_id)
                append_event(db, task, "task.progress", metadata={"worker": index})

    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(write_event, range(8)))
    with factory() as db:
        sequences = list(
            db.scalars(
                select(TaskEvent.sequence)
                .where(TaskEvent.task_id == task_id)
                .order_by(TaskEvent.sequence)
            )
        )
    assert sequences == list(range(1, 12))


def test_concurrent_approval_decisions_are_single_winner(file_store):
    _engine, factory = file_store
    task_id, user_id, _project_id, _session_id = add_task(factory, approval=True)
    with factory() as db:
        approval_id = db.scalar(select(Approval.id).where(Approval.task_id == task_id))
    barrier = threading.Barrier(2)

    def decide(approve):
        barrier.wait()
        try:
            with factory() as db:
                user = db.get(User, user_id)
                ApprovalService(db).decide(user, approval_id, approve=approve, reason="race")
                db.commit()
                return "approved" if approve else "rejected"
        except DomainError as exc:
            if exc.status_code == 409:
                return "conflict"
            raise

    with ThreadPoolExecutor(max_workers=2) as pool:
        outcomes = list(pool.map(decide, [True, False]))
    assert outcomes.count("conflict") == 1
    with factory() as db:
        approval = db.get(Approval, approval_id)
        task = db.get(Task, task_id)
        assert approval.status in {"approved", "rejected"}
        assert (task.status == "queued") == (approval.status == "approved")


def test_state_transition_race_has_one_terminal_event(file_store):
    _engine, factory = file_store
    task_id, *_ = add_task(factory)
    with factory() as db:
        TaskStateMachine(db).transition(task_id, "running", "task.started")
    barrier = threading.Barrier(2)

    def finish(status):
        barrier.wait()
        try:
            with factory() as db:
                TaskStateMachine(db).transition(task_id, status, f"task.{status}")
                return status
        except DomainError as exc:
            if exc.status_code == 409:
                return "conflict"
            raise

    with ThreadPoolExecutor(max_workers=2) as pool:
        outcomes = list(pool.map(finish, ["succeeded", "failed"]))
    assert sum(value != "conflict" for value in outcomes) == 1
    with factory() as db:
        task = db.get(Task, task_id)
        terminal_events = list(
            db.scalars(
                select(TaskEvent).where(
                    TaskEvent.task_id == task_id,
                    TaskEvent.event_type.in_(["task.succeeded", "task.failed"]),
                )
            )
        )
        assert task.status in {"succeeded", "failed"}
        assert len(terminal_events) == 1


@pytest.mark.parametrize("identity_result", [False, None, True])
def test_stale_worker_recovery_is_conservative(file_store, monkeypatch, identity_result):
    _engine, factory = file_store
    task_id, *_ = add_task(factory)
    worker_id = f"stale-{uuid4().hex}"
    instance_id = uuid4()
    with factory() as db:
        TaskStateMachine(db).transition(task_id, "running", "task.started")
        db.add(
            WorkerRecord(
                worker_id=worker_id,
                instance_id=instance_id,
                status="running",
                process_id=999999,
                process_started_at=utc_now() - timedelta(hours=1),
                current_task_id=task_id,
                last_heartbeat=utc_now() - timedelta(hours=1),
            )
        )
        db.commit()
    monkeypatch.setattr("backend.workers.recovery.process_identity_matches", lambda *_args: identity_result)
    recovery = WorkerRecovery(factory, stale_after=1)
    result = recovery.recover_stale_workers()
    with factory() as db:
        task = db.get(Task, task_id)
        record = db.scalar(select(WorkerRecord).where(WorkerRecord.worker_id == worker_id))
        if identity_result is False:
            assert result == [worker_id]
            assert task.status == "running"
            assert record.current_task_id == task_id and record.status == "error"
            assert recovery.recover_stale_workers() == []
            assert not list(db.scalars(select(TaskEvent).where(TaskEvent.task_id == task_id, TaskEvent.event_type == "task.interrupted")))
        elif identity_result is None:
            assert result == []
            assert task.status == "running"
            assert record.current_task_id == task_id and record.status == "error"
        else:
            assert result == []
            assert task.status == "running"
            assert record.current_task_id == task_id and record.status == "running"


def test_worker_does_not_release_stale_peer_task(file_store):
    _engine, factory = file_store
    task_id, *_ = add_task(factory)
    with factory() as db:
        TaskStateMachine(db).transition(task_id, "running", "task.started")
    monitor = make_worker(
        factory,
        Settings(worker_heartbeat_interval=0.05, worker_stale_after=0.2),
        f"monitor-{uuid4().hex}",
    )
    monitor.start()
    stale_id = f"crashed-peer-{uuid4().hex}"
    stale_instance = uuid4()
    with factory.begin() as db:
        db.add(
            WorkerRecord(
                worker_id=stale_id,
                instance_id=stale_instance,
                status="running",
                process_id=0,
                process_started_at=utc_now() - timedelta(hours=1),
                current_task_id=task_id,
                last_heartbeat=utc_now() - timedelta(hours=1),
            )
        )
    try:
        time.sleep(0.3)
        with factory() as db:
            assert db.get(Task, task_id).status == "running"
            stale_worker = db.scalar(select(WorkerRecord).where(WorkerRecord.worker_id == stale_id))
            assert stale_worker.current_task_id == task_id
    finally:
        monitor.stop()
        monitor._shutdown()


@pytest.mark.parametrize("state", ["RECOVERING", "DEGRADED"])
def test_worker_does_not_claim_when_supervisor_is_not_ready(file_store, monkeypatch, state):
    _engine, factory = file_store
    task_id, *_ = add_task(factory)
    worker_id = f"not-ready-{uuid4().hex}"
    worker = Worker(
        factory,
        Settings(worker_heartbeat_interval=0.1, worker_stale_after=1),
        adapter=MockAdapter(),
        worker_id=worker_id,
    )
    worker.process_supervisor.health = lambda: state
    worker.process_started_at = __import__("backend.process.identity", fromlist=["process_started_at"]).process_started_at(os.getpid())
    worker._register()
    worker._started = True
    try:
        with pytest.raises(SupervisorNotReady):
            worker.run_once()
        with factory() as db:
            assert db.get(Task, task_id).status == "queued"
            record = db.scalar(select(WorkerRecord).where(WorkerRecord.worker_id == worker_id))
            assert record.current_task_id is None
    finally:
        worker._started = False


def test_stop_confirmation_failure_keeps_task_and_project_owned(file_store):
    _engine, factory = file_store
    task_id, *_ = add_task(factory)

    class UnavailableSupervisor(SupervisorClient):
        def __init__(self):
            super().__init__("unused", worker_id=f"failure-{uuid4().hex}", instance_id="", process_id=os.getpid())

        def assert_ready(self):
            return None

        def bind_execution(self, task_id, execution_id, job_id):
            self.task_id, self.execution_id, self.job_id = task_id, execution_id, job_id

        def active_processes(self):
            return 0

        def close(self):
            raise SupervisorUnavailable("simulated stop event persistence failure")

    worker = Worker(
        factory,
        Settings(worker_heartbeat_interval=0.1, worker_stale_after=1),
        process_supervisor=UnavailableSupervisor(),
        adapter=MockAdapter(),
        worker_id=f"event-failure-{uuid4().hex}",
    )
    worker.start()
    try:
        assert worker.run_once()
        with factory() as db:
            assert db.get(Task, task_id).status == "running"
            record = db.scalar(select(WorkerRecord).where(WorkerRecord.worker_id == worker.worker_id))
            assert record.current_task_id == task_id
    finally:
        worker.stop()
        worker._shutdown()


def _prepare_stopped_execution(factory, task_id, worker_id):
    worker_instance_id = uuid4()
    execution_id = uuid4()
    job_id = uuid4()
    with factory() as db:
        with transaction(db):
            TaskStateMachine(db).transition(task_id, "running", "task.started")
            task = db.get(Task, task_id)
            append_event(
                db,
                task,
                "execution.created",
                metadata={"execution_id": str(execution_id), "job_id": str(job_id)},
            )
            append_event(
                db,
                task,
                "process.stop_confirmed",
                metadata={"execution_id": str(execution_id), "job_id": str(job_id)},
            )
            db.add(
                WorkerRecord(
                    worker_id=worker_id,
                    instance_id=worker_instance_id,
                    process_id=os.getpid(),
                    process_started_at=process_started_at(os.getpid()),
                    status="running",
                    current_task_id=task_id,
                    last_heartbeat=utc_now(),
                )
            )
    return worker_instance_id, execution_id, job_id


@pytest.mark.parametrize("mismatch", ["task_id", "execution_id", "job_id"])
def test_worker_finish_rejects_stop_confirmation_with_wrong_identity(file_store, mismatch):
    _engine, factory = file_store
    task_id, *_ = add_task(factory)
    worker_id = f"wrong-stop-identity-{uuid4().hex}"
    worker_instance_id, execution_id, job_id = _prepare_stopped_execution(factory, task_id, worker_id)
    wrong_execution_id = uuid4() if mismatch == "execution_id" else execution_id
    wrong_job_id = uuid4() if mismatch == "job_id" else job_id
    if mismatch == "task_id":
        other_task_id, *_ = add_task(factory, project_name="wrong-task-stop-event")
        with factory.begin() as db:
            db.execute(
                update(TaskEvent)
                .where(TaskEvent.task_id == task_id, TaskEvent.event_type == "process.stop_confirmed")
                .values(event_type="process.stop_requested")
            )
            other_task = db.get(Task, other_task_id)
            append_event(
                db,
                other_task,
                "process.stop_confirmed",
                metadata={"execution_id": str(execution_id), "job_id": str(job_id)},
            )
    else:
        with factory.begin() as db:
            db.execute(
                update(TaskEvent)
                .where(TaskEvent.task_id == task_id, TaskEvent.event_type == "process.stop_confirmed")
                .values(
                    metadata_json={"execution_id": str(wrong_execution_id), "job_id": str(wrong_job_id)}
                )
            )

    supervisor = SupervisorClient(
        "unused",
        worker_id=worker_id,
        instance_id=str(worker_instance_id),
        process_id=os.getpid(),
    )
    worker = Worker(
        factory,
        Settings(),
        adapter=MockAdapter(),
        process_supervisor=supervisor,
        worker_id=worker_id,
    )
    with pytest.raises(RuntimeError, match="durable process.stop_confirmed"):
        worker._finish(
            task_id,
            "succeeded",
            "task.succeeded",
            content="done",
            claim=ExecutionClaim(task_id, execution_id, job_id),
        )

    from backend.process.supervisor_service import SupervisorService

    with factory() as db:
        record = db.scalar(select(WorkerRecord).where(WorkerRecord.worker_id == worker_id))
        with pytest.raises(RuntimeError, match="persisted process.stop_confirmed"):
            SupervisorService(factory, Settings())._interrupt_task(task_id, record, execution_id, job_id)

    with factory() as db:
        assert db.get(Task, task_id).status == "running"
        record = db.scalar(select(WorkerRecord).where(WorkerRecord.worker_id == worker_id))
        assert record.current_task_id == task_id
        assert db.scalar(
            select(TaskEvent.id).where(TaskEvent.task_id == task_id, TaskEvent.event_type == "task.succeeded")
        ) is None


def test_final_task_transaction_failure_keeps_execution_and_project_locked(file_store, monkeypatch):
    engine, factory = file_store
    task_id, user_id, project_id, session_id = add_task(factory, project_name="commit-failure")
    sibling_id, *_ = add_task(
        factory,
        project_name="commit-failure-sibling",
        shared_context=(user_id, project_id, session_id),
    )
    worker_id = f"commit-failure-{uuid4().hex}"
    worker_instance_id, execution_id, job_id = _prepare_stopped_execution(factory, task_id, worker_id)
    other_task_id, *_ = add_task(factory, project_name="other-project")
    other_worker_id = f"other-execution-{uuid4().hex}"
    other_instance_id, other_execution_id, other_job_id = _prepare_stopped_execution(
        factory, other_task_id, other_worker_id
    )

    supervisor = SupervisorClient(
        "unused",
        worker_id=worker_id,
        instance_id=str(worker_instance_id),
        process_id=os.getpid(),
    )
    worker = Worker(
        factory,
        Settings(),
        adapter=MockAdapter(),
        process_supervisor=supervisor,
        worker_id=worker_id,
    )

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
            )
    finally:
        event.remove(engine, "before_cursor_execute", fail_terminal_event_insert)

    from backend.process.supervisor_service import SupervisorService, SupervisorState

    service = SupervisorService(factory, Settings())
    service._set_state(SupervisorState.READY)
    with factory() as db:
        task = db.get(Task, task_id)
        record = db.scalar(select(WorkerRecord).where(WorkerRecord.worker_id == worker_id))
        assert task.status == "running"
        assert record.current_task_id == task_id
        assert db.scalar(
            select(TaskEvent.id).where(
                TaskEvent.task_id == task_id,
                TaskEvent.event_type.in_(["task.succeeded", "task.failed", "task.cancelled", "task.timed_out"]),
            )
        ) is None
        assert SupervisorService._has_stop_confirmed_in_session(db, task_id, execution_id, job_id)
        other_task = db.get(Task, other_task_id)
        other_record = db.scalar(select(WorkerRecord).where(WorkerRecord.worker_id == other_worker_id))
        assert other_task.status == "running"
        assert other_record.current_task_id == other_task_id
        assert SupervisorService._has_stop_confirmed_in_session(
            db, other_task_id, other_execution_id, other_job_id
        )

    with pytest.raises(PermissionError, match="already has durable"):
        service._start_process(
            object(),
            task,
            execution_id,
            job_id,
            {"argv": [sys.executable, "-c", "pass"]},
        )

    scheduler_worker = f"scheduler-after-failure-{uuid4().hex}"
    scheduler_instance = add_worker(factory, scheduler_worker)
    with factory() as db:
        assert (
            Scheduler(
                db, runtime_profile=MOCK_RUNTIME_PROFILE
            ).claim_next(scheduler_worker, scheduler_instance)
            is None
        )
    with factory() as db:
        assert db.get(Task, sibling_id).status == "queued"
        assert db.get(Task, task_id).status == "running"
        assert db.scalar(select(WorkerRecord).where(WorkerRecord.worker_id == worker_id)).current_task_id == task_id


def test_supervisor_rejects_unregistered_worker_identity(file_store):
    _engine, factory = file_store
    from backend.process.supervisor_service import SupervisorService, SupervisorState

    service = SupervisorService(factory, Settings())
    request = {
        "worker_id": f"unknown-{uuid4().hex}",
        "instance_id": str(uuid4()),
        "task_id": str(uuid4()),
        "execution_id": str(uuid4()),
        "job_id": str(uuid4()),
        "process_id": os.getpid(),
    }
    with pytest.raises(PermissionError, match="registered Worker"):
        service._authorize(request, os.getpid())
    with pytest.raises(PermissionError, match="PID"):
        service._authorize(request, os.getpid() + 1)


def test_supervisor_rejects_start_after_stop_confirmation(file_store):
    _engine, factory = file_store
    task_id, _user_id, _project_id, _session_id = add_task(factory)
    execution_id = uuid4()
    job_id = uuid4()
    with factory() as db:
        with transaction(db):
            TaskStateMachine(db).transition(task_id, "running", "task.started")
            task = db.get(Task, task_id)
            append_event(db, task, "execution.created", metadata={"execution_id": str(execution_id), "job_id": str(job_id)})
            append_event(db, task, "process.stop_confirmed", metadata={"execution_id": str(execution_id), "job_id": str(job_id)})
            db.expunge(task)

    from types import SimpleNamespace
    from backend.process.supervisor_service import SupervisorService, SupervisorState

    service = SupervisorService(factory, Settings())
    service._set_state(SupervisorState.READY)
    with pytest.raises(PermissionError, match="already has durable"):
        service._start_process(SimpleNamespace(worker_id="test"), task, execution_id, job_id, {"argv": [sys.executable]})


def test_supervisor_start_failure_redacts_synthetic_provider_secret(
    file_store, tmp_path, monkeypatch
):
    _engine, factory = file_store
    task_id, *_ = add_task(factory)
    execution_id = uuid4()
    job_id = uuid4()
    with factory() as db:
        with transaction(db):
            TaskStateMachine(db).transition(task_id, "running", "task.started")
            task = db.get(Task, task_id)
            append_event(
                db,
                task,
                "execution.created",
                metadata={
                    "execution_id": str(execution_id),
                    "job_id": str(job_id),
                },
            )
            db.expunge(task)

    from types import SimpleNamespace
    from backend.process import supervisor_service as service_module
    from backend.process.supervisor_service import SupervisorService, SupervisorState

    secret = "sk-test-remoteagent-startup-failure"

    def fail_start(*_args, **_kwargs):
        raise RuntimeError(f"process launch failed with {secret}")

    monkeypatch.setattr(
        service_module.ProcessSupervisor,
        "start",
        fail_start,
    )
    service = SupervisorService(
        factory,
        Settings(supervisor_spool_dir=str(tmp_path / "spool")),
    )
    service._set_state(SupervisorState.READY)
    request = {
        "argv": [sys.executable, "-c", "pass"],
        "env": {"DEEPSEEK_API_KEY": secret},
        "stdio": True,
    }
    with pytest.raises(RuntimeError) as error:
        service._start_process(
            SimpleNamespace(worker_id="test-worker", instance_id=uuid4()),
            task,
            execution_id,
            job_id,
            request,
        )
    assert secret not in str(error.value)
    assert "[REDACTED]" in str(error.value)


@pytest.mark.skipif(os.name != "nt", reason="Named Pipe and Job Object integration requires Windows")
def test_named_pipe_launches_and_stops_real_job_process(file_store):
    _engine, factory = file_store
    task_id, _user_id, _project_id, _session_id = add_task(factory)
    worker_id = f"pipe-worker-{uuid4().hex}"
    worker_instance_id = uuid4()
    execution_id = uuid4()
    job_id = uuid4()
    started_at = process_started_at(os.getpid())
    assert started_at is not None
    with factory() as db:
        with transaction(db):
            TaskStateMachine(db).transition(task_id, "running", "task.started")
            task = db.get(Task, task_id)
            append_event(
                db,
                task,
                "execution.created",
                metadata={"execution_id": str(execution_id), "job_id": str(job_id)},
            )
            db.add(
                WorkerRecord(
                    worker_id=worker_id,
                    instance_id=worker_instance_id,
                    process_id=os.getpid(),
                    process_started_at=started_at,
                    status="running",
                    current_task_id=task_id,
                    last_heartbeat=utc_now(),
                )
            )

    from backend.process.supervisor_service import SupervisorService, SupervisorState

    pipe_name = f"RemoteAgent.Test.{uuid4().hex}"
    service = SupervisorService(factory, Settings(supervisor_pipe_name=pipe_name))
    service._set_state(SupervisorState.READY)
    pipe = NamedPipe(pipe_name)
    server = threading.Thread(target=pipe.serve_forever, args=(service._dispatch,), daemon=True)
    server.start()
    assert pipe.ready.wait(3)
    client = SupervisorClient(
        pipe_name,
        worker_id=worker_id,
        instance_id=str(worker_instance_id),
        process_id=os.getpid(),
    )
    client.bind_execution(str(task_id), str(execution_id), str(job_id))
    try:
        managed = client.start([sys.executable, "-c", "import time; time.sleep(30)"])
        assert managed.process_id > 0
        assert process_identity_matches(managed.process_id, datetime.fromisoformat(managed.process_started_at)) is True
        assert client.terminate(managed) != 0
        client.close()
        client.acknowledge_finished()
        assert process_identity_matches(managed.process_id, datetime.fromisoformat(managed.process_started_at)) is False
        with factory() as db:
            events = list(db.scalars(select(TaskEvent).where(TaskEvent.task_id == task_id)))
            execution_events = {
                event.event_type
                for event in events
                if isinstance(event.metadata_json, dict)
                and event.metadata_json.get("execution_id") == str(execution_id)
            }
            assert {"process.start_requested", "process.job_created", "process.started", "process.stop_requested", "process.stop_confirmed"} <= execution_events
    finally:
        pipe.stop()
        server.join(timeout=2)
        if client.execution_id:
            try:
                client.close()
            except Exception:
                pass


def _seed_running_execution(factory, task_id):
    worker_id = f"pipe-stdio-{uuid4().hex}"
    worker_instance_id = uuid4()
    execution_id = uuid4()
    job_id = uuid4()
    started_at = process_started_at(os.getpid())
    assert started_at is not None
    with factory() as db:
        with transaction(db):
            TaskStateMachine(db).transition(task_id, "running", "task.started")
            task = db.get(Task, task_id)
            append_event(
                db,
                task,
                "execution.created",
                metadata={"execution_id": str(execution_id), "job_id": str(job_id)},
            )
            db.add(
                WorkerRecord(
                    worker_id=worker_id,
                    instance_id=worker_instance_id,
                    process_id=os.getpid(),
                    process_started_at=started_at,
                    status="running",
                    current_task_id=task_id,
                    last_heartbeat=utc_now(),
                )
            )
    return worker_id, worker_instance_id, execution_id, job_id


@pytest.mark.skipif(os.name != "nt", reason="Named Pipe stdio requires Windows")
def test_named_pipe_stdio_write_read_and_sequence_resume(file_store, tmp_path):
    _engine, factory = file_store
    task_id, *_ = add_task(factory)
    worker_id, worker_instance_id, execution_id, job_id = _seed_running_execution(factory, task_id)

    from backend.process.supervisor_service import SupervisorService, SupervisorState

    pipe_name = f"RemoteAgent.Test.{uuid4().hex}"
    service = SupervisorService(
        factory,
        Settings(supervisor_pipe_name=pipe_name, supervisor_spool_dir=str(tmp_path / "spool")),
    )
    service._set_state(SupervisorState.READY)
    pipe = NamedPipe(pipe_name)
    server = threading.Thread(target=pipe.serve_forever, args=(service._dispatch,), daemon=True)
    server.start()
    assert pipe.ready.wait(3)
    client = SupervisorClient(
        pipe_name,
        worker_id=worker_id,
        instance_id=str(worker_instance_id),
        process_id=os.getpid(),
    )
    client.bind_execution(str(task_id), str(execution_id), str(job_id))
    script = "import sys; d=sys.stdin.buffer.read(); sys.stdout.buffer.write(b'got:'+d); sys.stdout.buffer.flush(); sys.stderr.buffer.write(b'err'); sys.stderr.buffer.flush()"
    try:
        managed = client.start([sys.executable, "-c", script], stdio=True)
        assert managed.process_id > 0
        assert client.write_stdin(b"hello-pipe")["accepted"] is True
        client.close_stdin()

        chunks = []
        sequence = 0
        while True:
            stream, sequence, data, eof = client.read_output("stdout", after_seq=sequence, max_bytes=4)
            if data:
                chunks.append(data)
            if eof:
                break
            time.sleep(0.01)
        assert b"".join(chunks) == b"got:hello-pipe"

        error_chunks = []
        sequence = 0
        while True:
            _stream, sequence, data, eof = client.read_output("stderr", after_seq=sequence, max_bytes=65536)
            if data:
                error_chunks.append(data)
            if eof:
                break
        assert b"".join(error_chunks) == b"err"

        result = client.wait(managed, timeout_seconds=10)
        assert result.state == "succeeded"
        client.close()
        client.acknowledge_finished()
    finally:
        pipe.stop()
        server.join(timeout=2)
        if client.execution_id:
            try:
                client.close()
            except Exception:
                pass


@pytest.mark.skipif(os.name != "nt", reason="Named Pipe secret redaction requires Windows")
def test_named_pipe_supervisor_redacts_env_secret_before_spool(file_store, tmp_path):
    _engine, factory = file_store
    task_id, *_ = add_task(factory)
    worker_id, worker_instance_id, execution_id, job_id = _seed_running_execution(
        factory, task_id
    )

    from backend.process.supervisor_service import SupervisorService, SupervisorState

    secret = "sk-test-remoteagent-supervisor-123456789"
    secret_bytes = secret.encode("utf-8")
    pipe_name = f"RemoteAgent.Test.{uuid4().hex}"
    spool_root = tmp_path / "spool"
    service = SupervisorService(
        factory,
        Settings(
            supervisor_pipe_name=pipe_name,
            supervisor_spool_dir=str(spool_root),
            supervisor_output_memory_limit=4096,
            supervisor_output_global_limit=1024 * 1024,
            supervisor_output_execution_limit=1024 * 1024,
        ),
    )
    service._set_state(SupervisorState.READY)
    pipe = NamedPipe(pipe_name)
    server = threading.Thread(
        target=pipe.serve_forever,
        args=(service._dispatch,),
        daemon=True,
    )
    server.start()
    assert pipe.ready.wait(3)
    client = SupervisorClient(
        pipe_name,
        worker_id=worker_id,
        instance_id=str(worker_instance_id),
        process_id=os.getpid(),
    )
    client.bind_execution(str(task_id), str(execution_id), str(job_id))
    script = """
import os
import sys

secret = os.environ["DEEPSEEK_API_KEY"].encode("utf-8")
pad = b"Z" * 7000
sys.stdout.buffer.write(b"DEEPSEEK_API_KEY=" + secret[:15])
sys.stdout.buffer.flush()
sys.stdout.buffer.write(secret[15:] + b"\\n" + pad)
sys.stdout.buffer.flush()
sys.stderr.buffer.write(b"credential=" + secret[:8])
sys.stderr.buffer.flush()
sys.stderr.buffer.write(secret[8:] + b"\\n" + pad)
sys.stderr.buffer.flush()
"""
    child_env = {
        "SystemRoot": os.environ.get("SystemRoot", r"C:\Windows"),
        "WINDIR": os.environ.get("WINDIR", r"C:\Windows"),
        "PATH": os.environ.get("PATH", ""),
        "PATHEXT": os.environ.get("PATHEXT", ".EXE"),
        "TEMP": os.environ.get("TEMP", str(tmp_path)),
        "TMP": os.environ.get("TMP", str(tmp_path)),
        "DEEPSEEK_API_KEY": secret,
    }
    try:
        managed = client.start(
            [sys.executable, "-c", script],
            env=child_env,
            stdio=True,
        )
        streams = {}
        for stream in ("stdout", "stderr"):
            chunks = []
            sequence = 0
            while True:
                _name, sequence, data, eof = client.read_output(
                    stream,
                    after_seq=sequence,
                    max_bytes=65536,
                )
                if data:
                    chunks.append(data)
                if eof:
                    break
            streams[stream] = b"".join(chunks)
        result = client.wait(managed, timeout_seconds=10)

        assert result.state == "succeeded"
        assert secret_bytes not in streams["stdout"]
        assert secret_bytes not in streams["stderr"]
        assert b"DEEPSEEK_API_KEY=[REDACTED]" in streams["stdout"]
        assert b"credential=[REDACTED]" in streams["stderr"]

        spool_dir = spool_root / f"exec-{execution_id}"
        stdout_spool = (spool_dir / "stdout.bin").read_bytes()
        stderr_spool = (spool_dir / "stderr.bin").read_bytes()
        assert stdout_spool
        assert stderr_spool
        assert secret_bytes not in stdout_spool
        assert secret_bytes not in stderr_spool

        client.close()
        client.acknowledge_finished()
    finally:
        pipe.stop()
        server.join(timeout=2)
        if client.execution_id:
            try:
                client.close()
            except Exception:
                pass


@pytest.mark.skipif(os.name != "nt", reason="Real Job count over IPC requires Windows")
def test_named_pipe_reports_real_active_process_count(file_store):
    _engine, factory = file_store
    task_id, *_ = add_task(factory)
    worker_id, worker_instance_id, execution_id, job_id = _seed_running_execution(factory, task_id)

    from backend.process.supervisor_service import SupervisorService, SupervisorState

    pipe_name = f"RemoteAgent.Test.{uuid4().hex}"
    service = SupervisorService(factory, Settings(supervisor_pipe_name=pipe_name))
    service._set_state(SupervisorState.READY)
    pipe = NamedPipe(pipe_name)
    server = threading.Thread(target=pipe.serve_forever, args=(service._dispatch,), daemon=True)
    server.start()
    assert pipe.ready.wait(3)
    client = SupervisorClient(
        pipe_name,
        worker_id=worker_id,
        instance_id=str(worker_instance_id),
        process_id=os.getpid(),
    )
    client.bind_execution(str(task_id), str(execution_id), str(job_id))
    script = "import subprocess,sys,time; subprocess.Popen([sys.executable,'-c','import time; time.sleep(30)']); time.sleep(30)"
    try:
        managed = client.start([sys.executable, "-c", script], stdio=True)
        assert client.active_processes() >= 2
        assert client.terminate(managed) != 0
        assert client.active_processes() == 0
        client.close()
        client.acknowledge_finished()
    finally:
        pipe.stop()
        server.join(timeout=2)
        if client.execution_id:
            try:
                client.close()
            except Exception:
                pass


@pytest.mark.skipif(os.name != "nt", reason="Named Pipe access control requires Windows")
def test_named_pipe_rejects_worker_with_mismatched_process_identity(file_store):
    _engine, factory = file_store
    from backend.process.supervisor_service import SupervisorService, SupervisorState

    pipe_name = f"RemoteAgent.Test.{uuid4().hex}"
    service = SupervisorService(factory, Settings(supervisor_pipe_name=pipe_name))
    service._set_state(SupervisorState.READY)
    pipe = NamedPipe(pipe_name)
    server = threading.Thread(target=pipe.serve_forever, args=(service._dispatch,), daemon=True)
    server.start()
    assert pipe.ready.wait(3)
    client = SupervisorClient(
        pipe_name,
        worker_id=f"unregistered-{uuid4().hex}",
        instance_id=str(uuid4()),
        process_id=os.getpid() + 1,
    )
    client.bind_execution(str(uuid4()), str(uuid4()), str(uuid4()))
    try:
        with pytest.raises(SupervisorUnavailable, match="PID"):
            client.start([sys.executable, "-c", "pass"])
    finally:
        pipe.stop()
        server.join(timeout=1)


@pytest.mark.skipif(os.name != "nt", reason="Worker process identity verification requires Windows")
def test_killed_worker_is_interrupted_without_automatic_retry(file_store):
    _engine, factory = file_store
    task_id, user_id, project_id, session_id = add_task(
        factory,
        description=json.dumps({"mode": "delay", "duration_seconds": 30}),
        priority=9,
    )
    sibling_id, *_ = add_task(
        factory,
        description=json.dumps({"mode": "success"}),
        priority=1,
        shared_context=(user_id, project_id, session_id),
    )
    database_url = "sqlite:///" + (factory.kw["bind"].url.database or "").replace("\\", "/")
    environment = os.environ.copy()
    pipe_name = f"RemoteAgent.Test.{uuid4().hex}"
    environment.update(
        {
            "REMOTE_AGENT_DATABASE_URL": database_url,
            "REMOTE_AGENT_SUPERVISOR_PIPE_NAME": pipe_name,
            "REMOTE_AGENT_SUPERVISOR_RECOVERY_INTERVAL": "0.1",
            "REMOTE_AGENT_SUPERVISOR_OPERATION_TIMEOUT": "3",
            "REMOTE_AGENT_SUPERVISOR_STARTUP_TIMEOUT": "10",
            "REMOTE_AGENT_WORKER_ADAPTER": "mock",
            "REMOTE_AGENT_WORKER_ID": f"crash-test-{uuid4().hex}",
            "REMOTE_AGENT_WORKER_POLL_INTERVAL": "0.05",
            "REMOTE_AGENT_WORKER_HEARTBEAT_INTERVAL": "0.05",
            "REMOTE_AGENT_WORKER_STALE_AFTER": "0.2",
        }
    )
    process = subprocess.Popen(
        [sys.executable, "-m", "backend.workers.main"],
        cwd=str(__import__("pathlib").Path(__file__).resolve().parents[1]),
        env=environment,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        creationflags=subprocess.CREATE_NEW_PROCESS_GROUP,
    )
    supervisor_environment = environment.copy()
    supervisor = subprocess.Popen(
        [sys.executable, "-m", "backend.process.supervisor_main"],
        cwd=str(__import__("pathlib").Path(__file__).resolve().parents[1]),
        env=supervisor_environment,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        creationflags=subprocess.CREATE_NEW_PROCESS_GROUP,
    )
    health_client = SupervisorClient(
        pipe_name,
        worker_id="test-health",
        instance_id=str(uuid4()),
        process_id=os.getpid(),
    )
    try:
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            try:
                if health_client.health() == "READY":
                    break
            except Exception:
                pass
            if supervisor.poll() is not None:
                pytest.fail(f"Supervisor exited during startup: {supervisor.returncode}")
            time.sleep(0.05)
        else:
            pytest.fail("Supervisor did not become READY")
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            with factory() as db:
                status = db.get(Task, task_id).status
            if status == "running":
                break
            if process.poll() is not None:
                pytest.fail(f"Worker exited before claiming the task: {process.returncode}")
            time.sleep(0.05)
        else:
            pytest.fail("Worker did not claim the crash-recovery test task")
        process.terminate()
        process.wait(timeout=5)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            with factory() as db:
                if db.get(Task, task_id).status == "interrupted":
                    break
            time.sleep(0.05)
        with factory() as db:
            task = db.get(Task, task_id)
            record = db.scalar(select(WorkerRecord).where(WorkerRecord.current_task_id.is_(None), WorkerRecord.status == "error"))
            interrupted = list(
                db.scalars(
                    select(TaskEvent).where(
                        TaskEvent.task_id == task_id,
                        TaskEvent.event_type == "task.interrupted",
                    )
                )
            )
            assert task.status == "interrupted"
            assert db.get(Task, sibling_id).status == "queued"
            assert len(interrupted) == 1
            assert not list(db.scalars(select(Task).where(Task.id == task_id, Task.status == "queued")))
            assert record is not None
    finally:
        if process.poll() is None:
            process.terminate()
            process.wait(timeout=5)
        if supervisor.poll() is None:
            supervisor.terminate()
            supervisor.wait(timeout=5)


@pytest.mark.skipif(os.name != "nt", reason="Windows Job Object recovery is Windows-specific")
def test_supervisor_crash_kills_child_and_restart_recovers_task(file_store, tmp_path):
    _engine, factory = file_store
    task_id, user_id, project_id, session_id = add_task(factory, description="Real supervised process", priority=9)
    sibling_id, *_ = add_task(
        factory,
        description="Must wait behind prior execution",
        priority=1,
        shared_context=(user_id, project_id, session_id),
    )
    database_url = "sqlite:///" + (factory.kw["bind"].url.database or "").replace("\\", "/")
    pipe_name = f"RemoteAgent.Test.{uuid4().hex}"
    worker_id = f"supervisor-crash-worker-{uuid4().hex}"
    marker = tmp_path / "execution.txt"
    environment = os.environ.copy()
    environment.update(
        {
            "REMOTE_AGENT_DATABASE_URL": database_url,
            "REMOTE_AGENT_SUPERVISOR_PIPE_NAME": pipe_name,
            "REMOTE_AGENT_SUPERVISOR_RECOVERY_INTERVAL": "0.1",
            "REMOTE_AGENT_SUPERVISOR_OPERATION_TIMEOUT": "3",
            "REMOTE_AGENT_SUPERVISOR_STARTUP_TIMEOUT": "10",
            "REMOTE_AGENT_WORKER_ID": worker_id,
            "REMOTE_AGENT_WORKER_POLL_INTERVAL": "0.05",
            "REMOTE_AGENT_WORKER_HEARTBEAT_INTERVAL": "0.05",
            "REMOTE_AGENT_WORKER_STALE_AFTER": "0.2",
            "REMOTE_AGENT_TEST_EXECUTION_MARKER": str(marker),
        }
    )
    supervisor = None
    worker_process = None
    health_client = SupervisorClient(
        pipe_name,
        worker_id="test-health",
        instance_id=str(uuid4()),
        process_id=os.getpid(),
    )

    def start_supervisor():
        return subprocess.Popen(
            [sys.executable, "-m", "backend.process.supervisor_main"],
            cwd=str(__import__("pathlib").Path(__file__).resolve().parents[1]),
            env=environment,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            creationflags=subprocess.CREATE_NEW_PROCESS_GROUP,
        )

    def wait_ready(process):
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            try:
                if health_client.health() == "READY":
                    return
            except Exception:
                pass
            if process.poll() is not None:
                detail = process.stderr.read().decode("utf-8", errors="replace") if process.stderr else ""
                output = process.stdout.read().decode("utf-8", errors="replace") if process.stdout else ""
                pytest.fail(f"Supervisor exited during startup: {process.returncode}; stdout={output}; stderr={detail}")
            time.sleep(0.05)
        pytest.fail("Supervisor did not become READY")

    worker_script = '''
import os, sys
from pathlib import Path
from backend.adapters.mock_adapter import MockAdapter
from backend.adapters.base import AdapterResult
from backend.settings import get_settings
from backend.storage.database import SessionLocal
from backend.workers.worker import Worker
class ProcessAdapter(MockAdapter):
    def execute(self, task, *, emit, cancellation_requested, process_supervisor):
        managed = process_supervisor.start([sys.executable, "-c", "import time; time.sleep(60)"])
        marker = Path(os.environ["REMOTE_AGENT_TEST_EXECUTION_MARKER"])
        temporary_marker = marker.with_suffix(".pending")
        temporary_marker.write_text(
            f"{managed.process_id}|{managed.process_started_at}", encoding="ascii"
        )
        temporary_marker.replace(marker)
        process_supervisor.wait(managed, poll_interval=0.05)
        return AdapterResult(True, "finished")
worker = Worker(SessionLocal, get_settings(), adapter=ProcessAdapter())
worker.run_forever()
'''
    try:
        supervisor = start_supervisor()
        wait_ready(supervisor)
        worker_process = subprocess.Popen(
            [sys.executable, "-c", worker_script],
            cwd=str(__import__("pathlib").Path(__file__).resolve().parents[1]),
            env=environment,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            creationflags=subprocess.CREATE_NEW_PROCESS_GROUP,
        )
        deadline = time.monotonic() + 15
        marker_value = ""
        while time.monotonic() < deadline:
            if marker.exists():
                marker_value = marker.read_text(encoding="ascii")
                if "|" in marker_value:
                    break
            if worker_process.poll() is not None:
                pytest.fail(f"Worker exited before starting the supervised child: {worker_process.returncode}")
            time.sleep(0.05)
        child_pid_text, child_started_text = marker_value.split("|", 1)
        child_pid = int(child_pid_text)
        child_started_at = datetime.fromisoformat(child_started_text)
        assert process_identity_matches(child_pid, child_started_at) is True

        supervisor.kill()
        supervisor.wait(timeout=5)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline and process_identity_matches(child_pid, child_started_at) is not False:
            time.sleep(0.025)
        assert process_identity_matches(child_pid, child_started_at) is False

        supervisor = start_supervisor()
        wait_ready(supervisor)

        # The Worker is a long-running queue consumer.  After recovering the
        # original task it keeps polling and is expected to claim the sibling;
        # it never exits merely because one recovery finished.
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            with factory() as db:
                if db.get(Task, task_id).status == "interrupted":
                    break
            time.sleep(0.05)
        else:
            pytest.fail("Worker did not recover the original task as interrupted")

        with factory() as db:
            assert db.get(Task, task_id).status == "interrupted"
            assert db.scalar(
                select(TaskEvent.id).where(
                    TaskEvent.task_id == task_id,
                    TaskEvent.event_type == "process.stop_confirmed",
                )
            ) is not None
            assert len(
                list(
                    db.scalars(
                        select(TaskEvent).where(
                            TaskEvent.task_id == task_id,
                            TaskEvent.event_type == "task.interrupted",
                        )
                    )
                )
            ) == 1
            assert len(
                list(
                    db.scalars(
                        select(TaskEvent).where(
                            TaskEvent.task_id == task_id,
                            TaskEvent.event_type == "execution.created",
                        )
                    )
                )
            ) == 1

        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            with factory() as db:
                sibling_status = db.get(Task, sibling_id).status
                record = db.scalar(
                    select(WorkerRecord).where(WorkerRecord.worker_id == worker_id)
                )
                if sibling_status == "running" and record.current_task_id == sibling_id:
                    break
            time.sleep(0.05)
        else:
            pytest.fail("Worker did not claim the sibling task after recovery")

        assert worker_process.poll() is None
        with factory() as db:
            record = db.scalar(select(WorkerRecord).where(WorkerRecord.worker_id == worker_id))
            assert record.current_task_id == sibling_id
            assert record.status == "running"
    finally:
        if worker_process is not None and worker_process.poll() is None:
            worker_process.terminate()
            worker_process.wait(timeout=5)
        if supervisor is not None and supervisor.poll() is None:
            supervisor.terminate()
            supervisor.wait(timeout=5)


@pytest.mark.skipif(os.name != "nt", reason="The independent Worker process identity is Windows-specific")
def test_fastapi_and_independent_worker_share_the_database(file_store):
    _engine, factory = file_store
    from backend.api.dependencies import AuthContext, get_current_auth_context
    from backend.main import app
    from backend.storage.database import get_db

    with factory() as db:
        user = User(username=f"api-user-{uuid4().hex}", display_name="API worker test", status="active")
        project = Project(
            owner=user,
            name=f"api-project-{uuid4().hex[:8]}",
            root_path=f"D:/RemoteAgent/projects/{uuid4().hex}",
            project_type="managed",
            status="active",
        )
        remote_session = SessionRecord(user=user, project=project, status="active", title="API worker test")
        db.add_all([user, project, remote_session])
        db.commit()
        user_id, project_id, session_id = user.id, project.id, remote_session.id

    def override_db():
        db = factory()
        try:
            yield db
            db.commit()
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()

    app.dependency_overrides[get_db] = override_db
    test_context = AuthContext(
        user=user,
        auth_session=None,
        mode="development",
        csrf_token="test-csrf-token",
    )
    app.dependency_overrides[get_current_auth_context] = lambda: test_context
    process = None
    supervisor = None
    try:
        with factory() as db:
            task_owner = db.get(User, user_id)
            registered = TaskService(
                db,
                Settings(app_env="test", worker_adapter="mock"),
            ).create_registered_mock_task(
                task_owner,
                project_id=project_id,
                session_id=session_id,
                task_type="mock",
                description="registered task for Worker process",
                priority=5,
                timeout_seconds=30,
            )
            api_task_id = registered.id

        async def verify_api_visibility():
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
                response = await client.get(
                    f"/api/tasks/{api_task_id}"
                )
                assert response.status_code == 200
                assert response.json()["status"] == "queued"
                assert (
                    response.json()["policy_decision_json"]["risk"]
                    == "low"
                )

        asyncio.run(verify_api_visibility())
        database_url = "sqlite:///" + (factory.kw["bind"].url.database or "").replace("\\", "/")
        environment = os.environ.copy()
        pipe_name = f"RemoteAgent.Test.{uuid4().hex}"
        environment.update(
            {
                "REMOTE_AGENT_DATABASE_URL": database_url,
                "REMOTE_AGENT_SUPERVISOR_PIPE_NAME": pipe_name,
                "REMOTE_AGENT_SUPERVISOR_RECOVERY_INTERVAL": "0.1",
                "REMOTE_AGENT_SUPERVISOR_STARTUP_TIMEOUT": "10",
                "REMOTE_AGENT_APP_ENV": "test",
                "REMOTE_AGENT_WORKER_ADAPTER": "mock",
                "REMOTE_AGENT_WORKER_ID": f"integration-{uuid4().hex}",
                "REMOTE_AGENT_WORKER_POLL_INTERVAL": "0.05",
                "REMOTE_AGENT_WORKER_HEARTBEAT_INTERVAL": "0.1",
                "REMOTE_AGENT_WORKER_STALE_AFTER": "1",
            }
        )
        supervisor = subprocess.Popen(
            [sys.executable, "-m", "backend.process.supervisor_main"],
            cwd=str(__import__("pathlib").Path(__file__).resolve().parents[1]),
            env=environment,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            creationflags=subprocess.CREATE_NEW_PROCESS_GROUP,
        )
        health_client = SupervisorClient(
            pipe_name,
            worker_id="test-health",
            instance_id=str(uuid4()),
            process_id=os.getpid(),
        )
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            try:
                if health_client.health() == "READY":
                    break
            except Exception:
                pass
            if supervisor.poll() is not None:
                pytest.fail(f"Supervisor exited during startup: {supervisor.returncode}")
            time.sleep(0.05)
        else:
            pytest.fail("Supervisor did not become READY")
        process = subprocess.Popen(
            [sys.executable, "-m", "backend.workers.main"],
            cwd=str(__import__("pathlib").Path(__file__).resolve().parents[1]),
            env=environment,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            creationflags=subprocess.CREATE_NEW_PROCESS_GROUP,
        )
        deadline = time.monotonic() + 15
        status = None
        while time.monotonic() < deadline:
            with factory() as db:
                    status = db.get(Task, api_task_id).status
            if status in {"succeeded", "failed", "interrupted"} or process.poll() is not None:
                break
            time.sleep(0.05)
        assert status == "succeeded", f"Independent Worker did not complete the API task; process exit={process.poll()}"
        process.send_signal(signal.CTRL_BREAK_EVENT)
        process.wait(timeout=10)
        with factory() as db:
            record = db.scalar(select(WorkerRecord).where(WorkerRecord.process_id == process.pid))
            assert record is not None and record.status == "stopped"
    finally:
        if process is not None and process.poll() is None:
            try:
                process.send_signal(signal.CTRL_BREAK_EVENT)
                process.wait(timeout=5)
            except (OSError, subprocess.TimeoutExpired):
                process.terminate()
                process.wait(timeout=5)
        if supervisor is not None and supervisor.poll() is None:
            supervisor.terminate()
            supervisor.wait(timeout=5)
        app.dependency_overrides.clear()
