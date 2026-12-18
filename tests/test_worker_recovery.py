from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, event, select
from sqlalchemy.orm import sessionmaker

from backend.adapters.mock_adapter import MockAdapter
from backend.process.ipc import SupervisorUnavailable
from backend.settings import Settings
from backend.storage.models import Project, SessionRecord, Task, TaskEvent, User, Worker as WorkerRecord
from backend.storage.models.base import utc_now
from backend.workers.worker import Worker


@pytest.fixture
def db_factory(tmp_path):
    engine = create_engine(
        f"sqlite:///{(tmp_path / 'recovery.sqlite3').as_posix()}",
        connect_args={"check_same_thread": False},
    )

    @event.listens_for(engine, "connect")
    def configure_sqlite(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("PRAGMA busy_timeout=5000")

    from backend.storage.models import Base

    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, expire_on_commit=False, autoflush=False)
    yield factory
    engine.dispose()


class FailingSupervisor:
    """close() always fails as if the Supervisor were unreachable."""

    def close(self):
        raise SupervisorUnavailable("simulated supervisor outage")


class ConfirmedSupervisor:
    """Minimal remote-shaped supervisor for the stop-confirmed shortcut path."""

    def __init__(self):
        self.bound = None

    def bind_execution(self, task_id, execution_id, job_id):
        self.bound = (task_id, execution_id, job_id)

    def close(self):
        raise AssertionError("close() should not be called when stop is already confirmed")

    def acknowledge_finished(self):
        pass


def seed_running(factory, worker_id, instance_id):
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
            agent_type="codex",
            task_type="codex",
            description="recovery test",
            status="running",
            priority=5,
            queued_at=utc_now(),
            started_at=utc_now(),
            policy_decision_required=False,
        )
        db.add_all([user, project, remote_session, task])
        db.flush()
        execution_id = uuid4()
        job_id = uuid4()
        db.add(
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
        )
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


def make_worker(factory, worker_id, *, supervisor=None):
    return Worker(
        factory,
        Settings(worker_recovery_max_attempts=2, worker_recovery_backoff_seconds=0),
        adapter=MockAdapter(),
        process_supervisor=supervisor or FailingSupervisor(),
        worker_id=worker_id,
    )


def add_event(factory, task_id, event_type, *, metadata=None, content=None):
    from sqlalchemy import func

    with factory() as db:
        last = db.scalar(
            select(func.max(TaskEvent.sequence)).where(TaskEvent.task_id == task_id)
        ) or 0
        db.add(
            TaskEvent(
                task_id=task_id,
                sequence=last + 1,
                event_type=event_type,
                content=content,
                metadata_json=metadata,
                created_at=utc_now(),
            )
        )
        db.commit()


def seed_manual_review(factory, task_id, execution_id=None, job_id=None):
    metadata = None
    if execution_id is not None:
        metadata = {"execution_id": str(execution_id), "job_id": str(job_id)}
    add_event(factory, task_id, "recovery.manual_review_required", metadata=metadata)


def test_owned_claim_from_db_rebuilds_identity(db_factory):
    worker_id = f"w-{uuid4().hex}"
    worker = make_worker(db_factory, worker_id)
    task_id, execution_id, job_id = seed_running(db_factory, worker_id, worker.instance_id)

    claim = worker._owned_claim_from_db()
    assert claim is not None
    assert claim.task_id == task_id
    assert claim.execution_id == execution_id
    assert claim.job_id == job_id


def test_owned_claim_from_db_fails_closed_on_ambiguity(db_factory):
    worker_id = f"w-{uuid4().hex}"
    worker = make_worker(db_factory, worker_id)
    task_id, _execution_id, _job_id = seed_running(db_factory, worker_id, worker.instance_id)
    with db_factory() as db:
        db.add(
            TaskEvent(
                task_id=task_id,
                sequence=2,
                event_type="execution.created",
                metadata_json={
                    "execution_id": str(uuid4()),
                    "job_id": str(uuid4()),
                    "worker_id": worker_id,
                    "worker_instance_id": str(worker.instance_id),
                },
                created_at=utc_now(),
            )
        )
        db.commit()

    assert worker._owned_claim_from_db() is None


def test_record_manual_review_is_deduped(db_factory):
    worker_id = f"w-{uuid4().hex}"
    worker = make_worker(db_factory, worker_id)
    task_id, execution_id, job_id = seed_running(db_factory, worker_id, worker.instance_id)
    from backend.workers.scheduler import ExecutionClaim

    claim = ExecutionClaim(task_id, execution_id, job_id)
    worker._record_manual_review(claim, "first")
    worker._record_manual_review(claim, "second")
    with db_factory() as db:
        events = list(
            db.scalars(
                select(TaskEvent).where(
                    TaskEvent.task_id == task_id,
                    TaskEvent.event_type == "recovery.manual_review_required",
                )
            )
        )
    assert len(events) == 1


def test_recovery_retains_lock_when_supervisor_unavailable(db_factory):
    worker_id = f"w-{uuid4().hex}"
    worker = make_worker(db_factory, worker_id)
    task_id, _e, _j = seed_running(db_factory, worker_id, worker.instance_id)

    # Retry up to the configured limit; the lock must never be released.
    for _ in range(3):
        assert worker._recover_owned_task() is False

    with db_factory() as db:
        assert db.get(Task, task_id).status == "running"
        record = db.scalar(select(WorkerRecord).where(WorkerRecord.worker_id == worker_id))
        assert record.current_task_id == task_id
        manual = list(
            db.scalars(
                select(TaskEvent).where(
                    TaskEvent.task_id == task_id,
                    TaskEvent.event_type == "recovery.manual_review_required",
                )
            )
        )
        assert len(manual) == 1


def test_recovery_finalizes_interrupted_after_stop_confirmed(db_factory):
    worker_id = f"w-{uuid4().hex}"
    supervisor = ConfirmedSupervisor()
    worker = make_worker(db_factory, worker_id, supervisor=supervisor)
    task_id, execution_id, job_id = seed_running(db_factory, worker_id, worker.instance_id)
    worker._remote_supervisor = True
    with db_factory() as db:
        db.add(
            TaskEvent(
                task_id=task_id,
                sequence=2,
                event_type="process.stop_confirmed",
                metadata_json={
                    "execution_id": str(execution_id),
                    "job_id": str(job_id),
                    "reason": "execution_finished",
                },
                created_at=utc_now(),
            )
        )
        db.commit()

    assert worker._recover_owned_task() is True
    with db_factory() as db:
        assert db.get(Task, task_id).status == "interrupted"
        record = db.scalar(select(WorkerRecord).where(WorkerRecord.worker_id == worker_id))
        assert record.current_task_id is None
        assert supervisor.bound == (str(task_id), str(execution_id), str(job_id))


def test_recovery_respects_cancel_requested(db_factory):
    worker_id = f"w-{uuid4().hex}"
    supervisor = ConfirmedSupervisor()
    worker = make_worker(db_factory, worker_id, supervisor=supervisor)
    task_id, execution_id, job_id = seed_running(db_factory, worker_id, worker.instance_id)
    worker._remote_supervisor = True
    with db_factory() as db:
        db.add_all(
            [
                TaskEvent(
                    task_id=task_id,
                    sequence=2,
                    event_type="task.cancel_requested",
                    created_at=utc_now(),
                ),
                TaskEvent(
                    task_id=task_id,
                    sequence=3,
                    event_type="process.stop_confirmed",
                    metadata_json={
                        "execution_id": str(execution_id),
                        "job_id": str(job_id),
                        "reason": "execution_finished",
                    },
                    created_at=utc_now(),
                ),
            ]
        )
        db.commit()

    assert worker._recover_owned_task() is True
    with db_factory() as db:
        assert db.get(Task, task_id).status == "cancelled"
        record = db.scalar(select(WorkerRecord).where(WorkerRecord.worker_id == worker_id))
        assert record.current_task_id is None


def test_manual_review_blocks_recovery_even_when_supervisor_available(db_factory):
    worker_id = f"w-{uuid4().hex}"
    supervisor = ConfirmedSupervisor()
    worker = make_worker(db_factory, worker_id, supervisor=supervisor)
    task_id, execution_id, job_id = seed_running(db_factory, worker_id, worker.instance_id)
    seed_manual_review(db_factory, task_id, execution_id, job_id)

    assert worker._recover_owned_task() is False
    assert supervisor.bound is None
    with db_factory() as db:
        assert db.get(Task, task_id).status == "running"
        record = db.scalar(select(WorkerRecord).where(WorkerRecord.worker_id == worker_id))
        assert record.current_task_id == task_id
        terminal = db.scalar(
            select(TaskEvent.id).where(
                TaskEvent.task_id == task_id,
                TaskEvent.event_type.in_(["task.interrupted", "task.cancelled"]),
            )
        )
        assert terminal is None


def test_manual_review_blocks_recovery_after_attempt_reset(db_factory):
    worker_id = f"w-{uuid4().hex}"
    supervisor = ConfirmedSupervisor()
    worker = make_worker(db_factory, worker_id, supervisor=supervisor)
    task_id, execution_id, job_id = seed_running(db_factory, worker_id, worker.instance_id)
    seed_manual_review(db_factory, task_id, execution_id, job_id)
    worker._recovery_attempts = 0  # simulate a fresh counter

    assert worker._recover_owned_task() is False
    with db_factory() as db:
        assert db.get(Task, task_id).status == "running"
        record = db.scalar(select(WorkerRecord).where(WorkerRecord.worker_id == worker_id))
        assert record.current_task_id == task_id


def test_manual_review_blocks_recovery_when_identity_ambiguous(db_factory):
    worker_id = f"w-{uuid4().hex}"
    supervisor = ConfirmedSupervisor()
    worker = make_worker(db_factory, worker_id, supervisor=supervisor)
    task_id, _execution_id, _job_id = seed_running(db_factory, worker_id, worker.instance_id)
    # Make execution identity ambiguous for this Worker instance.
    add_event(
        db_factory,
        task_id,
        "execution.created",
        metadata={
            "execution_id": str(uuid4()),
            "job_id": str(uuid4()),
            "worker_id": worker_id,
            "worker_instance_id": str(uuid4()),
        },
    )
    seed_manual_review(db_factory, task_id)

    assert worker._recover_owned_task() is False
    with db_factory() as db:
        assert db.get(Task, task_id).status == "running"
        record = db.scalar(select(WorkerRecord).where(WorkerRecord.worker_id == worker_id))
        assert record.current_task_id == task_id


def test_finish_interrupted_with_cancel_becomes_cancelled(db_factory):
    from backend.workers.scheduler import ExecutionClaim

    worker_id = f"w-{uuid4().hex}"
    supervisor = ConfirmedSupervisor()
    worker = make_worker(db_factory, worker_id, supervisor=supervisor)
    task_id, execution_id, job_id = seed_running(db_factory, worker_id, worker.instance_id)
    worker._remote_supervisor = True
    add_event(
        db_factory,
        task_id,
        "process.stop_confirmed",
        metadata={"execution_id": str(execution_id), "job_id": str(job_id), "reason": "execution_finished"},
    )
    add_event(db_factory, task_id, "task.cancel_requested")

    worker._finish(
        task_id,
        "interrupted",
        "task.interrupted",
        content="recovery",
        error_message="recovery",
        claim=ExecutionClaim(task_id, execution_id, job_id),
    )
    with db_factory() as db:
        assert db.get(Task, task_id).status == "cancelled"
        record = db.scalar(select(WorkerRecord).where(WorkerRecord.worker_id == worker_id))
        assert record.current_task_id is None
