import pytest
from pydantic import ValidationError as PydanticValidationError
from sqlalchemy import select
from uuid import uuid4

from backend.security.redaction import redact_text
from backend.schemas.task import TaskCreate
from backend.services.approval_service import ApprovalService
from backend.services.errors import DomainError
from backend.services.task_service import TaskService
from backend.services.task_state_machine import TaskStateMachine
from backend.settings import Settings
from backend.storage.models import Approval, Task, TaskEvent


def make_task(db, user, project, remote_session, *, requires_approval=True, description="Inspect repository"):
    if requires_approval:
        return TaskService(
            db,
            Settings(app_env="development", worker_adapter="codex"),
        ).create(
            user,
            project_id=project.id,
            session_id=remote_session.id,
            agent_type="codex",
            task_type="agent_task",
            description=description,
            priority=5,
            timeout_seconds=60,
        )
    return TaskService(
        db,
        Settings(app_env="test", worker_adapter="mock"),
    ).create_registered_mock_task(
        user,
        project_id=project.id,
        session_id=remote_session.id,
        task_type="mock",
        description=description,
        priority=5,
        timeout_seconds=60,
    )


def test_task_creation_requires_approval_atomically(db, user, project, remote_session):
    task = make_task(db, user, project, remote_session)
    approval = db.scalar(select(Approval).where(Approval.task_id == task.id))
    events = list(db.scalars(select(TaskEvent).where(TaskEvent.task_id == task.id).order_by(TaskEvent.sequence)))
    assert task.status == "pending_approval"
    assert approval.status == "pending"
    assert [x.sequence for x in events] == [1, 2, 3]
    assert [x.event_type for x in events] == [
        "task.created",
        "task.policy_decision",
        "task.approval_requested",
    ]


def test_task_creation_validation_and_owner_scope(db, user, other_user, project, remote_session):
    with pytest.raises(DomainError):
        TaskService(db).create(other_user, project_id=project.id, session_id=remote_session.id, agent_type="codex", task_type="agent_task", description="x", priority=5, timeout_seconds=None)
    with pytest.raises(DomainError):
        TaskService(db).create(user, project_id=project.id, session_id=remote_session.id, agent_type="other", task_type="agent_task", description="x", priority=5, timeout_seconds=None)
    with pytest.raises(DomainError):
        TaskService(db).create(user, project_id=project.id, session_id=remote_session.id, agent_type="codex", task_type="agent_task", description="  ", priority=5, timeout_seconds=None)


def test_closed_session_or_inactive_project_blocks_task(db, user, project, remote_session):
    remote_session.status = "closed"
    db.commit()
    with pytest.raises(DomainError):
        make_task(db, user, project, remote_session)
    remote_session.status = "active"
    project.status = "archived"
    db.commit()
    with pytest.raises(DomainError):
        make_task(db, user, project, remote_session)


def test_approve_and_reject_update_approval_task_and_events(db, user, project, remote_session):
    service = ApprovalService(db)
    task1 = make_task(db, user, project, remote_session)
    approval1 = db.scalar(select(Approval).where(Approval.task_id == task1.id))
    approved = service.decide(user, approval1.id, approve=True, reason="Reviewed")
    assert approved.status == "approved" and approved.reviewed_by == user.id and approved.reviewed_at is not None
    assert db.get(Task, task1.id).status == "queued"
    assert [e.event_type for e in TaskService(db).events(user, task1.id, after_sequence=0, limit=20)] == [
        "task.created",
        "task.policy_decision",
        "task.approval_requested",
        "task.approval_approved",
        "task.queued",
    ]

    task2 = make_task(db, user, project, remote_session, description="Second task")
    approval2 = db.scalar(select(Approval).where(Approval.task_id == task2.id))
    rejected = service.decide(user, approval2.id, approve=False, reason="Unsafe")
    assert rejected.status == "rejected" and rejected.decision_details == {"reason": "Unsafe"}
    assert db.get(Task, task2.id).status == "cancelled"


def test_approval_cannot_be_decided_twice(db, user, project, remote_session):
    task = make_task(db, user, project, remote_session)
    approval = db.scalar(select(Approval).where(Approval.task_id == task.id))
    service = ApprovalService(db)
    service.decide(user, approval.id, approve=True, reason=None)
    with pytest.raises(DomainError) as error:
        service.decide(user, approval.id, approve=False, reason="second decision")
    assert error.value.status_code == 409


def test_state_machine_allows_running_lifecycle_and_rejects_terminal_reentry(db, user, project, remote_session):
    task = make_task(db, user, project, remote_session, requires_approval=False)
    machine = TaskStateMachine(db)
    machine.transition(task.id, "running", "task.started")
    machine.transition(task.id, "succeeded", "task.succeeded")
    with pytest.raises(DomainError) as error:
        machine.transition(task.id, "queued", "task.queued")
    assert error.value.status_code == 409
    assert db.get(Task, task.id).status == "succeeded"


def test_invalid_approval_skip_and_running_cancel_is_only_a_request(db, user, project, remote_session):
    pending = make_task(db, user, project, remote_session)
    with pytest.raises(DomainError):
        TaskStateMachine(db).transition(pending.id, "running", "task.started")
    running = make_task(db, user, project, remote_session, requires_approval=False, description="Running")
    TaskStateMachine(db).transition(running.id, "running", "task.started")
    requested = TaskService(db).cancel(user, running.id)
    assert requested.status == "running"
    assert db.get(Task, running.id).status == "running"
    cancel_events = list(
        db.scalars(
            select(TaskEvent).where(
                TaskEvent.task_id == running.id,
                TaskEvent.event_type == "task.cancel_requested",
            )
        )
    )
    assert len(cancel_events) == 1
    TaskService(db).cancel(user, running.id)
    assert len(
        list(
            db.scalars(
                select(TaskEvent).where(
                    TaskEvent.task_id == running.id,
                    TaskEvent.event_type == "task.cancel_requested",
                )
            )
        )
    ) == 1


def test_task_create_validation_field_defaults_none_and_accepts_object():
    base = {"project_id": uuid4(), "session_id": uuid4(), "task_type": "agent_task", "description": "x"}
    assert TaskCreate(**base).validation is None
    assert TaskCreate(**base, validation=None).validation is None
    spec = {"version": 1, "mode": "all", "rules": [{"id": "a", "type": "contains", "value": "x"}]}
    assert TaskCreate(**base, validation=spec).validation == spec


@pytest.mark.parametrize("bad", [[], ["a"], "x", 1, 1.5, True])
def test_task_create_validation_rejects_non_object(bad):
    base = {"project_id": uuid4(), "session_id": uuid4(), "task_type": "agent_task", "description": "x"}
    with pytest.raises(PydanticValidationError):
        TaskCreate(**base, validation=bad)


def test_task_create_with_validation_persists_spec_event(db, user, project, remote_session):
    spec = {
        "version": 1,
        "mode": "all",
        "rules": [{"id": "probe_id", "type": "contains", "value": "RA-2026-001"}],
    }
    task = TaskService(db).create(
        user,
        project_id=project.id,
        session_id=remote_session.id,
        agent_type="codex",
        task_type="agent_task",
        description="Inspect",
        priority=5,
        timeout_seconds=60,
        validation=spec,
    )
    events = list(db.scalars(select(TaskEvent).where(TaskEvent.task_id == task.id).order_by(TaskEvent.sequence)))
    assert [e.event_type for e in events] == [
        "task.created",
        "task.policy_decision",
        "task.approval_requested",
        "task.validation_spec",
    ]
    stored = events[-1].metadata_json
    assert stored["version"] == 1
    assert stored["validator_version"] == "r5-1"
    assert stored["rules"][0] == {
        "id": "probe_id",
        "type": "contains",
        "value": "RA-2026-001",
        "case_sensitive": True,
        "normalize_whitespace": False,
    }


def test_task_create_without_validation_has_no_spec_event(db, user, project, remote_session):
    task = make_task(db, user, project, remote_session)
    events = list(db.scalars(select(TaskEvent).where(TaskEvent.task_id == task.id)))
    assert all(event.event_type != "task.validation_spec" for event in events)


def test_task_create_rejects_invalid_validation_before_write(db, user, project, remote_session):
    before = len(list(db.scalars(select(Task).where(Task.project_id == project.id))))
    with pytest.raises(DomainError) as error:
        TaskService(db).create(
            user,
            project_id=project.id,
            session_id=remote_session.id,
            agent_type="codex",
            task_type="agent_task",
            description="Inspect",
            priority=5,
            timeout_seconds=60,
            validation={"version": 2, "mode": "all", "rules": [{"id": "a", "type": "contains", "value": "x"}]},
        )
    assert error.value.status_code == 422
    after = len(list(db.scalars(select(Task).where(Task.project_id == project.id))))
    assert after == before


def test_task_create_rejects_file_absent_validation(db, user, project, remote_session):
    with pytest.raises(DomainError) as error:
        TaskService(db).create(
            user,
            project_id=project.id,
            session_id=remote_session.id,
            agent_type="codex",
            task_type="agent_task",
            description="Inspect",
            priority=5,
            timeout_seconds=60,
            validation={
                "version": 1,
                "mode": "all",
                "rules": [{"id": "f", "type": "file_absent", "path": "tmp.txt"}],
            },
        )
    assert error.value.status_code == 422


def test_task_create_rejects_spec_altered_by_redaction(db, user, project, remote_session):
    spec = {
        "version": 1,
        "mode": "all",
        "rules": [{"id": "a", "type": "contains", "value": "token=secret123"}],
    }
    with pytest.raises(DomainError) as error:
        TaskService(db).create(
            user,
            project_id=project.id,
            session_id=remote_session.id,
            agent_type="codex",
            task_type="agent_task",
            description="Inspect",
            priority=5,
            timeout_seconds=60,
            validation=spec,
        )
    assert error.value.status_code == 422


def test_task_create_rejects_oversized_spec(db, user, project, remote_session, monkeypatch):
    import backend.services.result_validator as module

    monkeypatch.setattr(module, "MAX_SPEC_BYTES", 64)
    spec = {"version": 1, "mode": "all", "rules": [{"id": "a", "type": "contains", "value": "x" * 100}]}
    with pytest.raises(DomainError) as error:
        TaskService(db).create(
            user,
            project_id=project.id,
            session_id=remote_session.id,
            agent_type="codex",
            task_type="agent_task",
            description="Inspect",
            priority=5,
            timeout_seconds=60,
            validation=spec,
        )
    assert error.value.status_code == 422


def test_cancel_pending_task_expires_approval_and_records_terminal_event(db, user, project, remote_session):
    task = make_task(db, user, project, remote_session)
    cancelled = TaskService(db).cancel(user, task.id)
    approval = db.scalar(select(Approval).where(Approval.task_id == task.id))
    assert cancelled.status == "cancelled" and approval.status == "expired"
    assert TaskService(db).events(user, task.id, after_sequence=3, limit=10)[0].event_type == "task.cancelled"


def test_event_sequence_is_per_task_and_after_sequence_filters(db, user, project, remote_session):
    first = make_task(db, user, project, remote_session, requires_approval=False)
    second = make_task(db, user, project, remote_session, requires_approval=False, description="Another")
    TaskStateMachine(db).transition(first.id, "running", "task.started")
    events = TaskService(db).events(user, first.id, after_sequence=1, limit=10)
    assert [e.sequence for e in events] == [2, 3, 4]
    assert TaskService(db).events(user, second.id, after_sequence=0, limit=10)[0].sequence == 1


def test_event_content_and_metadata_redact_common_credentials():
    assert redact_text("api_key=abc123") == "api_key=[REDACTED]"


def test_task_and_events_roll_back_together_when_event_write_fails(db, user, project, remote_session, monkeypatch):
    import backend.services.task_service as module
    from sqlalchemy import func

    def fail_event(*_args, **_kwargs):
        raise RuntimeError("simulated event storage failure")

    monkeypatch.setattr(module, "append_event", fail_event)
    with pytest.raises(RuntimeError):
        make_task(db, user, project, remote_session)
    db.rollback()
    assert db.scalar(select(func.count()).select_from(Task)) == 0
    assert db.scalar(select(func.count()).select_from(Approval)) == 0
