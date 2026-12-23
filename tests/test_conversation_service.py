from datetime import UTC, datetime
from uuid import uuid4

import pytest
from sqlalchemy import func, select, update

from backend.services.approval_service import ApprovalService
from backend.services.conversation_message_service import (
    ConversationMessageService,
    NATURAL_LANGUAGE_TIMEOUT_SECONDS,
)
from backend.services.conversation_projection import (
    project_task_assistant_message,
)
from backend.services.conversation_service import ConversationService
from backend.services.errors import DomainError
from backend.services.session_service import SessionService
from backend.services.task_service import TaskService
from backend.services.task_state_machine import TaskStateMachine
from backend.settings import Settings
from backend.storage.models import (
    Approval,
    Conversation,
    ConversationMessage,
    Project,
    SessionRecord,
    Task,
)


def _message_service(db, task_service=None):
    return ConversationMessageService(
        db,
        settings=Settings(
            app_env="development",
            worker_adapter="codex",
            codex_sandbox="read-only",
        ),
        task_service=task_service,
    )


def _append(
    db,
    user,
    conversation,
    project,
    remote_session,
    *,
    content="Inspect the repository read-only",
    client_message_id=None,
):
    return _message_service(db).append_user_message(
        user,
        conversation.id,
        project_id=project.id,
        session_id=remote_session.id,
        content=content,
        client_message_id=client_message_id or str(uuid4()),
    )


def _approve_and_run(db, user, result):
    ApprovalService(db).decide(
        user,
        result.approval_id,
        approve=True,
        reason="Reviewed",
    )
    TaskStateMachine(db).transition(
        result.task_id,
        "running",
        "task.started",
    )


def test_conversation_create_is_empty_active_and_owner_scoped(
    db,
    user,
    other_user,
):
    service = ConversationService(db)
    created = service.create(user, title="  Architecture chat  ")

    assert created.status == "active"
    assert created.title == "Architecture chat"
    assert created.last_message_at is None
    assert db.scalar(select(func.count()).select_from(SessionRecord)) == 0
    assert db.scalar(select(func.count()).select_from(Task)) == 0

    assert service.get(user, created.id).id == created.id
    with pytest.raises(DomainError) as error:
        service.get(other_user, created.id)
    assert error.value.status_code == 404
    with pytest.raises(DomainError) as error:
        service.archive(other_user, created.id)
    assert error.value.status_code == 404


def test_conversation_list_paginates_filters_and_sorts_by_activity(db, user):
    service = ConversationService(db)
    first = service.create(user, title="first")
    second = service.create(user, title="second")
    third = service.create(user, title="third")
    archived = service.create(user, title="archived")
    service.archive(user, archived.id)

    first.last_message_at = datetime(2026, 1, 3, tzinfo=UTC)
    second.created_at = datetime(2026, 1, 2, tzinfo=UTC)
    third.created_at = datetime(2026, 1, 1, tzinfo=UTC)
    db.commit()

    active = service.list(user, offset=0, limit=2, status="active")
    next_page = service.list(user, offset=2, limit=2, status="active")

    assert [item.id for item in active] == [first.id, second.id]
    assert [item.id for item in next_page] == [third.id]
    assert [item.id for item in service.list(
        user,
        offset=0,
        limit=10,
        status="archived",
    )] == [archived.id]
    with pytest.raises(DomainError) as error:
        service.list(user, offset=-1, limit=10)
    assert error.value.status_code == 422


def test_conversation_archive_is_idempotent_and_preserves_history(
    db,
    user,
    project,
    remote_session,
):
    conversation = ConversationService(db).create(user, title="Archive me")
    result = _append(db, user, conversation, project, remote_session)

    _approve_and_run(db, user, result)
    TaskStateMachine(db).transition(
        result.task_id,
        "succeeded",
        "task.succeeded",
        result_summary="done",
    )
    archived = ConversationService(db).archive(user, conversation.id)
    archived_again = ConversationService(db).archive(user, conversation.id)

    assert archived.status == "archived"
    assert archived_again.status == "archived"
    assert db.scalar(
        select(func.count())
        .select_from(ConversationMessage)
        .where(ConversationMessage.conversation_id == conversation.id)
    ) == 2
    assert db.get(Task, result.task_id) is not None
    with pytest.raises(DomainError) as error:
        _append(
            db,
            user,
            conversation,
            project,
            remote_session,
            client_message_id=str(uuid4()),
        )
    assert error.value.status_code == 409
    assert error.value.detail == "conversation_archived"


def test_conversation_archive_is_rejected_while_turn_is_active(
    db,
    user,
    project,
    remote_session,
):
    conversation = ConversationService(db).create(user, title="Busy")
    _append(db, user, conversation, project, remote_session)

    with pytest.raises(DomainError) as error:
        ConversationService(db).archive(user, conversation.id)
    assert error.value.status_code == 409
    assert error.value.detail == "conversation_busy"


def test_append_creates_one_atomic_turn_and_associates_project_session(
    db,
    user,
    project,
    remote_session,
):
    conversation = ConversationService(db).create(user, title="Turn")
    result = _append(
        db,
        user,
        conversation,
        project,
        remote_session,
        content="  Inspect the source layout  ",
        client_message_id="client-1",
    )

    assert result.created is True
    assert result.user_message.sequence == 1
    assert result.user_message.role == "user"
    assert result.user_message.status == "completed"
    assert result.user_message.content == "Inspect the source layout"
    assert result.user_message.task_id == result.task_id
    assert result.assistant_message.sequence == 2
    assert result.assistant_message.role == "assistant"
    assert result.assistant_message.status == "pending"
    assert result.assistant_message.task_id == result.task_id
    task = db.get(Task, result.task_id)
    assert task.project_id == project.id
    assert task.session_id == remote_session.id
    assert task.status == "pending_approval"
    assert task.description == result.user_message.content
    assert task.timeout_seconds == NATURAL_LANGUAGE_TIMEOUT_SECONDS
    assert task.timeout_seconds == 300
    assert result.approval_status == "pending"
    assert result.task_status == "pending_approval"
    assert db.get(SessionRecord, remote_session.id).conversation_id == conversation.id
    persisted = db.get(Conversation, conversation.id)
    assert persisted.last_message_at is not None
    assert persisted.updated_at >= result.user_message.created_at


def test_client_message_id_is_idempotent_and_conflicts_on_changed_content(
    db,
    user,
    project,
    remote_session,
):
    conversation = ConversationService(db).create(user)
    first = _append(
        db,
        user,
        conversation,
        project,
        remote_session,
        content="same content",
        client_message_id="stable-id",
    )
    replay = _append(
        db,
        user,
        conversation,
        project,
        remote_session,
        content="same content",
        client_message_id="stable-id",
    )

    assert first.created is True
    assert replay.created is False
    assert replay.task_id == first.task_id
    assert replay.user_message.id == first.user_message.id
    assert replay.assistant_message.id == first.assistant_message.id
    assert db.scalar(select(func.count()).select_from(Task)) == 1
    assert db.scalar(select(func.count()).select_from(ConversationMessage)) == 2

    with pytest.raises(DomainError) as error:
        _append(
            db,
            user,
            conversation,
            project,
            remote_session,
            content="different content",
            client_message_id="stable-id",
        )
    assert error.value.status_code == 409
    assert error.value.detail == "idempotency_conflict"


def test_conversation_busy_rejects_second_turn_until_terminal(
    db,
    user,
    project,
    remote_session,
):
    conversation = ConversationService(db).create(user)
    first = _append(db, user, conversation, project, remote_session)
    with pytest.raises(DomainError) as error:
        _append(
            db,
            user,
            conversation,
            project,
            remote_session,
            content="Second turn",
            client_message_id="second",
        )
    assert error.value.status_code == 409
    assert error.value.detail == "conversation_busy"

    _approve_and_run(db, user, first)
    TaskStateMachine(db).transition(
        first.task_id,
        "succeeded",
        "task.succeeded",
        result_summary="done",
    )
    second = _append(
        db,
        user,
        conversation,
        project,
        remote_session,
        content="Second turn",
        client_message_id="second",
    )
    assert second.created is True
    assert second.user_message.sequence == 3
    assert second.assistant_message.sequence == 4
    assert db.scalar(select(func.count()).select_from(Task)) == 2
    assert db.scalar(select(func.count()).select_from(Approval)) == 2


def test_messages_paginate_in_stable_sequence_order(
    db,
    user,
    project,
    remote_session,
):
    conversation = ConversationService(db).create(user)
    first = _append(db, user, conversation, project, remote_session)
    _approve_and_run(db, user, first)
    TaskStateMachine(db).transition(
        first.task_id,
        "succeeded",
        "task.succeeded",
        result_summary="done",
    )
    second = _append(
        db,
        user,
        conversation,
        project,
        remote_session,
        content="Second",
    )
    messages = _message_service(db).list_messages(
        user,
        conversation.id,
        after_sequence=1,
        limit=2,
    )

    assert [item.sequence for item in messages] == [2, 3]
    assert messages[0].id == first.assistant_message.id
    assert messages[1].id == second.user_message.id
    with pytest.raises(DomainError) as error:
        _message_service(db).list_messages(
            user,
            conversation.id,
            after_sequence=-1,
            limit=2,
        )
    assert error.value.status_code == 422


def test_different_conversations_can_have_independent_active_turns(
    db,
    user,
    project,
    remote_session,
):
    second_session = SessionService(db).create(
        user,
        project_id=project.id,
        title="Second context",
    )
    first_conversation = ConversationService(db).create(user, title="One")
    second_conversation = ConversationService(db).create(user, title="Two")

    first = _append(
        db,
        user,
        first_conversation,
        project,
        remote_session,
    )
    second = _append(
        db,
        user,
        second_conversation,
        project,
        second_session,
    )
    assert first.task_id != second.task_id
    assert first.user_message.sequence == 1
    assert second.user_message.sequence == 1
    assert db.scalar(select(func.count()).select_from(Task)) == 2


def test_message_operations_enforce_conversation_owner(
    db,
    user,
    other_user,
    project,
    remote_session,
):
    conversation = ConversationService(db).create(user)
    result = _append(db, user, conversation, project, remote_session)
    service = _message_service(db)

    with pytest.raises(DomainError) as error:
        service.list_messages(
            other_user,
            conversation.id,
            after_sequence=0,
            limit=10,
        )
    assert error.value.status_code == 404
    with pytest.raises(DomainError) as error:
        service.append_user_message(
            other_user,
            conversation.id,
            project_id=project.id,
            session_id=remote_session.id,
            content="unauthorized",
            client_message_id="other",
        )
    assert error.value.status_code == 404
    with pytest.raises(DomainError) as error:
        service.complete_assistant_message(
            other_user,
            result.assistant_message.id,
            "unauthorized",
        )
    assert error.value.status_code == 404


def test_append_validates_project_session_scope_status_and_match(
    db,
    user,
    other_user,
    project,
    remote_session,
):
    conversation = ConversationService(db).create(user)
    service = _message_service(db)
    other_project = Project(
        owner=other_user,
        name="Other",
        root_path=f"{project.root_path}-other",
        project_type="existing",
        status="active",
    )
    second_project = Project(
        owner=user,
        name="Second",
        root_path=f"{project.root_path}-second",
        project_type="existing",
        status="active",
    )
    db.add_all([other_project, second_project])
    db.flush()
    other_session = SessionRecord(
        user_id=other_user.id,
        project_id=other_project.id,
        title="Other session",
        status="active",
    )
    db.add(other_session)
    db.commit()

    with pytest.raises(DomainError) as error:
        service.append_user_message(
            user,
            conversation.id,
            project_id=other_project.id,
            session_id=remote_session.id,
            content="x",
            client_message_id="scope-project",
        )
    assert error.value.status_code == 404
    with pytest.raises(DomainError) as error:
        service.append_user_message(
            user,
            conversation.id,
            project_id=project.id,
            session_id=other_session.id,
            content="x",
            client_message_id="scope-session",
        )
    assert error.value.status_code == 404
    with pytest.raises(DomainError) as error:
        service.append_user_message(
            user,
            conversation.id,
            project_id=second_project.id,
            session_id=remote_session.id,
            content="x",
            client_message_id="mismatch",
        )
    assert error.value.status_code == 409

    remote_session.status = "closed"
    db.commit()
    with pytest.raises(DomainError) as error:
        service.append_user_message(
            user,
            conversation.id,
            project_id=project.id,
            session_id=remote_session.id,
            content="x",
            client_message_id="closed",
        )
    assert error.value.status_code == 409
    remote_session.status = "active"
    project.status = "archived"
    db.commit()
    with pytest.raises(DomainError) as error:
        service.append_user_message(
            user,
            conversation.id,
            project_id=project.id,
            session_id=remote_session.id,
            content="x",
            client_message_id="inactive",
        )
    assert error.value.status_code == 409
    assert db.scalar(select(func.count()).select_from(ConversationMessage)) == 0


def test_session_cannot_be_shared_by_two_conversations(
    db,
    user,
    project,
    remote_session,
):
    first = ConversationService(db).create(user, title="first")
    second = ConversationService(db).create(user, title="second")
    _append(db, user, first, project, remote_session)

    with pytest.raises(DomainError) as error:
        _append(db, user, second, project, remote_session)
    assert error.value.status_code == 409
    assert db.get(Conversation, second.id).last_message_at is None


def test_task_creation_failure_rolls_back_entire_turn(
    db,
    user,
    project,
    remote_session,
):
    class FailingTaskService:
        def create(self, *_args, **_kwargs):
            raise DomainError(409, "task creation failed")

    conversation = ConversationService(db).create(user)
    with pytest.raises(DomainError) as error:
        _message_service(db, task_service=FailingTaskService()).append_user_message(
            user,
            conversation.id,
            project_id=project.id,
            session_id=remote_session.id,
            content="Do not persist",
            client_message_id="rollback-1",
        )
    assert error.value.status_code == 409
    assert db.scalar(select(func.count()).select_from(ConversationMessage)) == 0
    assert db.scalar(select(func.count()).select_from(Task)) == 0
    assert db.scalar(select(func.count()).select_from(Approval)) == 0
    assert db.get(SessionRecord, remote_session.id).conversation_id is None
    assert db.get(Conversation, conversation.id).last_message_at is None


def test_missing_approval_rolls_back_task_user_and_assistant_messages(
    db,
    user,
    project,
    remote_session,
):
    class TaskWithoutApprovalService:
        def create(
            self,
            current_user,
            *,
            project_id,
            session_id,
            agent_type,
            task_type,
            description,
            priority,
            timeout_seconds,
            validation=None,
        ):
            task = Task(
                session_id=session_id,
                project_id=project_id,
                user_id=current_user.id,
                agent_type=agent_type,
                task_type=task_type,
                description=description,
                status="pending_approval",
                priority=priority,
                timeout_seconds=timeout_seconds,
                policy_decision_required=True,
            )
            db.add(task)
            db.flush()
            return task

    conversation = ConversationService(db).create(user)
    with pytest.raises(DomainError) as error:
        _message_service(
            db,
            task_service=TaskWithoutApprovalService(),
        ).append_user_message(
            user,
            conversation.id,
            project_id=project.id,
            session_id=remote_session.id,
            content="Need approval",
            client_message_id="rollback-approval",
        )
    assert error.value.status_code == 409
    assert error.value.detail == "Task approval could not be created"
    assert db.scalar(select(func.count()).select_from(ConversationMessage)) == 0
    assert db.scalar(select(func.count()).select_from(Task)) == 0
    assert db.scalar(select(func.count()).select_from(Approval)) == 0


@pytest.mark.parametrize(
    ("task_status", "message_status", "content", "error_code"),
    [
        ("failed", "failed", "任务执行失败。", "task_failed"),
        ("timed_out", "failed", "任务执行超时。", "task_timed_out"),
        ("interrupted", "failed", "任务执行中断。", "task_interrupted"),
    ],
)
def test_failed_timeout_and_interrupted_projection(
    db,
    user,
    project,
    remote_session,
    task_status,
    message_status,
    content,
    error_code,
):
    conversation = ConversationService(db).create(user)
    result = _append(db, user, conversation, project, remote_session)
    _approve_and_run(db, user, result)
    TaskStateMachine(db).transition(
        result.task_id,
        task_status,
        f"task.{task_status}",
        error_message="private execution detail",
    )

    message = db.get(ConversationMessage, result.assistant_message.id)
    db.refresh(message)
    assert message.status == message_status
    assert message.content == content
    assert message.metadata_json == {
        "task_status": task_status,
        "error_code": error_code,
    }
    assert "private execution detail" not in message.content


def test_succeeded_projection_and_blank_answer_fallbacks(
    db,
    user,
    project,
    remote_session,
):
    conversation = ConversationService(db).create(user)
    answer_turn = _append(
        db,
        user,
        conversation,
        project,
        remote_session,
        content="first",
    )
    _approve_and_run(db, user, answer_turn)
    task = db.get(Task, answer_turn.task_id)
    task.final_answer = "  final answer  "
    db.flush()
    TaskStateMachine(db).transition(
        answer_turn.task_id,
        "succeeded",
        "task.succeeded",
    )
    message = db.get(ConversationMessage, answer_turn.assistant_message.id)
    db.refresh(message)
    assert message.status == "completed"
    assert message.content == "final answer"

    blank_turn = _append(
        db,
        user,
        conversation,
        project,
        remote_session,
        content="second",
    )
    _approve_and_run(db, user, blank_turn)
    task = db.get(Task, blank_turn.task_id)
    task.final_answer = "  \n\t "
    task.result_summary = "summary must not replace an explicit blank answer"
    db.flush()
    TaskStateMachine(db).transition(
        blank_turn.task_id,
        "succeeded",
        "task.succeeded",
    )
    message = db.get(ConversationMessage, blank_turn.assistant_message.id)
    db.refresh(message)
    assert message.status == "completed"
    assert message.content == "最终答案为空。"


def test_success_uses_result_summary_when_final_answer_is_null(
    db,
    user,
    project,
    remote_session,
):
    conversation = ConversationService(db).create(user)
    result = _append(db, user, conversation, project, remote_session)
    _approve_and_run(db, user, result)
    TaskStateMachine(db).transition(
        result.task_id,
        "succeeded",
        "task.succeeded",
        result_summary="compact summary",
    )
    message = db.get(ConversationMessage, result.assistant_message.id)
    db.refresh(message)
    assert message.status == "completed"
    assert message.content == "compact summary"


def test_projection_sees_final_answer_with_worker_autoflush_disabled(
    db,
    user,
    project,
    remote_session,
):
    conversation = ConversationService(db).create(user)
    result = _append(db, user, conversation, project, remote_session)
    _approve_and_run(db, user, result)

    previous_autoflush = db.autoflush
    db.autoflush = False
    try:
        task = db.get(Task, result.task_id)
        task.final_answer = "worker final answer"
        TaskStateMachine(db).transition(
            result.task_id,
            "succeeded",
            "task.succeeded",
        )
    finally:
        db.autoflush = previous_autoflush

    message = db.get(ConversationMessage, result.assistant_message.id)
    db.refresh(message)
    assert message.status == "completed"
    assert message.content == "worker final answer"


def test_pending_task_cancel_and_approval_rejection_project_cancelled(
    db,
    user,
    project,
    remote_session,
):
    first_conversation = ConversationService(db).create(user, title="cancel")
    cancelled = _append(
        db,
        user,
        first_conversation,
        project,
        remote_session,
        content="cancel pending",
    )
    TaskService(db).cancel(user, cancelled.task_id)
    message = db.get(ConversationMessage, cancelled.assistant_message.id)
    db.refresh(message)
    assert message.status == "cancelled"
    assert message.content == "任务已取消。"

    second_session = SessionService(db).create(
        user,
        project_id=project.id,
        title="second",
    )
    second_conversation = ConversationService(db).create(user, title="reject")
    rejected = _append(
        db,
        user,
        second_conversation,
        project,
        second_session,
        content="reject approval",
    )
    ApprovalService(db).decide(
        user,
        rejected.approval_id,
        approve=False,
        reason="Not allowed",
    )
    message = db.get(ConversationMessage, rejected.assistant_message.id)
    db.refresh(message)
    assert message.status == "cancelled"
    assert message.content == "任务已取消。"


def test_terminal_projection_is_cas_and_never_overwrites(
    db,
    user,
    project,
    remote_session,
):
    conversation = ConversationService(db).create(user)
    result = _append(db, user, conversation, project, remote_session)
    _approve_and_run(db, user, result)
    task = db.get(Task, result.task_id)
    task.final_answer = "first terminal answer"
    db.flush()
    TaskStateMachine(db).transition(
        result.task_id,
        "succeeded",
        "task.succeeded",
    )
    task = db.get(Task, result.task_id)
    task.final_answer = "must not replace"
    task.status = "failed"
    assert project_task_assistant_message(db, task) is False

    message = db.get(ConversationMessage, result.assistant_message.id)
    db.refresh(message)
    assert message.status == "completed"
    assert message.content == "first terminal answer"


def test_list_messages_does_not_mutate_active_or_terminal_pending_state(
    db,
    user,
    project,
    remote_session,
):
    conversation = ConversationService(db).create(user)
    result = _append(db, user, conversation, project, remote_session)
    service = _message_service(db)
    db.refresh(result.assistant_message)
    db.refresh(result.task)
    before_message = (
        result.assistant_message.status,
        result.assistant_message.content,
        result.assistant_message.metadata_json,
        result.assistant_message.updated_at,
    )
    before_task = (
        result.task.status,
        result.task.final_answer,
        result.task.result_summary,
        result.task.updated_at,
    )

    active_messages = service.list_messages(
        user,
        conversation.id,
        after_sequence=0,
        limit=10,
    )
    active_assistant = next(
        item
        for item in active_messages
        if item.id == result.assistant_message.id
    )
    assert active_assistant.status == "pending"
    assert active_assistant.content == ""
    db.expire_all()
    task_after_active_read = db.get(Task, result.task_id)
    message_after_active_read = db.get(
        ConversationMessage,
        result.assistant_message.id,
    )
    assert task_after_active_read.status == "pending_approval"
    assert message_after_active_read.status == "pending"

    db.execute(
        update(Task)
        .where(Task.id == result.task_id)
        .values(status="failed")
    )
    db.commit()
    db.expire_all()
    pending = db.get(ConversationMessage, result.assistant_message.id)
    assert pending.status == "pending"
    terminal_message_snapshot = (
        pending.status,
        pending.content,
        pending.metadata_json,
        pending.updated_at,
    )
    failed_task = db.get(Task, result.task_id)
    terminal_task_snapshot = (
        failed_task.status,
        failed_task.final_answer,
        failed_task.result_summary,
        failed_task.updated_at,
    )

    messages = service.list_messages(
        user,
        conversation.id,
        after_sequence=0,
        limit=10,
    )
    assistant = next(
        item for item in messages if item.id == result.assistant_message.id
    )
    assert assistant.status == "pending"
    assert assistant.content == ""
    db.expire_all()
    persisted_message = db.get(
        ConversationMessage,
        result.assistant_message.id,
    )
    persisted_task = db.get(Task, result.task_id)
    assert (
        persisted_message.status,
        persisted_message.content,
        persisted_message.metadata_json,
        persisted_message.updated_at,
    ) == terminal_message_snapshot
    assert (
        persisted_task.status,
        persisted_task.final_answer,
        persisted_task.result_summary,
        persisted_task.updated_at,
    ) == terminal_task_snapshot
    assert failed_task.final_answer == result.task.final_answer
    assert before_task[0] == "pending_approval"
    assert before_message[0] == "pending"


def test_list_messages_never_invokes_reconciliation(
    db,
    user,
    project,
    remote_session,
    monkeypatch,
):
    conversation = ConversationService(db).create(user)
    _append(db, user, conversation, project, remote_session)
    service = _message_service(db)

    def unexpected_reconciliation(*_args, **_kwargs):
        raise AssertionError("list_messages called reconciliation")

    monkeypatch.setattr(
        service,
        "reconcile_pending_assistant_messages",
        unexpected_reconciliation,
    )
    monkeypatch.setattr(
        service,
        "_reconcile_pending_for_conversation",
        unexpected_reconciliation,
    )

    messages = service.list_messages(
        user,
        conversation.id,
        after_sequence=0,
        limit=10,
    )
    assert [item.sequence for item in messages] == [1, 2]
    assert messages[1].status == "pending"


def test_append_does_not_implicitly_reconcile_leftover_pending_message(
    db,
    user,
    project,
    remote_session,
):
    conversation = ConversationService(db).create(user)
    result = _append(db, user, conversation, project, remote_session)
    db.execute(
        update(Task)
        .where(Task.id == result.task_id)
        .values(status="failed")
    )
    db.commit()
    db.expire_all()

    with pytest.raises(DomainError) as error:
        _append(
            db,
            user,
            conversation,
            project,
            remote_session,
            content="Next turn",
            client_message_id="next-after-leftover",
        )
    assert error.value.status_code == 409
    assert error.value.detail == "conversation_busy"
    db.expire_all()
    assistant = db.get(
        ConversationMessage,
        result.assistant_message.id,
    )
    assert assistant.status == "pending"
    assert db.scalar(select(func.count()).select_from(Task)) == 1
    assert db.scalar(
        select(func.count()).select_from(ConversationMessage)
    ) == 2


def test_explicit_reconciliation_repairs_only_terminal_pending_once(
    db,
    user,
    project,
    remote_session,
):
    conversation = ConversationService(db).create(user)
    result = _append(db, user, conversation, project, remote_session)
    service = _message_service(db)

    assert service.reconcile_pending_assistant_messages(
        user,
        conversation.id,
    ) == 0
    db.expire_all()
    still_pending = db.get(
        ConversationMessage,
        result.assistant_message.id,
    )
    assert still_pending.status == "pending"

    db.execute(
        update(Task)
        .where(Task.id == result.task_id)
        .values(status="failed")
    )
    db.commit()
    assert service.reconcile_pending_assistant_messages(
        user,
        conversation.id,
    ) == 1
    db.expire_all()
    repaired = db.get(
        ConversationMessage,
        result.assistant_message.id,
    )
    assert repaired.status == "failed"
    assert repaired.content == "任务执行失败。"
    repaired_snapshot = (
        repaired.status,
        repaired.content,
        repaired.metadata_json,
        repaired.updated_at,
    )
    assert service.reconcile_pending_assistant_messages(
        user,
        conversation.id,
    ) == 0
    db.expire_all()
    repeated = db.get(
        ConversationMessage,
        result.assistant_message.id,
    )
    assert (
        repeated.status,
        repeated.content,
        repeated.metadata_json,
        repeated.updated_at,
    ) == repaired_snapshot

    second_turn = _append(
        db,
        user,
        conversation,
        project,
        remote_session,
        content="Recover a blank successful answer",
    )
    db.execute(
        update(Task)
        .where(Task.id == second_turn.task_id)
        .values(status="succeeded", final_answer="  \n\t ")
    )
    db.commit()
    assert service.reconcile_pending_assistant_messages(
        user,
        conversation.id,
    ) == 1
    db.expire_all()
    recovered_success = db.get(
        ConversationMessage,
        second_turn.assistant_message.id,
    )
    assert recovered_success.status == "completed"
    assert recovered_success.content == "最终答案为空。"
    assert service.reconcile_pending_assistant_messages(
        user,
        conversation.id,
    ) == 0


def test_assistant_message_service_methods_are_safe_and_terminal_cas(
    db,
    user,
    project,
    remote_session,
):
    conversation = ConversationService(db).create(user)
    result = _append(db, user, conversation, project, remote_session)
    service = _message_service(db)
    associated = service.associate_task(
        user,
        result.assistant_message.id,
        result.task_id,
    )
    assert associated.task_id == result.task_id

    completed = service.complete_assistant_message(
        user,
        result.assistant_message.id,
        "  \n ",
    )
    assert completed.status == "completed"
    assert completed.content == "最终答案为空。"
    unchanged = service.fail_assistant_message(
        user,
        result.assistant_message.id,
        error_code="late_failure",
    )
    assert unchanged.status == "completed"
    assert unchanged.content == "最终答案为空。"
