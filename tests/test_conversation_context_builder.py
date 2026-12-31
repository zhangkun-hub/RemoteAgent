from uuid import UUID, uuid4

import pytest
from pydantic import ValidationError as PydanticValidationError
from sqlalchemy import func, select

from backend.services.conversation_context_builder import (
    HISTORY_HEADER,
    HISTORY_TRUNCATION_MARKER,
    ConversationContextBuilder,
)
from backend.services.errors import DomainError
from backend.settings import Settings
from backend.storage.models import (
    Conversation,
    ConversationMessage,
    Project,
    SessionRecord,
    Task,
    User,
)


def _budget_settings(**overrides):
    values = {
        "conversation_history_max_chars": 32_000,
        "conversation_history_max_message_chars": 8_000,
    }
    values.update(overrides)
    return Settings(**values)


def _conversation_session(
    db,
    user,
    *,
    project=None,
    title="Conversation",
):
    conversation = Conversation(
        user_id=user.id,
        title=title,
        status="active",
    )
    db.add(conversation)
    db.flush()
    session = SessionRecord(
        user_id=user.id,
        project_id=project.id if project is not None else None,
        conversation_id=conversation.id,
        workspace_root=(
            None
            if project is not None
            else f"D:/RemoteAgentData/Workspace/{conversation.id}"
        ),
        title=title,
        status="active",
    )
    db.add(session)
    db.commit()
    return conversation, session


def _next_sequence(db, conversation_id):
    return db.scalar(
        select(func.max(ConversationMessage.sequence)).where(
            ConversationMessage.conversation_id == conversation_id
        )
    ) or 0


def _add_task(
    db,
    user,
    session,
    conversation,
    *,
    task_status="succeeded",
    description="task",
):
    task = Task(
        session_id=session.id,
        project_id=session.project_id,
        user_id=user.id,
        agent_type="codex",
        task_type="agent_task",
        description=description,
        status=task_status,
        priority=5,
        timeout_seconds=300,
        final_answer_truncated=False,
        policy_decision_required=False,
    )
    db.add(task)
    db.flush()
    return task


def _add_message(
    db,
    conversation,
    task,
    *,
    role,
    content,
    status=None,
):
    sequence = _next_sequence(db, conversation.id) + 1
    message = ConversationMessage(
        conversation_id=conversation.id,
        sequence=sequence,
        role=role,
        content=content,
        status=(
            status
            if status is not None
            else ("completed" if role == "user" else "completed")
        ),
        task_id=task.id,
    )
    db.add(message)
    db.flush()
    return message


def _add_complete_round(
    db,
    user,
    session,
    conversation,
    *,
    user_content,
    assistant_content,
    task_status="succeeded",
    assistant_status="completed",
    include_user=True,
    include_assistant=True,
):
    task = _add_task(
        db,
        user,
        session,
        conversation,
        task_status=task_status,
        description=user_content,
    )
    user_message = None
    assistant_message = None
    if include_user:
        user_message = _add_message(
            db,
            conversation,
            task,
            role="user",
            content=user_content,
            status="completed",
        )
    if include_assistant:
        assistant_message = _add_message(
            db,
            conversation,
            task,
            role="assistant",
            content=(
                ""
                if assistant_status == "pending"
                else assistant_content
            ),
            status=assistant_status,
        )
    db.commit()
    return task, user_message, assistant_message


def _add_current_turn(
    db,
    user,
    session,
    conversation,
    *,
    content="CURRENT REQUEST",
    description=None,
):
    task = _add_task(
        db,
        user,
        session,
        conversation,
        task_status="running",
        description=description or content,
    )
    user_message = _add_message(
        db,
        conversation,
        task,
        role="user",
        content=content,
        status="completed",
    )
    assistant_message = _add_message(
        db,
        conversation,
        task,
        role="assistant",
        content="",
        status="pending",
    )
    db.commit()
    return task, user_message, assistant_message


def _add_chat_message(
    db,
    conversation,
    *,
    role,
    content,
    status,
):
    message = ConversationMessage(
        conversation_id=conversation.id,
        sequence=_next_sequence(db, conversation.id) + 1,
        role=role,
        content=content,
        status=status,
        task_id=None,
    )
    db.add(message)
    db.flush()
    return message


def _add_chat_round(
    db,
    conversation,
    *,
    user_content,
    assistant_content,
    assistant_status="completed",
):
    user_message = _add_chat_message(
        db,
        conversation,
        role="user",
        content=user_content,
        status="completed",
    )
    assistant_message = _add_chat_message(
        db,
        conversation,
        role="assistant",
        content=assistant_content,
        status=assistant_status,
    )
    db.commit()
    return user_message, assistant_message


def _build(db, task_id, settings=None):
    return ConversationContextBuilder(
        db,
        settings or _budget_settings(),
    ).build_for_task(task_id)


def test_first_round_has_structured_empty_history(db, user):
    conversation, session = _conversation_session(db, user)
    current, current_user, _assistant = _add_current_turn(
        db,
        user,
        session,
        conversation,
    )

    context = _build(db, current.id)

    assert context.conversation_id == conversation.id
    assert context.current_task_id == current.id
    assert context.current_user_sequence == current_user.sequence
    assert context.history_messages == ()
    assert context.history_text == ""
    assert context.included_message_count == 0
    assert context.included_round_count == 0
    assert context.first_sequence is None
    assert context.last_sequence is None
    assert context.history_char_count == 0
    assert context.truncated is False
    assert context.has_history is False


def test_second_round_includes_first_successful_turn(db, user):
    conversation, session = _conversation_session(db, user)
    first_task, first_user, first_assistant = _add_complete_round(
        db,
        user,
        session,
        conversation,
        user_content="FIRST USER",
        assistant_content="FIRST ANSWER",
    )
    current, current_user, _current_assistant = _add_current_turn(
        db,
        user,
        session,
        conversation,
    )

    context = _build(db, current.id)

    assert context.has_history is True
    assert context.included_round_count == 1
    assert context.included_message_count == 2
    assert [item.sequence for item in context.history_messages] == [
        first_user.sequence,
        first_assistant.sequence,
    ]
    assert [item.role for item in context.history_messages] == [
        "user",
        "assistant",
    ]
    assert [item.task_id for item in context.history_messages] == [
        first_task.id,
        first_task.id,
    ]
    assert context.first_sequence == first_user.sequence
    assert context.last_sequence == first_assistant.sequence
    assert HISTORY_HEADER in context.history_text
    assert "User:\nFIRST USER" in context.history_text
    assert "Assistant:\nFIRST ANSWER" in context.history_text
    assert "CURRENT REQUEST" not in context.history_text
    assert current_user.id not in {
        item.id for item in context.history_messages
    }


def test_multiple_rounds_are_returned_in_sequence_order(db, user):
    conversation, session = _conversation_session(db, user)
    for index in range(3):
        _add_complete_round(
            db,
            user,
            session,
            conversation,
            user_content=f"USER {index}",
            assistant_content=f"ASSISTANT {index}",
        )
    current, current_user, _assistant = _add_current_turn(
        db,
        user,
        session,
        conversation,
    )

    context = _build(db, current.id)

    assert [item.sequence for item in context.history_messages] == [
        1,
        2,
        3,
        4,
        5,
        6,
    ]
    assert [item.role for item in context.history_messages] == [
        "user",
        "assistant",
        "user",
        "assistant",
        "user",
        "assistant",
    ]
    assert current_user.sequence == 7
    assert "CURRENT REQUEST" not in context.history_text


def test_pending_and_inconsistent_rounds_are_excluded(db, user):
    conversation, session = _conversation_session(db, user)
    _add_complete_round(
        db,
        user,
        session,
        conversation,
        user_content="PENDING USER",
        assistant_content="",
        task_status="succeeded",
        assistant_status="pending",
    )
    _add_complete_round(
        db,
        user,
        session,
        conversation,
        user_content="FAILED TASK WITH COMPLETED MESSAGE",
        assistant_content="MUST NOT INCLUDE",
        task_status="failed",
        assistant_status="completed",
    )
    _add_complete_round(
        db,
        user,
        session,
        conversation,
        user_content="SUCCEEDED TASK WITH FAILED MESSAGE",
        assistant_content="任务执行失败。",
        task_status="succeeded",
        assistant_status="failed",
    )
    current, _current_user, _assistant = _add_current_turn(
        db,
        user,
        session,
        conversation,
    )

    context = _build(db, current.id)

    assert context.history_messages == ()
    assert context.history_text == ""
    assert context.has_history is False


@pytest.mark.parametrize(
    ("task_status", "assistant_status", "assistant_content"),
    [
        ("failed", "failed", "任务执行失败。"),
        ("cancelled", "cancelled", "任务已取消。"),
        ("timed_out", "failed", "任务执行超时。"),
        ("interrupted", "failed", "任务执行中断。"),
    ],
)
def test_unsuccessful_rounds_are_not_history(
    db,
    user,
    task_status,
    assistant_status,
    assistant_content,
):
    conversation, session = _conversation_session(db, user)
    _add_complete_round(
        db,
        user,
        session,
        conversation,
        user_content=f"{task_status} user",
        assistant_content=assistant_content,
        task_status=task_status,
        assistant_status=assistant_status,
    )
    current, _user_message, _assistant = _add_current_turn(
        db,
        user,
        session,
        conversation,
    )

    context = _build(db, current.id)

    assert context.has_history is False
    assert context.history_text == ""


def test_approval_rejection_round_is_not_history(db, user):
    conversation, session = _conversation_session(db, user)
    _task, _user_message, assistant_message = _add_complete_round(
        db,
        user,
        session,
        conversation,
        user_content="APPROVAL REJECTED USER",
        assistant_content="任务已取消。",
        task_status="cancelled",
        assistant_status="cancelled",
    )
    assistant_message.metadata_json = {
        "task_status": "cancelled",
        "error_code": "task_cancelled",
        "approval_status": "rejected",
    }
    db.commit()
    current, *_ = _add_current_turn(
        db,
        user,
        session,
        conversation,
    )

    context = _build(db, current.id)

    assert context.has_history is False
    assert "APPROVAL REJECTED USER" not in context.history_text


@pytest.mark.parametrize(
    ("include_user", "include_assistant"),
    [(True, False), (False, True)],
)
def test_incomplete_rounds_are_excluded(
    db,
    user,
    include_user,
    include_assistant,
):
    conversation, session = _conversation_session(db, user)
    _add_complete_round(
        db,
        user,
        session,
        conversation,
        user_content="INCOMPLETE USER",
        assistant_content="INCOMPLETE ASSISTANT",
        include_user=include_user,
        include_assistant=include_assistant,
    )
    current, _user_message, _assistant = _add_current_turn(
        db,
        user,
        session,
        conversation,
    )

    context = _build(db, current.id)

    assert context.has_history is False
    assert context.history_messages == ()


def test_other_conversation_is_not_read(db, user):
    conversation, session = _conversation_session(
        db,
        user,
        title="Current Conversation",
    )
    other_conversation, other_session = _conversation_session(
        db,
        user,
        title="Other Conversation",
    )
    _add_complete_round(
        db,
        user,
        other_session,
        other_conversation,
        user_content="PRIVATE OTHER USER",
        assistant_content="PRIVATE OTHER ANSWER",
    )
    current, _user_message, _assistant = _add_current_turn(
        db,
        user,
        session,
        conversation,
    )

    context = _build(db, current.id)

    assert context.has_history is False
    assert "PRIVATE OTHER" not in context.history_text


def test_owner_mismatch_is_rejected(db, user, other_user):
    conversation = Conversation(
        user_id=other_user.id,
        title="Other Owner",
    )
    db.add(conversation)
    db.flush()
    session = SessionRecord(
        user_id=user.id,
        project_id=None,
        conversation_id=conversation.id,
        workspace_root=f"D:/RemoteAgentData/Workspace/{conversation.id}",
        status="active",
    )
    db.add(session)
    db.flush()
    task = Task(
        session_id=session.id,
        project_id=None,
        user_id=user.id,
        agent_type="codex",
        task_type="agent_task",
        description="owner mismatch",
        status="running",
        priority=5,
        final_answer_truncated=False,
        policy_decision_required=False,
    )
    db.add(task)
    db.commit()

    with pytest.raises(DomainError) as error:
        _build(db, task.id)
    assert error.value.status_code == 409
    assert error.value.detail == "Conversation ownership is inconsistent"


def test_session_owner_mismatch_is_rejected(db, user, other_user):
    conversation, session = _conversation_session(db, other_user)
    task = Task(
        session_id=session.id,
        project_id=None,
        user_id=user.id,
        agent_type="codex",
        task_type="agent_task",
        description="session owner mismatch",
        status="running",
        priority=5,
        final_answer_truncated=False,
        policy_decision_required=False,
    )
    db.add(task)
    db.commit()

    with pytest.raises(DomainError) as error:
        _build(db, task.id)
    assert error.value.status_code == 409
    assert error.value.detail == "Task session ownership is inconsistent"


def test_legacy_project_task_without_conversation_is_compatible(
    db,
    user,
    project,
):
    session = SessionRecord(
        user_id=user.id,
        project_id=project.id,
        conversation_id=None,
        workspace_root=None,
        status="active",
    )
    db.add(session)
    db.flush()
    task = Task(
        session_id=session.id,
        project_id=project.id,
        user_id=user.id,
        agent_type="codex",
        task_type="agent_task",
        description="legacy task",
        status="running",
        priority=5,
        final_answer_truncated=False,
        policy_decision_required=False,
    )
    db.add(task)
    db.commit()

    context = _build(db, task.id)

    assert context.conversation_id is None
    assert context.current_task_id == task.id
    assert context.current_user_sequence is None
    assert context.history_messages == ()
    assert context.history_text == ""
    assert context.has_history is False
    assert context.truncated is False


def test_project_and_projectless_conversations_use_same_rules(
    db,
    user,
    project,
):
    project_conversation, project_session = _conversation_session(
        db,
        user,
        project=project,
        title="Project",
    )
    projectless_conversation, projectless_session = (
        _conversation_session(
            db,
            user,
            title="Projectless",
        )
    )
    for session, conversation in (
        (project_session, project_conversation),
        (projectless_session, projectless_conversation),
    ):
        _add_complete_round(
            db,
            user,
            session,
            conversation,
            user_content="SAME USER",
            assistant_content="SAME ASSISTANT",
        )
    project_current, *_ = _add_current_turn(
        db,
        user,
        project_session,
        project_conversation,
    )
    projectless_current, *_ = _add_current_turn(
        db,
        user,
        projectless_session,
        projectless_conversation,
    )

    project_context = _build(db, project_current.id)
    projectless_context = _build(db, projectless_current.id)

    assert project_context.history_text == projectless_context.history_text
    assert (
        project_context.included_message_count
        == projectless_context.included_message_count
        == 2
    )
    assert (
        project_context.included_round_count
        == projectless_context.included_round_count
        == 1
    )
    assert project_context.truncated is False
    assert projectless_context.truncated is False


def test_oldest_round_is_dropped_when_budget_is_exceeded(db, user):
    conversation, session = _conversation_session(db, user)
    old_task, old_user, old_assistant = _add_complete_round(
        db,
        user,
        session,
        conversation,
        user_content="OLD-USER-" + "A" * 120,
        assistant_content="OLD-ASSISTANT-" + "B" * 120,
    )
    new_task, new_user, new_assistant = _add_complete_round(
        db,
        user,
        session,
        conversation,
        user_content="NEW-USER-" + "C" * 120,
        assistant_content="NEW-ASSISTANT-" + "D" * 120,
    )
    current, *_ = _add_current_turn(
        db,
        user,
        session,
        conversation,
    )
    settings = _budget_settings(
        conversation_history_max_chars=600,
        conversation_history_max_message_chars=300,
    )

    context = _build(db, current.id, settings)

    assert context.truncated is True
    assert context.included_round_count == 1
    assert [item.sequence for item in context.history_messages] == [
        new_user.sequence,
        new_assistant.sequence,
    ]
    assert "NEW-USER" in context.history_text
    assert "OLD-USER" not in context.history_text
    assert len(context.history_text) <= 600
    assert context.history_char_count == len(context.history_text)
    assert {item.task_id for item in context.history_messages} == {
        new_task.id
    }
    assert old_task.id not in {
        item.task_id for item in context.history_messages
    }


def test_oversized_messages_are_truncated_with_marker(db, user):
    conversation, session = _conversation_session(db, user)
    _add_complete_round(
        db,
        user,
        session,
        conversation,
        user_content="U" * 1000,
        assistant_content="A" * 1000,
    )
    current, *_ = _add_current_turn(
        db,
        user,
        session,
        conversation,
    )
    settings = _budget_settings(
        conversation_history_max_chars=1000,
        conversation_history_max_message_chars=300,
    )

    context = _build(db, current.id, settings)

    assert context.truncated is True
    assert context.included_message_count == 2
    assert len(context.history_text) <= 1000
    assert context.history_text.count(HISTORY_TRUNCATION_MARKER) == 2
    assert all(
        item.truncated and len(item.content) == 300
        for item in context.history_messages
    )
    assert all(
        item.content.endswith(HISTORY_TRUNCATION_MARKER)
        for item in context.history_messages
    )


def test_single_round_is_refitted_to_total_history_budget(db, user):
    conversation, session = _conversation_session(db, user)
    _add_complete_round(
        db,
        user,
        session,
        conversation,
        user_content="U" * 1000,
        assistant_content="A" * 1000,
    )
    current, *_ = _add_current_turn(
        db,
        user,
        session,
        conversation,
    )
    settings = _budget_settings(
        conversation_history_max_chars=512,
        conversation_history_max_message_chars=300,
    )

    context = _build(db, current.id, settings)

    assert context.has_history is True
    assert context.truncated is True
    assert context.included_round_count == 1
    assert len(context.history_text) <= 512
    assert context.history_text.count(HISTORY_TRUNCATION_MARKER) == 2
    assert all(
        item.truncated for item in context.history_messages
    )


def test_current_request_is_not_part_of_history_budget(db, user):
    conversation, session = _conversation_session(db, user)
    current_content = "CURRENT-" + "X" * 2000
    current, current_user, _assistant = _add_current_turn(
        db,
        user,
        session,
        conversation,
        content=current_content,
        description=current_content,
    )
    settings = _budget_settings(
        conversation_history_max_chars=512,
        conversation_history_max_message_chars=256,
    )

    context = _build(db, current.id, settings)

    assert context.history_text == ""
    assert context.has_history is False
    assert context.truncated is False
    db.expire_all()
    assert db.get(Task, current.id).description == current_content
    assert db.get(
        ConversationMessage,
        current_user.id,
    ).content == current_content


def test_builder_is_read_only_and_does_not_reconcile(db, user):
    conversation, session = _conversation_session(db, user)
    stale_task, _user_message, stale_assistant = _add_complete_round(
        db,
        user,
        session,
        conversation,
        user_content="STALE TASK",
        assistant_content="",
        task_status="succeeded",
        assistant_status="pending",
    )
    current, *_ = _add_current_turn(
        db,
        user,
        session,
        conversation,
    )
    db.expire_all()
    before_counts = (
        db.scalar(select(func.count()).select_from(Task)),
        db.scalar(
            select(func.count()).select_from(ConversationMessage)
        ),
        db.scalar(select(func.count()).select_from(SessionRecord)),
    )
    before_task = db.get(Task, stale_task.id)
    before_message = db.get(
        ConversationMessage,
        stale_assistant.id,
    )
    before_task_updated = before_task.updated_at
    before_message_updated = before_message.updated_at

    context = _build(db, current.id)

    assert context.has_history is False
    assert before_message.status == "pending"
    db.expire_all()
    assert db.get(
        ConversationMessage,
        stale_assistant.id,
    ).status == "pending"
    assert db.get(Task, stale_task.id).updated_at == before_task_updated
    assert db.get(
        ConversationMessage,
        stale_assistant.id,
    ).updated_at == before_message_updated
    assert (
        db.scalar(select(func.count()).select_from(Task)),
        db.scalar(
            select(func.count()).select_from(ConversationMessage)
        ),
        db.scalar(select(func.count()).select_from(SessionRecord)),
    ) == before_counts


def test_missing_current_user_message_returns_empty_context(db, user):
    conversation, session = _conversation_session(db, user)
    _add_complete_round(
        db,
        user,
        session,
        conversation,
        user_content="PREVIOUS",
        assistant_content="ANSWER",
    )
    current = _add_task(
        db,
        user,
        session,
        conversation,
        task_status="running",
        description="direct task",
    )
    db.commit()

    context = _build(db, current.id)

    assert context.conversation_id == conversation.id
    assert context.current_task_id == current.id
    assert context.current_user_sequence is None
    assert context.has_history is False
    assert context.history_text == ""


def test_history_budget_settings_are_validated():
    defaults = _budget_settings()
    assert defaults.conversation_history_max_chars == 32_000
    assert defaults.conversation_history_max_message_chars == 8_000

    with pytest.raises(PydanticValidationError):
        Settings(conversation_history_max_chars=100)
    with pytest.raises(PydanticValidationError):
        Settings(conversation_history_max_message_chars=100)
    with pytest.raises(PydanticValidationError):
        Settings(
            conversation_history_max_chars=True,
        )
    with pytest.raises(PydanticValidationError):
        Settings(
            conversation_history_max_chars=1000,
            conversation_history_max_message_chars=2000,
        )


def test_successful_taskless_chat_and_task_rounds_share_history(db, user):
    conversation, session = _conversation_session(db, user)
    first_chat_user, _first_chat_assistant = _add_chat_round(
        db,
        conversation,
        user_content="CHAT USER ONE",
        assistant_content="CHAT ANSWER ONE",
    )
    task, task_user, _task_assistant = _add_complete_round(
        db,
        user,
        session,
        conversation,
        user_content="TASK USER",
        assistant_content="TASK ANSWER",
    )
    second_chat_user, _second_chat_assistant = _add_chat_round(
        db,
        conversation,
        user_content="CHAT USER TWO",
        assistant_content="CHAT ANSWER TWO",
    )
    current, *_ = _add_current_turn(
        db,
        user,
        session,
        conversation,
    )

    context = _build(db, current.id)

    assert context.included_round_count == 3
    assert [item.sequence for item in context.history_messages] == [
        1,
        2,
        3,
        4,
        5,
        6,
    ]
    assert [item.task_id for item in context.history_messages] == [
        None,
        None,
        task.id,
        task.id,
        None,
        None,
    ]
    assert context.history_text.index("CHAT USER ONE") < (
        context.history_text.index("TASK USER")
    )
    assert context.history_text.index("TASK ANSWER") < (
        context.history_text.index("CHAT USER TWO")
    )
    assert first_chat_user.task_id is None
    assert task_user.task_id == task.id
    assert second_chat_user.task_id is None


def test_taskless_chat_history_excludes_unsuccessful_or_incomplete_rounds(
    db,
    user,
):
    conversation, _session = _conversation_session(db, user)
    other_conversation, _other_session = _conversation_session(
        db,
        user,
        title="Other",
    )
    first_user, first_assistant = _add_chat_round(
        db,
        conversation,
        user_content="KEEP CHAT USER",
        assistant_content="KEEP CHAT ANSWER",
    )
    _add_chat_round(
        db,
        conversation,
        user_content="FAILED CHAT USER",
        assistant_content="失败提示",
        assistant_status="failed",
    )
    _add_chat_round(
        db,
        conversation,
        user_content="PENDING CHAT USER",
        assistant_content="",
        assistant_status="pending",
    )
    _add_chat_round(
        db,
        conversation,
        user_content="CANCELLED CHAT USER",
        assistant_content="已取消",
        assistant_status="cancelled",
    )
    _add_chat_message(
        db,
        conversation,
        role="assistant",
        content="ORPHAN ASSISTANT",
        status="completed",
    )
    final_user, final_assistant = _add_chat_round(
        db,
        conversation,
        user_content="KEEP FINAL USER",
        assistant_content="KEEP FINAL ANSWER",
    )
    _add_chat_round(
        db,
        other_conversation,
        user_content="OTHER CONVERSATION USER",
        assistant_content="OTHER CONVERSATION ANSWER",
    )
    db.commit()

    context = ConversationContextBuilder(
        db,
        _budget_settings(),
    ).build_for_conversation(
        conversation.id,
        user.id,
    )

    assert [item.sequence for item in context.history_messages] == [
        first_user.sequence,
        first_assistant.sequence,
        final_user.sequence,
        final_assistant.sequence,
    ]
    assert context.included_round_count == 2
    assert "KEEP CHAT" in context.history_text
    assert "KEEP FINAL" in context.history_text
    for forbidden in (
        "FAILED CHAT",
        "PENDING CHAT",
        "CANCELLED CHAT",
        "ORPHAN ASSISTANT",
        "OTHER CONVERSATION",
    ):
        assert forbidden not in context.history_text
