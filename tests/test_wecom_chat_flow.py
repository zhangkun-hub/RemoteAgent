from __future__ import annotations

import asyncio
from copy import deepcopy
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, event, func, select
from sqlalchemy.orm import sessionmaker

from backend.channels.chat import (
    CHAT_CLARIFICATION_MESSAGE,
    CHAT_FAILURE_MESSAGES,
    CHAT_INTERRUPTED_MESSAGE,
    ROUTE_STATE_CHAT,
    ROUTE_STATE_CLARIFY,
    ROUTE_STATE_EXECUTE,
    ROUTE_STATE_FAILED,
    ROUTE_STATE_PENDING,
    ChatAdapterError,
    ChatAdapterErrorCode,
    ChatRoute,
)
from backend.channels.inbox_runner import InboxRunner
from backend.channels.task_intent import FakeTaskIntentInterpreter
from backend.services.channel_inbox_service import ChannelInboxService
from backend.services.channel_outbox_service import ChannelOutboxService
from backend.services.project_service import ProjectService
from backend.security.policy_runtime import parse_policy_decision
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
    Conversation,
    ConversationChannelBinding,
    ConversationMessage,
    ProjectFileOperationSet,
    RuntimeWriteGate,
    SessionRecord,
    Task,
    User,
)
from backend.security.policy_engine import (
    GENERIC_CODEX_READ_ONLY_PROFILE,
    GENERIC_CODEX_WORKSPACE_WRITE_PROFILE,
    PROJECT_FILE_CREATE_CAPABILITY,
    PROJECT_FILE_CREATE_PROFILE,
)
from backend.storage.models.base import utc_now


_CONTROLLED_WRITE_PROMPT = (
    "只新建目录 `controlled-result` 和一个新的 UTF-8 文件 "
    "`result.txt`。文件内容严格为：\n\n"
    "```text\nControlled WeCom write\n```"
)


class _FakeClient:
    is_connected = True


class _FakeHandle:
    def __init__(self):
        self.client = _FakeClient()
        self.closed = False


class _FakeChatAdapter:
    def __init__(
        self,
        *,
        route=ChatRoute.CHAT,
        answer="普通聊天回答。",
        classify_error=None,
        respond_error=None,
    ):
        self.route = route
        self.answer = answer
        self.classify_error = classify_error
        self.respond_error = respond_error
        self.classify_calls = []
        self.respond_calls = []

    def classify(self, *, text, history_text=""):
        self.classify_calls.append(
            (text, history_text)
        )
        if self.classify_error is not None:
            raise self.classify_error
        return self.route

    def respond(self, *, text, history_text=""):
        self.respond_calls.append(
            (text, history_text)
        )
        if self.respond_error is not None:
            raise self.respond_error
        if isinstance(self.answer, list):
            return self.answer[len(self.respond_calls) - 1]
        return self.answer


class _ForbiddenTaskIntent:
    def __init__(self):
        self.calls = 0

    def interpret(self, _text):
        self.calls += 1
        raise AssertionError("Chat route must not call TaskIntent")


def _settings(
    tmp_path,
    *,
    chat_enabled=True,
    allowed_project_roots=None,
    codex_sandbox="read-only",
    managed_projects_root=None,
):
    return Settings(
        app_env="development",
        worker_adapter="codex",
        codex_sandbox=codex_sandbox,
        conversation_workspace_root=str(tmp_path / "workspaces"),
        allowed_project_roots=list(allowed_project_roots or []),
        managed_projects_root=str(
            managed_projects_root or (tmp_path / "managed")
        ),
        deepseek_chat_enabled=chat_enabled,
    )


def _setup_identity(
    db,
    user,
    *,
    active_conversation=True,
):
    connector = ChannelConnector(
        channel_type="wecom",
        enabled=True,
        bot_id=f"chat-bot-{uuid4().hex[:8]}",
        secret_target=f"RemoteAgent/Channels/WeCom/{uuid4()}",
    )
    db.add(connector)
    db.flush()
    identity = ChannelIdentity(
        connector_id=connector.id,
        platform_user_id=f"chat-user-{uuid4().hex[:8]}",
        user_id=user.id,
    )
    db.add(identity)
    conversation = None
    binding = None
    if active_conversation:
        conversation = Conversation(
            user_id=user.id,
            title="WeCom Chat",
            status="active",
        )
        db.add(conversation)
        db.flush()
        binding = ConversationChannelBinding(
            conversation_id=conversation.id,
            connector_id=connector.id,
            identity_id=identity.id,
            conversation_type="direct",
            status="active",
        )
        db.add(binding)
    db.commit()
    return connector, identity, conversation, binding


def _frame(
    connector,
    identity,
    *,
    message_id,
    content,
):
    return {
        "cmd": "aibot_msg_callback",
        "headers": {"req_id": f"req-{message_id}"},
        "body": {
            "msgid": message_id,
            "aibotid": connector.bot_id,
            "chattype": "single",
            "from": {"userid": identity.platform_user_id},
            "msgtype": "text",
            "text": {"content": content},
            "response_url": "https://example.invalid/not-used",
        },
    }


def _runner(
    engine,
    connector,
    *,
    settings,
    adapter=None,
    task_interpreter=None,
):
    return InboxRunner(
        sessionmaker(bind=engine, expire_on_commit=False),
        connector.id,
        connector.bot_id,
        settings=settings,
        task_intent_interpreter=task_interpreter,
        chat_adapter=adapter,
        natural_language_routing_enabled=True,
    )


def _run_frames(runner, frames):
    async def scenario():
        token = runner.activate_connection(_FakeHandle())
        for frame in frames:
            submitted = runner.submit_frame(token, frame)
            assert submitted.accepted is True
        results = []
        for _frame_item in frames:
            results.append(
                await asyncio.wait_for(
                    runner.run_once(),
                    timeout=5.0,
                )
            )
        return results

    return asyncio.run(scenario())


def _count(db, model):
    return db.scalar(select(func.count()).select_from(model))


def _outbox_for(db, inbound_id):
    return db.scalar(
        select(ChannelOutboxMessage).where(
            ChannelOutboxMessage.source_inbound_message_id
            == inbound_id
        )
    )


def _record_natural_inbound(
    service,
    connector,
    identity,
    *,
    message_id,
    content="解释一个概念。",
):
    return service.record_inbound(
        connector.id,
        identity.platform_user_id,
        message_id,
        {
            "name": "natural_language_task",
            "version": 1,
            "text": content,
        },
    )


def _persist_route_state(
    service,
    connector,
    inbound_id,
    *,
    state,
    binding_id,
    conversation_id,
):
    assert service.claim_natural_language_route(
        connector.id,
        inbound_id,
        pending_state=ROUTE_STATE_PENDING,
        binding_id=binding_id,
        conversation_id=conversation_id,
    )
    if state == ROUTE_STATE_PENDING:
        return
    assert service.set_natural_language_route_state(
        connector.id,
        inbound_id,
        expected_state=ROUTE_STATE_PENDING,
        new_state=state,
    )


def test_ordinary_chat_creates_no_task_or_workspace(
    engine,
    db,
    user,
    tmp_path,
):
    connector, identity, conversation, _binding = _setup_identity(
        db,
        user,
    )
    settings = _settings(tmp_path)
    adapter = _FakeChatAdapter(answer="这是普通聊天回答。")
    runner = _runner(
        engine,
        connector,
        settings=settings,
        adapter=adapter,
    )

    result = _run_frames(
        runner,
        [
            _frame(
                connector,
                identity,
                message_id="chat-message-1",
                content="解释一下什么是 d+id 超导。",
            )
        ],
    )[0]

    assert result.outcome == "completed"
    assert result.result_code == "chat_responded"
    assert len(adapter.classify_calls) == 1
    assert len(adapter.respond_calls) == 1
    db.expire_all()
    assert _count(db, Task) == 0
    assert _count(db, Approval) == 0
    assert _count(db, SessionRecord) == 0
    assert not (tmp_path / "workspaces" / str(conversation.id)).exists()
    messages = list(
        db.scalars(
            select(ConversationMessage).order_by(
                ConversationMessage.sequence
            )
        )
    )
    assert [item.role for item in messages] == ["user", "assistant"]
    assert [item.status for item in messages] == [
        "completed",
        "completed",
    ]
    assert [item.sequence for item in messages] == [1, 2]
    assert all(item.task_id is None for item in messages)
    assert messages[0].source_inbound_message_id == result.inbound_id
    assert messages[1].source_inbound_message_id is None
    assert messages[1].content == "这是普通聊天回答。"
    outbox = _outbox_for(db, result.inbound_id)
    assert outbox is not None
    assert outbox.message_kind == "inbound_chat_response"
    assert outbox.task_id is None
    assert outbox.payload_summary == "这是普通聊天回答。"


def test_fixed_and_management_commands_precede_chat_routing(
    engine,
    db,
    user,
    tmp_path,
):
    connector, identity, conversation, binding = _setup_identity(
        db,
        user,
    )
    adapter = _FakeChatAdapter(
        classify_error=AssertionError(
            "Management commands must bypass chat routing"
        )
    )
    runner = _runner(
        engine,
        connector,
        settings=_settings(tmp_path),
        adapter=adapter,
    )

    fixed, management = _run_frames(
        runner,
        [
            _frame(
                connector,
                identity,
                message_id="fixed-before-routing",
                content="/help",
            ),
            _frame(
                connector,
                identity,
                message_id="management-before-routing",
                content="新建一个专门讨论超导理论的聊天。",
            ),
        ],
    )

    assert fixed.outcome == "completed"
    assert fixed.result_code == "conversation_help"
    assert management.outcome == "completed"
    assert management.result_code == "conversation_created"
    assert adapter.classify_calls == []
    assert adapter.respond_calls == []
    db.expire_all()
    assert _count(db, Conversation) == 2
    assert _count(db, Task) == 0


def test_second_chat_reads_first_turn_and_preserves_sequence(
    engine,
    db,
    user,
    tmp_path,
):
    connector, identity, _conversation, _binding = _setup_identity(
        db,
        user,
    )
    settings = _settings(tmp_path)
    adapter = _FakeChatAdapter(
        answer=["第一轮回答。", "第二轮回答。"]
    )
    runner = _runner(
        engine,
        connector,
        settings=settings,
        adapter=adapter,
    )

    results = _run_frames(
        runner,
        [
            _frame(
                connector,
                identity,
                message_id="chat-order-1",
                content="第一轮问题。",
            ),
            _frame(
                connector,
                identity,
                message_id="chat-order-2",
                content="第二轮问题。",
            ),
        ],
    )

    assert [item.outcome for item in results] == [
        "completed",
        "completed",
    ]
    assert len(adapter.respond_calls) == 2
    second_history = adapter.respond_calls[1][1]
    assert "第一轮问题。" in second_history
    assert "第一轮回答。" in second_history
    assert "第二轮问题。" not in second_history
    assert "第一轮回答。" in adapter.classify_calls[1][1]
    db.expire_all()
    messages = list(
        db.scalars(
            select(ConversationMessage).order_by(
                ConversationMessage.sequence
            )
        )
    )
    assert [item.sequence for item in messages] == [1, 2, 3, 4]
    assert [item.content for item in messages if item.role == "assistant"] == [
        "第一轮回答。",
        "第二轮回答。",
    ]
    assert _count(db, Task) == 0


def test_explicit_execute_route_uses_existing_task_and_approval_flow(
    engine,
    db,
    user,
    project,
    tmp_path,
):
    connector, identity, _conversation, _binding = _setup_identity(
        db,
        user,
    )
    identity.selected_project_id = project.id
    db.commit()
    settings = _settings(
        tmp_path,
        allowed_project_roots=[str(project.root_path)],
    )
    adapter = _FakeChatAdapter(route=ChatRoute.EXECUTE)
    task_interpreter = _ForbiddenTaskIntent()
    runner = _runner(
        engine,
        connector,
        settings=settings,
        adapter=adapter,
        task_interpreter=task_interpreter,
    )

    result = _run_frames(
        runner,
        [
            _frame(
                connector,
                identity,
                message_id="execute-message-1",
                content="修改当前项目的代码。",
            )
        ],
    )[0]

    assert result.outcome == "completed"
    assert result.result_code == "task_created"
    assert len(adapter.classify_calls) == 1
    assert adapter.respond_calls == []
    assert task_interpreter.calls == 0
    db.expire_all()
    assert _count(db, Task) == 1
    assert _count(db, Approval) == 1
    assert _count(db, SessionRecord) == 1
    task = db.scalar(select(Task))
    assert task.status == "pending_approval"
    assert task.project_id == project.id


def test_explicit_execute_without_conversation_uses_task_intent(
    engine,
    db,
    user,
    project,
    remote_session,
    tmp_path,
):
    connector, identity, _conversation, _binding = _setup_identity(
        db,
        user,
        active_conversation=False,
    )
    identity.selected_project_id = project.id
    db.commit()
    settings = _settings(
        tmp_path,
        allowed_project_roots=[str(project.root_path)],
    )
    adapter = _FakeChatAdapter(route=ChatRoute.EXECUTE)
    prompt = "修改当前项目的文件。"
    interpreter = _ForbiddenTaskIntent()
    runner = _runner(
        engine,
        connector,
        settings=settings,
        adapter=adapter,
        task_interpreter=interpreter,
    )

    result = _run_frames(
        runner,
        [
            _frame(
                connector,
                identity,
                message_id="execute-no-conversation",
                content=prompt,
            )
        ],
    )[0]

    assert result.outcome == "completed"
    assert result.result_code == "task_created"
    assert len(adapter.classify_calls) == 1
    assert adapter.respond_calls == []
    db.expire_all()
    assert _count(db, Task) == 1
    assert _count(db, Approval) == 1
    assert _count(db, Conversation) == 0
    assert _count(db, ConversationMessage) == 0
    task = db.scalar(select(Task))
    assert task.project_id == project.id
    assert task.session_id != remote_session.id
    assert task.status == "pending_approval"


def test_clarify_route_is_taskless_and_does_not_call_responder(
    engine,
    db,
    user,
    tmp_path,
):
    connector, identity, conversation, _binding = _setup_identity(
        db,
        user,
    )
    settings = _settings(tmp_path)
    adapter = _FakeChatAdapter(route=ChatRoute.CLARIFY)
    runner = _runner(
        engine,
        connector,
        settings=settings,
        adapter=adapter,
    )

    result = _run_frames(
        runner,
        [
            _frame(
                connector,
                identity,
                message_id="clarify-message-1",
                content="帮我分析这个结果。",
            )
        ],
    )[0]

    assert result.outcome == "completed"
    assert result.result_code == "chat_clarified"
    assert len(adapter.classify_calls) == 1
    assert adapter.respond_calls == []
    db.expire_all()
    assert _count(db, Task) == 0
    assert _count(db, Approval) == 0
    assert _count(db, SessionRecord) == 0
    assert not (tmp_path / "workspaces" / str(conversation.id)).exists()
    assistant = db.scalar(
        select(ConversationMessage).where(
            ConversationMessage.role == "assistant"
        )
    )
    assert assistant is not None
    assert assistant.task_id is None
    assert assistant.status == "completed"
    assert assistant.content == CHAT_CLARIFICATION_MESSAGE


def test_classifier_failure_does_not_create_task(engine, db, user, tmp_path):
    connector, identity, _conversation, _binding = _setup_identity(
        db,
        user,
    )
    adapter = _FakeChatAdapter(
        classify_error=ChatAdapterError(
            ChatAdapterErrorCode.INVALID_OUTPUT
        )
    )
    runner = _runner(
        engine,
        connector,
        settings=_settings(tmp_path),
        adapter=adapter,
    )

    result = _run_frames(
        runner,
        [
            _frame(
                connector,
                identity,
                message_id="route-error",
                content="分析一下这个问题。",
            )
        ],
    )[0]

    assert result.outcome == "failed"
    assert result.result_code == "chat_route_unavailable"
    assert len(adapter.classify_calls) == 1
    assert adapter.respond_calls == []
    db.expire_all()
    assert _count(db, Task) == 0
    assert _count(db, Approval) == 0
    assert _count(db, SessionRecord) == 0
    assert _count(db, ConversationMessage) == 0
    outbox = _outbox_for(db, result.inbound_id)
    assert outbox is not None
    assert outbox.message_kind == "inbound_command_failed"
    assert outbox.payload_summary == (
        "暂时无法判断该消息是普通聊天还是执行任务，"
        "未创建任务，请稍后重试。"
    )


def test_interrupted_route_classification_is_not_retried(
    engine,
    db,
    user,
    tmp_path,
):
    connector, identity, conversation, binding = _setup_identity(
        db,
        user,
    )
    settings = _settings(tmp_path)
    service = ChannelInboxService(
        db,
        task_service=TaskService(db, settings),
        settings=settings,
    )
    recorded = service.record_inbound(
        connector.id,
        identity.platform_user_id,
        "route-attempt-interrupted",
        {
            "name": "natural_language_task",
            "version": 1,
            "text": "解释一个概念。",
        },
    )
    assert service.claim_natural_language_route(
        connector.id,
        recorded.inbound_id,
        pending_state=ROUTE_STATE_PENDING,
        binding_id=binding.id,
        conversation_id=conversation.id,
    )
    adapter = _FakeChatAdapter()
    runner = _runner(
        engine,
        connector,
        settings=settings,
        adapter=adapter,
    )

    result = asyncio.run(
        asyncio.wait_for(
            runner.recover_persisted_once(),
            timeout=5.0,
        )
    )

    assert adapter.classify_calls == []
    assert result.outcome == "failed"
    assert result.result_code == "chat_route_unavailable"
    db.expire_all()
    interrupted = db.get(
        ChannelInboundMessage,
        recorded.inbound_id,
    )
    assert interrupted.command_status == "failed"
    assert interrupted.result_code == "chat_route_unavailable"
    assert _count(db, Task) == 0


def test_unknown_router_value_cannot_fall_through_to_execution(
    engine,
    db,
    user,
    tmp_path,
):
    connector, identity, _conversation, _binding = _setup_identity(
        db,
        user,
    )
    adapter = _FakeChatAdapter(route="unexpected")
    runner = _runner(
        engine,
        connector,
        settings=_settings(tmp_path),
        adapter=adapter,
    )

    result = _run_frames(
        runner,
        [
            _frame(
                connector,
                identity,
                message_id="unknown-route",
                content="分析这个结果。",
            )
        ],
    )[0]

    assert result.outcome == "failed"
    assert result.result_code == "chat_route_unavailable"
    assert _count(db, Task) == 0
    assert adapter.respond_calls == []


def test_chat_disabled_never_calls_model_or_creates_task(
    engine,
    db,
    user,
    tmp_path,
):
    connector, identity, _conversation, _binding = _setup_identity(
        db,
        user,
    )
    runner = _runner(
        engine,
        connector,
        settings=_settings(tmp_path),
        adapter=None,
    )

    result = _run_frames(
        runner,
        [
            _frame(
                connector,
                identity,
                message_id="chat-disabled",
                content="解释一下这个问题。",
            )
        ],
    )[0]

    assert result.outcome == "failed"
    assert result.result_code == "chat_disabled"
    db.expire_all()
    assert _count(db, Task) == 0
    assert _count(db, Approval) == 0
    assert _count(db, SessionRecord) == 0
    assert _count(db, ConversationMessage) == 0
    outbox = _outbox_for(db, result.inbound_id)
    assert outbox is not None
    assert outbox.payload_summary == "普通聊天功能未启用，未创建任务。"


def test_chat_without_active_conversation_returns_new_prompt(
    engine,
    db,
    user,
    tmp_path,
):
    connector, identity, _conversation, _binding = _setup_identity(
        db,
        user,
        active_conversation=False,
    )
    adapter = _FakeChatAdapter()
    runner = _runner(
        engine,
        connector,
        settings=_settings(tmp_path),
        adapter=adapter,
    )

    result = _run_frames(
        runner,
        [
            _frame(
                connector,
                identity,
                message_id="chat-no-conversation",
                content="你好。",
            )
        ],
    )[0]

    assert result.outcome == "rejected"
    assert result.result_code == "chat_conversation_required"
    assert len(adapter.classify_calls) == 1
    assert adapter.respond_calls == []
    db.expire_all()
    assert _count(db, Task) == 0
    assert _count(db, Approval) == 0
    assert _count(db, Conversation) == 0
    assert _count(db, ConversationMessage) == 0
    assert _count(db, SessionRecord) == 0
    outbox = _outbox_for(db, result.inbound_id)
    assert outbox is not None
    assert outbox.payload_summary == (
        "当前没有活动聊天，请先使用 /new 创建聊天。"
    )


def test_responder_timeout_saves_failed_assistant_without_task(
    engine,
    db,
    user,
    tmp_path,
):
    connector, identity, _conversation, _binding = _setup_identity(
        db,
        user,
    )
    adapter = _FakeChatAdapter(
        respond_error=ChatAdapterError(
            ChatAdapterErrorCode.TIMEOUT
        )
    )
    runner = _runner(
        engine,
        connector,
        settings=_settings(tmp_path),
        adapter=adapter,
    )

    result = _run_frames(
        runner,
        [
            _frame(
                connector,
                identity,
                message_id="chat-timeout",
                content="解释一个物理概念。",
            )
        ],
    )[0]

    assert result.outcome == "failed"
    assert result.result_code == "chat_timeout"
    assert len(adapter.respond_calls) == 1
    db.expire_all()
    assert _count(db, Task) == 0
    assert _count(db, Approval) == 0
    messages = list(
        db.scalars(
            select(ConversationMessage).order_by(
                ConversationMessage.sequence
            )
        )
    )
    assert [item.status for item in messages] == [
        "completed",
        "failed",
    ]
    assert messages[1].content == CHAT_FAILURE_MESSAGES[
        "chat_timeout"
    ]
    assert messages[1].task_id is None
    outbox = _outbox_for(db, result.inbound_id)
    assert outbox is not None
    assert outbox.message_kind == "inbound_chat_response"
    assert outbox.payload_summary == CHAT_FAILURE_MESSAGES[
        "chat_timeout"
    ]


def test_chat_response_is_redacted_before_storage_and_outbox(
    engine,
    db,
    user,
    tmp_path,
):
    connector, identity, _conversation, _binding = _setup_identity(
        db,
        user,
    )
    adapter = _FakeChatAdapter(
        answer="回答内容 api_key=SECRET_CHAT_CREDENTIAL"
    )
    runner = _runner(
        engine,
        connector,
        settings=_settings(tmp_path),
        adapter=adapter,
    )

    result = _run_frames(
        runner,
        [
            _frame(
                connector,
                identity,
                message_id="chat-redaction",
                content="解释一个概念。",
            )
        ],
    )[0]

    assert result.outcome == "completed"
    db.expire_all()
    assistant = db.scalar(
        select(ConversationMessage).where(
            ConversationMessage.role == "assistant"
        )
    )
    outbox = _outbox_for(db, result.inbound_id)
    assert assistant is not None
    assert outbox is not None
    assert "SECRET_CHAT_CREDENTIAL" not in assistant.content
    assert "SECRET_CHAT_CREDENTIAL" not in outbox.payload_summary
    assert "[REDACTED]" in assistant.content
    assert "[REDACTED]" in outbox.payload_summary


def test_duplicate_inbound_does_not_call_model_twice(
    engine,
    db,
    user,
    tmp_path,
):
    connector, identity, _conversation, _binding = _setup_identity(
        db,
        user,
    )
    adapter = _FakeChatAdapter()
    runner = _runner(
        engine,
        connector,
        settings=_settings(tmp_path),
        adapter=adapter,
    )
    frame = _frame(
        connector,
        identity,
        message_id="duplicate-chat",
        content="解释一个概念。",
    )

    first, second = _run_frames(runner, [frame, frame])

    assert first.outcome == "completed"
    assert second.outcome == "duplicate_terminal"
    assert len(adapter.classify_calls) == 1
    assert len(adapter.respond_calls) == 1
    assert _count(db, ConversationMessage) == 2
    assert _count(db, ChannelOutboxMessage) == 1


def test_outbox_failure_retries_only_finalization(
    engine,
    db,
    user,
    tmp_path,
    monkeypatch,
):
    connector, identity, _conversation, _binding = _setup_identity(
        db,
        user,
    )
    adapter = _FakeChatAdapter()
    runner = _runner(
        engine,
        connector,
        settings=_settings(tmp_path),
        adapter=adapter,
    )
    original = ChannelOutboxService.enqueue_chat_response
    calls = 0

    def fail_first(self, *args, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RuntimeError("simulated outbox failure")
        return original(self, *args, **kwargs)

    monkeypatch.setattr(
        ChannelOutboxService,
        "enqueue_chat_response",
        fail_first,
    )

    failed = _run_frames(
        runner,
        [
            _frame(
                connector,
                identity,
                message_id="outbox-retry",
                content="解释一个概念。",
            )
        ],
    )[0]
    assert failed.outcome == "internal_error"
    assert len(adapter.respond_calls) == 1

    recovery_runner = _runner(
        engine,
        connector,
        settings=_settings(tmp_path),
        adapter=adapter,
    )
    recovered = asyncio.run(
        asyncio.wait_for(
            recovery_runner.recover_persisted_once(),
            timeout=5.0,
        )
    )

    assert recovered.outcome == "completed"
    assert len(adapter.classify_calls) == 1
    assert len(adapter.respond_calls) == 1
    db.expire_all()
    assert _count(db, ChannelOutboxMessage) == 1
    assert _count(db, Task) == 0


def test_recovery_marks_interrupted_chat_without_model_call(
    engine,
    db,
    user,
    tmp_path,
):
    connector, identity, conversation, binding = _setup_identity(
        db,
        user,
    )
    settings = _settings(tmp_path)
    service = ChannelInboxService(
        db,
        task_service=TaskService(db, settings),
        settings=settings,
    )
    recorded = service.record_inbound(
        connector.id,
        identity.platform_user_id,
        "interrupted-chat",
        {
            "name": "natural_language_task",
            "version": 1,
            "text": "解释一个概念。",
        },
    )
    context = service.load_natural_language_route_context(
        connector.id,
        recorded.inbound_id,
    )
    assert context is not None
    assert context.conversation_id == conversation.id
    prepared = service.prepare_chat_submission(
        connector.id,
        recorded.inbound_id,
        route=ChatRoute.CHAT,
        expected_binding_id=binding.id,
        expected_conversation_id=conversation.id,
    )
    assert prepared is not None
    started = service.begin_chat_submission(
        connector.id,
        recorded.inbound_id,
        prepared,
    )
    assert started.outcome == "started"
    adapter = _FakeChatAdapter()
    runner = _runner(
        engine,
        connector,
        settings=settings,
        adapter=adapter,
    )

    recovered = asyncio.run(
        asyncio.wait_for(
            runner.recover_persisted_once(),
            timeout=5.0,
        )
    )

    assert recovered.outcome == "failed"
    assert recovered.result_code == "chat_interrupted"
    assert adapter.classify_calls == []
    assert adapter.respond_calls == []
    db.expire_all()
    assistant = db.scalar(
        select(ConversationMessage).where(
            ConversationMessage.role == "assistant"
        )
    )
    assert assistant is not None
    assert assistant.status == "failed"
    assert assistant.content == CHAT_INTERRUPTED_MESSAGE
    outbox = _outbox_for(db, recorded.inbound_id)
    assert outbox is not None
    assert outbox.message_kind == "inbound_chat_response"
    assert outbox.payload_summary == CHAT_INTERRUPTED_MESSAGE
    assert _count(db, Task) == 0


def test_pending_chat_causes_second_message_to_fail_busy(
    engine,
    db,
    user,
    tmp_path,
):
    connector, identity, conversation, binding = _setup_identity(
        db,
        user,
    )
    settings = _settings(tmp_path)
    service = ChannelInboxService(
        db,
        task_service=TaskService(db, settings),
        settings=settings,
    )
    first = service.record_inbound(
        connector.id,
        identity.platform_user_id,
        "busy-first",
        {
            "name": "natural_language_task",
            "version": 1,
            "text": "第一条消息。",
        },
    )
    prepared = service.prepare_chat_submission(
        connector.id,
        first.inbound_id,
        route=ChatRoute.CHAT,
        expected_binding_id=binding.id,
        expected_conversation_id=conversation.id,
    )
    assert prepared is not None
    assert service.begin_chat_submission(
        connector.id,
        first.inbound_id,
        prepared,
    ).outcome == "started"

    adapter = _FakeChatAdapter()
    runner = _runner(
        engine,
        connector,
        settings=settings,
        adapter=adapter,
    )
    result = _run_frames(
        runner,
        [
            _frame(
                connector,
                identity,
                message_id="busy-second",
                content="第二条消息。",
            )
        ],
    )[0]

    assert result.outcome == "rejected"
    assert result.result_code == "conversation_busy"
    assert len(adapter.classify_calls) == 1
    assert adapter.respond_calls == []
    db.expire_all()
    assert _count(db, ConversationMessage) == 2
    outbox = _outbox_for(db, result.inbound_id)
    assert outbox is not None
    assert outbox.payload_summary == (
        "当前聊天正在处理另一条消息，请稍后重试。"
    )
    assert _count(db, Task) == 0


def test_chat_model_phase_does_not_hold_sqlite_write_transaction(
    tmp_path,
):
    path = tmp_path / "chat-no-write-lock.db"
    file_engine = create_engine(
        f"sqlite:///{path.as_posix()}",
        connect_args={"check_same_thread": False},
    )

    @event.listens_for(file_engine, "connect")
    def configure(connection, _record):
        cursor = connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.execute("PRAGMA busy_timeout=100")
        cursor.close()

    Base.metadata.create_all(file_engine)
    factory = sessionmaker(
        bind=file_engine,
        expire_on_commit=False,
    )
    with factory() as db:
        user = User(
            username="chat-lock-user",
            display_name="Chat Lock User",
            status="active",
        )
        connector = ChannelConnector(
            channel_type="wecom",
            enabled=True,
            bot_id="chat-lock-bot",
            secret_target=f"RemoteAgent/Channels/WeCom/{uuid4()}",
        )
        db.add_all([user, connector])
        db.flush()
        identity = ChannelIdentity(
            connector_id=connector.id,
            platform_user_id="chat-lock-platform-user",
            user_id=user.id,
        )
        conversation = Conversation(
            user_id=user.id,
            title="Original",
            status="active",
        )
        db.add_all([identity, conversation])
        db.flush()
        db.add(
            ConversationChannelBinding(
                conversation_id=conversation.id,
                connector_id=connector.id,
                identity_id=identity.id,
                conversation_type="direct",
                status="active",
            )
        )
        db.commit()
        conversation_id = conversation.id

    class ProbeAdapter:
        def classify(self, *, text, history_text=""):
            return ChatRoute.CHAT

        def respond(self, *, text, history_text=""):
            with factory() as db:
                conversation = db.get(
                    Conversation,
                    conversation_id,
                )
                conversation.title = "Updated during model call"
                db.commit()
            return "写入没有被阻塞。"

    runner = InboxRunner(
        factory,
        connector.id,
        connector.bot_id,
        settings=_settings(tmp_path),
        chat_adapter=ProbeAdapter(),
        natural_language_routing_enabled=True,
    )
    try:
        result = _run_frames(
            runner,
            [
                _frame(
                    connector,
                    identity,
                    message_id="no-write-lock",
                    content="解释一个概念。",
                )
            ],
        )[0]
        assert result.outcome == "completed"
        with factory() as db:
            assert db.get(
                Conversation,
                conversation_id,
            ).title == "Updated during model call"
    finally:
        file_engine.dispose()


def test_persisted_chat_route_recovers_on_original_conversation(
    engine,
    db,
    user,
    tmp_path,
):
    connector, identity, conversation, binding = _setup_identity(
        db,
        user,
    )
    settings = _settings(tmp_path)
    service = ChannelInboxService(
        db,
        task_service=TaskService(db, settings),
        settings=settings,
    )
    recorded = _record_natural_inbound(
        service,
        connector,
        identity,
        message_id="route-chat-recover",
        content="解释一下超导。",
    )
    _persist_route_state(
        service,
        connector,
        recorded.inbound_id,
        state=ROUTE_STATE_CHAT,
        binding_id=binding.id,
        conversation_id=conversation.id,
    )
    adapter = _FakeChatAdapter(answer="恢复后的聊天回答。")
    runner = _runner(
        engine,
        connector,
        settings=settings,
        adapter=adapter,
    )

    result = asyncio.run(
        asyncio.wait_for(
            runner.recover_persisted_once(),
            timeout=5.0,
        )
    )

    assert result.outcome == "completed"
    assert result.result_code == "chat_responded"
    assert adapter.classify_calls == []
    assert len(adapter.respond_calls) == 1
    db.expire_all()
    messages = list(
        db.scalars(
            select(ConversationMessage).order_by(
                ConversationMessage.sequence
            )
        )
    )
    assert len(messages) == 2
    assert all(item.conversation_id == conversation.id for item in messages)
    assert all(item.task_id is None for item in messages)
    assert _count(db, Task) == 0
    assert _count(db, ChannelOutboxMessage) == 1


def test_persisted_chat_route_does_not_move_to_new_active_conversation(
    engine,
    db,
    user,
    tmp_path,
):
    connector, identity, conversation_a, binding_a = _setup_identity(
        db,
        user,
    )
    settings = _settings(tmp_path)
    service = ChannelInboxService(
        db,
        task_service=TaskService(db, settings),
        settings=settings,
    )
    recorded = _record_natural_inbound(
        service,
        connector,
        identity,
        message_id="route-chat-target-changed",
    )
    _persist_route_state(
        service,
        connector,
        recorded.inbound_id,
        state=ROUTE_STATE_CHAT,
        binding_id=binding_a.id,
        conversation_id=conversation_a.id,
    )
    conversation_b = Conversation(
        user_id=user.id,
        title="Conversation B",
        status="active",
    )
    db.add(conversation_b)
    db.flush()
    binding_a.status = "archived"
    db.flush()
    binding_b = ConversationChannelBinding(
        conversation_id=conversation_b.id,
        connector_id=connector.id,
        identity_id=identity.id,
        conversation_type="direct",
        status="active",
    )
    db.add(binding_b)
    db.commit()
    adapter = _FakeChatAdapter()
    runner = _runner(
        engine,
        connector,
        settings=settings,
        adapter=adapter,
    )

    result = asyncio.run(
        asyncio.wait_for(
            runner.recover_persisted_once(),
            timeout=5.0,
        )
    )

    assert result.outcome == "rejected"
    assert result.result_code == "chat_target_unavailable"
    assert adapter.classify_calls == []
    assert adapter.respond_calls == []
    db.expire_all()
    assert _count(db, ConversationMessage) == 0
    assert _count(db, Task) == 0
    assert _count(db, Approval) == 0
    assert _count(db, SessionRecord) == 0
    assert not (tmp_path / "workspaces" / str(conversation_b.id)).exists()
    outbox = _outbox_for(db, recorded.inbound_id)
    assert outbox is not None
    assert outbox.payload_summary == (
        "原聊天目标已变化或不可用，未创建任务，请重新发送。"
    )


def test_persisted_execute_route_recovers_without_chat_adapter(
    engine,
    db,
    user,
    project,
    tmp_path,
):
    connector, identity, conversation, binding = _setup_identity(
        db,
        user,
    )
    identity.selected_project_id = project.id
    db.commit()
    settings = _settings(
        tmp_path,
        chat_enabled=False,
        allowed_project_roots=[str(project.root_path)],
    )
    service = ChannelInboxService(
        db,
        task_service=TaskService(db, settings),
        settings=settings,
    )
    recorded = _record_natural_inbound(
        service,
        connector,
        identity,
        message_id="route-execute-no-adapter",
        content="修改当前项目代码。",
    )
    _persist_route_state(
        service,
        connector,
        recorded.inbound_id,
        state=ROUTE_STATE_EXECUTE,
        binding_id=binding.id,
        conversation_id=conversation.id,
    )
    task_interpreter = _ForbiddenTaskIntent()
    runner = _runner(
        engine,
        connector,
        settings=settings,
        adapter=None,
        task_interpreter=task_interpreter,
    )

    result = asyncio.run(
        asyncio.wait_for(
            runner.recover_persisted_once(),
            timeout=5.0,
        )
    )

    assert result.outcome == "completed"
    assert result.result_code == "task_created"
    assert task_interpreter.calls == 0
    db.expire_all()
    assert _count(db, Task) == 1
    assert _count(db, Approval) == 1
    assert _count(db, SessionRecord) == 1
    task = db.scalar(select(Task))
    remote_session = db.get(SessionRecord, task.session_id)
    assert task.project_id == project.id
    assert remote_session.project_id == project.id
    assert remote_session.conversation_id is None
    assert remote_session.workspace_root is None
    assert not (tmp_path / "workspaces" / str(conversation.id)).exists()

    repeated = asyncio.run(
        asyncio.wait_for(
            runner.recover_persisted_once(),
            timeout=5.0,
        )
    )
    assert repeated.outcome == "empty"
    assert _count(db, Task) == 1
    assert _count(db, Approval) == 1
    assert _count(db, ChannelOutboxMessage) == 1


def test_legacy_persisted_execute_recovers_read_only(
    engine,
    db,
    user,
    project,
    tmp_path,
):
    connector, identity, conversation, binding = _setup_identity(
        db,
        user,
    )
    identity.selected_project_id = project.id
    db.commit()
    settings = _settings(
        tmp_path,
        chat_enabled=False,
        allowed_project_roots=[str(project.root_path)],
    )
    service = ChannelInboxService(
        db,
        task_service=TaskService(db, settings),
        settings=settings,
    )
    recorded = _record_natural_inbound(
        service,
        connector,
        identity,
        message_id="legacy-execute-read",
        content="检查当前项目。",
    )
    _persist_route_state(
        service,
        connector,
        recorded.inbound_id,
        state=ROUTE_STATE_EXECUTE,
        binding_id=binding.id,
        conversation_id=conversation.id,
    )
    runner = _runner(
        engine,
        connector,
        settings=settings,
        adapter=None,
        task_interpreter=_ForbiddenTaskIntent(),
    )
    result = asyncio.run(
        asyncio.wait_for(
            runner.recover_persisted_once(),
            timeout=5,
        )
    )
    assert result.outcome == "completed"
    db.expire_all()
    task = db.scalar(select(Task))
    decision = parse_policy_decision(task.policy_decision_json)
    assert decision.execution_profile_id == GENERIC_CODEX_READ_ONLY_PROFILE
    assert task.status == "pending_approval"


def test_execute_write_creates_task_while_gate_closed(
    engine,
    db,
    user,
    tmp_path,
):
    managed_root = tmp_path / "managed"
    managed_root.mkdir()
    settings = _settings(
        tmp_path,
        codex_sandbox="workspace-write",
        managed_projects_root=managed_root,
    )
    project = ProjectService(db, settings).create(
        user,
        name="Writable",
        project_type="managed",
        root_path=None,
        description=None,
    )
    db.add(
        RuntimeWriteGate(
            id=1,
            state="closed",
            epoch=1,
            updated_at=utc_now(),
            updated_by="test",
        )
    )
    connector, identity, _conversation, _binding = _setup_identity(
        db,
        user,
    )
    identity.selected_project_id = project.id
    db.commit()
    runner = _runner(
        engine,
        connector,
        settings=settings,
        adapter=_FakeChatAdapter(route=ChatRoute.EXECUTE_WRITE),
        task_interpreter=_ForbiddenTaskIntent(),
    )
    result = _run_frames(
        runner,
        [
            _frame(
                connector,
                identity,
                message_id="write-gate-closed",
                content=_CONTROLLED_WRITE_PROMPT,
            )
        ],
    )[0]
    assert result.outcome == "completed"
    assert result.result_code == "task_created"
    db.expire_all()
    assert _count(db, Task) == 1
    assert _count(db, Approval) == 1
    task = db.scalar(select(Task))
    approval = db.scalar(select(Approval))
    assert task.status == "pending_approval"
    assert approval.status == "pending"
    decision = parse_policy_decision(task.policy_decision_json)
    assert (
        decision.execution_profile_id
        == PROJECT_FILE_CREATE_PROFILE
    )
    assert PROJECT_FILE_CREATE_CAPABILITY in decision.execution_capabilities
    assert decision.file_operation_set_sha256 is not None
    operation_set = db.scalar(select(ProjectFileOperationSet))
    assert operation_set is not None
    assert (
        operation_set.operation_set_sha256
        == decision.file_operation_set_sha256
    )
    assert approval.request_details["file_operation_set_sha256"] == (
        operation_set.operation_set_sha256
    )


def test_execute_write_creates_exact_workspace_write_task_when_gate_open(
    engine,
    db,
    user,
    tmp_path,
):
    managed_root = tmp_path / "managed"
    managed_root.mkdir()
    settings = _settings(
        tmp_path,
        codex_sandbox="workspace-write",
        managed_projects_root=managed_root,
    )
    project = ProjectService(db, settings).create(
        user,
        name="Writable",
        project_type="managed",
        root_path=None,
        description=None,
    )
    db.add(
        RuntimeWriteGate(
            id=1,
            state="open",
            epoch=1,
            updated_at=utc_now(),
            updated_by="test",
        )
    )
    connector, identity, _conversation, _binding = _setup_identity(
        db,
        user,
    )
    identity.selected_project_id = project.id
    db.commit()
    runner = _runner(
        engine,
        connector,
        settings=settings,
        adapter=_FakeChatAdapter(route=ChatRoute.EXECUTE_WRITE),
        task_interpreter=_ForbiddenTaskIntent(),
    )
    result = _run_frames(
        runner,
        [
            _frame(
                connector,
                identity,
                message_id="write-gate-open",
                content=_CONTROLLED_WRITE_PROMPT,
            )
        ],
    )[0]
    assert result.outcome == "completed"
    assert result.result_code == "task_created"
    db.expire_all()
    task = db.scalar(select(Task))
    assert task.status == "pending_approval"
    decision = parse_policy_decision(task.policy_decision_json)
    assert (
        decision.execution_profile_id
        == PROJECT_FILE_CREATE_PROFILE
    )
    assert PROJECT_FILE_CREATE_CAPABILITY in decision.execution_capabilities
    assert decision.file_operation_set_sha256 is not None


def test_execute_write_without_explicit_file_operations_clarifies(
    engine,
    db,
    user,
    tmp_path,
):
    managed_root = tmp_path / "managed"
    managed_root.mkdir()
    settings = _settings(
        tmp_path,
        codex_sandbox="workspace-write",
        managed_projects_root=managed_root,
    )
    project = ProjectService(db, settings).create(
        user,
        name="Writable",
        project_type="managed",
        root_path=None,
        description=None,
    )
    connector, identity, _conversation, _binding = _setup_identity(
        db,
        user,
    )
    identity.selected_project_id = project.id
    db.commit()
    runner = _runner(
        engine,
        connector,
        settings=settings,
        adapter=_FakeChatAdapter(route=ChatRoute.EXECUTE_WRITE),
        task_interpreter=_ForbiddenTaskIntent(),
    )
    result = _run_frames(
        runner,
        [
            _frame(
                connector,
                identity,
                message_id="write-needs-clarify",
                content="修改项目文件。",
            )
        ],
    )[0]
    assert result.outcome == "completed"
    assert result.result_code == "chat_clarified"
    db.expire_all()
    assert _count(db, Task) == 0
    assert _count(db, Approval) == 0
    assert _count(db, ProjectFileOperationSet) == 0


def test_execute_write_rejects_mapped_project_even_when_gate_open(
    engine,
    db,
    user,
    project,
    tmp_path,
):
    settings = _settings(
        tmp_path,
        codex_sandbox="workspace-write",
        allowed_project_roots=[str(project.root_path)],
    )
    db.add(
        RuntimeWriteGate(
            id=1,
            state="open",
            epoch=1,
            updated_at=utc_now(),
            updated_by="test",
        )
    )
    connector, identity, _conversation, _binding = _setup_identity(
        db,
        user,
    )
    identity.selected_project_id = project.id
    db.commit()
    runner = _runner(
        engine,
        connector,
        settings=settings,
        adapter=_FakeChatAdapter(route=ChatRoute.EXECUTE_WRITE),
        task_interpreter=_ForbiddenTaskIntent(),
    )
    result = _run_frames(
        runner,
        [
            _frame(
                connector,
                identity,
                message_id="mapped-write",
                content=_CONTROLLED_WRITE_PROMPT,
            )
        ],
    )[0]
    assert result.outcome == "rejected"
    assert result.result_code == "project_write_requires_managed"
    db.expire_all()
    assert _count(db, Task) == 0


def test_persisted_execute_route_reconciles_existing_task_link(
    engine,
    db,
    user,
    project,
    tmp_path,
):
    connector, identity, conversation, binding = _setup_identity(
        db,
        user,
    )
    identity.selected_project_id = project.id
    db.commit()
    settings = _settings(
        tmp_path,
        chat_enabled=False,
        allowed_project_roots=[str(project.root_path)],
    )
    service = ChannelInboxService(
        db,
        task_service=TaskService(db, settings),
        settings=settings,
    )
    recorded = _record_natural_inbound(
        service,
        connector,
        identity,
        message_id="route-execute-existing-task",
        content="修改 Projectless 工作区。",
    )
    _persist_route_state(
        service,
        connector,
        recorded.inbound_id,
        state=ROUTE_STATE_EXECUTE,
        binding_id=binding.id,
        conversation_id=conversation.id,
    )
    runner = _runner(
        engine,
        connector,
        settings=settings,
        adapter=None,
    )
    first = asyncio.run(
        asyncio.wait_for(
            runner.recover_persisted_once(),
            timeout=5.0,
        )
    )
    assert first.outcome == "completed"
    inbound = db.get(ChannelInboundMessage, recorded.inbound_id)
    inbound.command_status = "received"
    inbound.result_code = ROUTE_STATE_EXECUTE
    inbound.completed_at = None
    db.commit()

    recovered = asyncio.run(
        asyncio.wait_for(
            runner.recover_persisted_once(),
            timeout=5.0,
        )
    )

    assert recovered.outcome == "completed"
    assert recovered.result_code == "already_linked"
    db.expire_all()
    assert _count(db, Task) == 1
    assert _count(db, Approval) == 1
    assert _count(db, ChannelTaskLink) == 1
    assert _count(db, ChannelOutboxMessage) == 1


def test_persisted_execute_route_fails_closed_when_target_changed(
    engine,
    db,
    user,
    project,
    tmp_path,
):
    connector, identity, conversation_a, binding_a = _setup_identity(
        db,
        user,
    )
    identity.selected_project_id = project.id
    db.commit()
    settings = _settings(
        tmp_path,
        chat_enabled=False,
        allowed_project_roots=[str(project.root_path)],
    )
    service = ChannelInboxService(
        db,
        task_service=TaskService(db, settings),
        settings=settings,
    )
    recorded = _record_natural_inbound(
        service,
        connector,
        identity,
        message_id="route-execute-target-changed",
        content="修改当前项目代码。",
    )
    _persist_route_state(
        service,
        connector,
        recorded.inbound_id,
        state=ROUTE_STATE_EXECUTE,
        binding_id=binding_a.id,
        conversation_id=conversation_a.id,
    )
    conversation_b = Conversation(
        user_id=user.id,
        title="Conversation B",
        status="active",
    )
    db.add(conversation_b)
    db.flush()
    binding_a.status = "archived"
    db.flush()
    db.add(
        ConversationChannelBinding(
            conversation_id=conversation_b.id,
            connector_id=connector.id,
            identity_id=identity.id,
            conversation_type="direct",
            status="active",
        )
    )
    db.commit()
    runner = _runner(
        engine,
        connector,
        settings=settings,
        adapter=None,
    )

    result = asyncio.run(
        asyncio.wait_for(
            runner.recover_persisted_once(),
            timeout=5.0,
        )
    )

    assert result.outcome == "rejected"
    assert result.result_code == "chat_target_unavailable"
    assert _count(db, Task) == 0
    assert _count(db, Approval) == 0
    assert _count(db, ConversationMessage) == 0
    assert not (tmp_path / "workspaces" / str(conversation_b.id)).exists()


def test_persisted_clarify_route_recovers_once_without_models(
    engine,
    db,
    user,
    tmp_path,
):
    connector, identity, conversation, binding = _setup_identity(
        db,
        user,
    )
    settings = _settings(tmp_path, chat_enabled=False)
    service = ChannelInboxService(
        db,
        task_service=TaskService(db, settings),
        settings=settings,
    )
    recorded = _record_natural_inbound(
        service,
        connector,
        identity,
        message_id="route-clarify-recover",
        content="帮我分析这个结果。",
    )
    _persist_route_state(
        service,
        connector,
        recorded.inbound_id,
        state=ROUTE_STATE_CLARIFY,
        binding_id=binding.id,
        conversation_id=conversation.id,
    )
    runner = _runner(
        engine,
        connector,
        settings=settings,
        adapter=None,
    )

    result = asyncio.run(
        asyncio.wait_for(
            runner.recover_persisted_once(),
            timeout=5.0,
        )
    )

    assert result.outcome == "completed"
    assert result.result_code == "chat_clarified"
    db.expire_all()
    messages = list(
        db.scalars(
            select(ConversationMessage).order_by(
                ConversationMessage.sequence
            )
        )
    )
    assert len(messages) == 2
    assert all(item.conversation_id == conversation.id for item in messages)
    assert all(item.task_id is None for item in messages)
    assert messages[1].content == CHAT_CLARIFICATION_MESSAGE
    assert _count(db, Task) == 0
    assert _count(db, ChannelOutboxMessage) == 1

    repeated = asyncio.run(
        asyncio.wait_for(
            runner.recover_persisted_once(),
            timeout=5.0,
        )
    )
    assert repeated.outcome == "empty"
    assert _count(db, ConversationMessage) == 2
    assert _count(db, ChannelOutboxMessage) == 1


def test_persisted_failed_route_is_terminal_and_not_reclassified(
    engine,
    db,
    user,
    tmp_path,
):
    connector, identity, conversation, binding = _setup_identity(
        db,
        user,
    )
    settings = _settings(tmp_path)
    service = ChannelInboxService(
        db,
        task_service=TaskService(db, settings),
        settings=settings,
    )
    recorded = _record_natural_inbound(
        service,
        connector,
        identity,
        message_id="route-failed-recover",
    )
    _persist_route_state(
        service,
        connector,
        recorded.inbound_id,
        state=ROUTE_STATE_FAILED,
        binding_id=binding.id,
        conversation_id=conversation.id,
    )
    adapter = _FakeChatAdapter()
    runner = _runner(
        engine,
        connector,
        settings=settings,
        adapter=adapter,
    )

    result = asyncio.run(
        asyncio.wait_for(
            runner.recover_persisted_once(),
            timeout=5.0,
        )
    )

    assert result.outcome == "failed"
    assert result.result_code == "chat_route_unavailable"
    assert adapter.classify_calls == []
    assert adapter.respond_calls == []
    assert _count(db, Task) == 0
    assert _count(db, ConversationMessage) == 0
    assert _count(db, ChannelOutboxMessage) == 1
    inbound = db.get(ChannelInboundMessage, recorded.inbound_id)
    assert inbound.command_status == "failed"
    assert inbound.result_code == "chat_route_unavailable"

    repeated = asyncio.run(
        asyncio.wait_for(
            runner.recover_persisted_once(),
            timeout=5.0,
        )
    )
    assert repeated.outcome == "empty"
    assert _count(db, ChannelOutboxMessage) == 1
    assert db.get(
        ChannelInboundMessage,
        recorded.inbound_id,
    ).result_code == "chat_route_unavailable"


@pytest.mark.parametrize(
    "target_case",
    [
        "binding_revoked",
        "binding_repointed",
        "conversation_archived",
        "target_metadata_missing",
    ],
)
def test_persisted_route_target_must_match_original_binding(
    engine,
    db,
    user,
    tmp_path,
    target_case,
):
    connector, identity, conversation_a, binding_a = _setup_identity(
        db,
        user,
    )
    settings = _settings(tmp_path)
    service = ChannelInboxService(
        db,
        task_service=TaskService(db, settings),
        settings=settings,
    )
    recorded = _record_natural_inbound(
        service,
        connector,
        identity,
        message_id=f"route-target-{target_case}",
    )
    if target_case == "target_metadata_missing":
        inbound = db.get(ChannelInboundMessage, recorded.inbound_id)
        inbound.result_code = ROUTE_STATE_CHAT
        db.commit()
    else:
        _persist_route_state(
            service,
            connector,
            recorded.inbound_id,
            state=ROUTE_STATE_CHAT,
            binding_id=binding_a.id,
            conversation_id=conversation_a.id,
        )
    if target_case == "binding_revoked":
        binding_a.status = "archived"
        db.commit()
    elif target_case == "binding_repointed":
        conversation_b = Conversation(
            user_id=user.id,
            title="Repointed",
            status="active",
        )
        db.add(conversation_b)
        db.flush()
        binding_a.conversation_id = conversation_b.id
        db.commit()
    elif target_case == "conversation_archived":
        conversation_a.status = "archived"
        db.commit()
    adapter = _FakeChatAdapter()
    runner = _runner(
        engine,
        connector,
        settings=settings,
        adapter=adapter,
    )

    result = asyncio.run(
        asyncio.wait_for(
            runner.recover_persisted_once(),
            timeout=5.0,
        )
    )

    assert result.outcome == "rejected"
    assert result.result_code == "chat_target_unavailable"
    assert adapter.classify_calls == []
    assert adapter.respond_calls == []
    db.expire_all()
    assert _count(db, ConversationMessage) == 0
    assert _count(db, Task) == 0
    assert _count(db, Approval) == 0
    assert _count(db, SessionRecord) == 0


def test_persisted_unbound_execute_ignores_new_active_conversation(
    engine,
    db,
    user,
    project,
    remote_session,
    tmp_path,
):
    connector, identity, _conversation, _binding = _setup_identity(
        db,
        user,
        active_conversation=False,
    )
    identity.selected_project_id = project.id
    db.commit()
    settings = _settings(
        tmp_path,
        chat_enabled=False,
        allowed_project_roots=[str(project.root_path)],
    )
    service = ChannelInboxService(
        db,
        task_service=TaskService(db, settings),
        settings=settings,
    )
    prompt = "修改当前项目。"
    recorded = _record_natural_inbound(
        service,
        connector,
        identity,
        message_id="unbound-execute-recovery",
        content=prompt,
    )
    _persist_route_state(
        service,
        connector,
        recorded.inbound_id,
        state=ROUTE_STATE_EXECUTE,
        binding_id=None,
        conversation_id=None,
    )

    conversation = Conversation(
        user_id=user.id,
        title="New Active Conversation",
        status="active",
    )
    db.add(conversation)
    db.flush()
    binding = ConversationChannelBinding(
        conversation_id=conversation.id,
        connector_id=connector.id,
        identity_id=identity.id,
        conversation_type="direct",
        status="active",
    )
    db.add(binding)
    db.commit()

    interpreter = _ForbiddenTaskIntent()
    runner = _runner(
        engine,
        connector,
        settings=settings,
        adapter=None,
        task_interpreter=interpreter,
    )

    result = asyncio.run(
        asyncio.wait_for(
            runner.recover_persisted_once(),
            timeout=5.0,
        )
    )

    assert result.outcome == "completed"
    assert result.result_code == "task_created"
    db.expire_all()
    assert _count(db, Task) == 1
    assert _count(db, Approval) == 1
    assert _count(db, ChannelTaskLink) == 1
    assert _count(db, ChannelOutboxMessage) == 1
    task = db.scalar(select(Task))
    assert task.project_id == project.id
    assert task.session_id != remote_session.id
    assert task.description == prompt
    assert _count(db, Conversation) == 1
    assert _count(db, ConversationChannelBinding) == 1
    assert _count(db, ConversationMessage) == 0
    stored_conversation = db.get(Conversation, conversation.id)
    assert stored_conversation.title == "New Active Conversation"
    assert stored_conversation.status == "active"
    stored_binding = db.get(ConversationChannelBinding, binding.id)
    assert stored_binding.conversation_id == conversation.id
    assert stored_binding.status == "active"

    repeated = asyncio.run(
        asyncio.wait_for(
            runner.recover_persisted_once(),
            timeout=5.0,
        )
    )
    assert repeated.outcome == "empty"
    assert _count(db, Task) == 1
    assert _count(db, Approval) == 1
    assert _count(db, ChannelTaskLink) == 1
    assert _count(db, ChannelOutboxMessage) == 1


def test_failed_route_transition_preserves_bound_target(
    db,
    user,
    tmp_path,
):
    connector, identity, conversation, binding = _setup_identity(db, user)
    settings = _settings(tmp_path)
    service = ChannelInboxService(
        db,
        task_service=TaskService(db, settings),
        settings=settings,
    )
    recorded = _record_natural_inbound(
        service,
        connector,
        identity,
        message_id="bound-route-failed",
    )
    assert service.claim_natural_language_route(
        connector.id,
        recorded.inbound_id,
        pending_state=ROUTE_STATE_PENDING,
        binding_id=binding.id,
        conversation_id=conversation.id,
    )
    assert service.set_natural_language_route_state(
        connector.id,
        recorded.inbound_id,
        expected_state=ROUTE_STATE_PENDING,
        new_state=ROUTE_STATE_FAILED,
    )

    db.expire_all()
    inbound = db.get(ChannelInboundMessage, recorded.inbound_id)
    metadata = inbound.normalized_command["_remote_agent_routing"]
    assert metadata["binding_id"] == str(binding.id)
    assert metadata["conversation_id"] == str(conversation.id)
    assert metadata["state"] == ROUTE_STATE_FAILED
    final_command = deepcopy(inbound.normalized_command)

    assert not service.set_natural_language_route_state(
        connector.id,
        recorded.inbound_id,
        expected_state=ROUTE_STATE_PENDING,
        new_state=ROUTE_STATE_CHAT,
    )
    db.expire_all()
    inbound = db.get(ChannelInboundMessage, recorded.inbound_id)
    assert inbound.normalized_command == final_command
    assert inbound.result_code == ROUTE_STATE_FAILED


def test_failed_route_transition_preserves_unbound_target(
    db,
    user,
    tmp_path,
):
    connector, identity, _conversation, _binding = _setup_identity(
        db,
        user,
        active_conversation=False,
    )
    settings = _settings(tmp_path)
    service = ChannelInboxService(
        db,
        task_service=TaskService(db, settings),
        settings=settings,
    )
    recorded = _record_natural_inbound(
        service,
        connector,
        identity,
        message_id="unbound-route-failed",
    )
    assert service.claim_natural_language_route(
        connector.id,
        recorded.inbound_id,
        pending_state=ROUTE_STATE_PENDING,
        binding_id=None,
        conversation_id=None,
    )
    assert service.set_natural_language_route_state(
        connector.id,
        recorded.inbound_id,
        expected_state=ROUTE_STATE_PENDING,
        new_state=ROUTE_STATE_FAILED,
    )

    db.expire_all()
    metadata = db.get(
        ChannelInboundMessage,
        recorded.inbound_id,
    ).normalized_command["_remote_agent_routing"]
    assert metadata["binding_id"] is None
    assert metadata["conversation_id"] is None
    assert metadata["state"] == ROUTE_STATE_FAILED


@pytest.mark.parametrize(
    "replacement_binding_id",
    ["empty", "nonempty"],
)
def test_route_transition_rejects_replacement_target(
    db,
    user,
    tmp_path,
    replacement_binding_id,
):
    has_bound_target = replacement_binding_id == "empty"
    connector, identity, conversation, binding = _setup_identity(
        db,
        user,
        active_conversation=has_bound_target,
    )
    settings = _settings(tmp_path)
    service = ChannelInboxService(
        db,
        task_service=TaskService(db, settings),
        settings=settings,
    )
    recorded = _record_natural_inbound(
        service,
        connector,
        identity,
        message_id=f"route-target-replacement-{replacement_binding_id}",
    )
    initial_binding_id = binding.id if binding is not None else None
    initial_conversation_id = (
        conversation.id if conversation is not None else None
    )
    assert service.claim_natural_language_route(
        connector.id,
        recorded.inbound_id,
        pending_state=ROUTE_STATE_PENDING,
        binding_id=initial_binding_id,
        conversation_id=initial_conversation_id,
    )
    replacement_id = (
        None if has_bound_target else uuid4()
    )

    with pytest.raises(TypeError):
        service.set_natural_language_route_state(
            connector.id,
            recorded.inbound_id,
            expected_state=ROUTE_STATE_PENDING,
            new_state=ROUTE_STATE_FAILED,
            binding_id=replacement_id,
            conversation_id=replacement_id,
        )

    db.expire_all()
    inbound = db.get(ChannelInboundMessage, recorded.inbound_id)
    assert inbound.result_code == ROUTE_STATE_PENDING
    metadata = inbound.normalized_command["_remote_agent_routing"]
    assert metadata["binding_id"] == (
        str(initial_binding_id) if initial_binding_id is not None else None
    )
    assert metadata["conversation_id"] == (
        str(initial_conversation_id)
        if initial_conversation_id is not None
        else None
    )
    assert metadata["state"] == ROUTE_STATE_PENDING


def test_route_transition_with_corrupt_target_is_atomic(
    db,
    user,
    tmp_path,
):
    connector, identity, conversation, binding = _setup_identity(db, user)
    settings = _settings(tmp_path)
    service = ChannelInboxService(
        db,
        task_service=TaskService(db, settings),
        settings=settings,
    )
    recorded = _record_natural_inbound(
        service,
        connector,
        identity,
        message_id="corrupt-route-target",
    )
    assert service.claim_natural_language_route(
        connector.id,
        recorded.inbound_id,
        pending_state=ROUTE_STATE_PENDING,
        binding_id=binding.id,
        conversation_id=conversation.id,
    )
    inbound = db.get(ChannelInboundMessage, recorded.inbound_id)
    corrupt_command = deepcopy(inbound.normalized_command)
    corrupt_command["_remote_agent_routing"]["conversation_id"] = None
    inbound.normalized_command = corrupt_command
    db.commit()
    before = deepcopy(inbound.normalized_command)

    assert not service.set_natural_language_route_state(
        connector.id,
        recorded.inbound_id,
        expected_state=ROUTE_STATE_PENDING,
        new_state=ROUTE_STATE_FAILED,
    )

    db.expire_all()
    inbound = db.get(ChannelInboundMessage, recorded.inbound_id)
    assert inbound.normalized_command == before
    assert inbound.result_code == ROUTE_STATE_PENDING
