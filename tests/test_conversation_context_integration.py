import asyncio
import json
import threading
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, event, select
from sqlalchemy.orm import sessionmaker

from backend.adapters import codex_adapter as codex_adapter_module
from backend.adapters.codex_adapter import CodexAdapter
from backend.adapters.codex_cli import CodexCliPaths
from backend.channels.inbox_runner import InboxRunner
from backend.channels.task_event_scanner import ChannelTaskEventScanner
from backend.services.approval_service import ApprovalService
from backend.services.conversation_channel_binding_service import (
    ConversationChannelBindingService,
)
from backend.services.conversation_management_service import (
    ConversationManagementIntent,
    ConversationManagementService,
)
from backend.services.conversation_context_builder import (
    HISTORY_HEADER,
    HISTORY_TRUNCATION_MARKER,
)
from backend.services.conversation_message_service import (
    ConversationMessageService,
)
from backend.services.conversation_service import ConversationService
from backend.services.task_service import TaskService
from backend.services.task_state_machine import TaskStateMachine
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
    SessionRecord,
    Task,
    TaskEvent,
    User,
)
from backend.workers.worker import Worker

CURRENT_REQUEST_SEPARATOR = "\n\n[CURRENT REQUEST]\n"


@pytest.fixture
def integration_db(tmp_path):
    engine = create_engine(
        f"sqlite:///{(tmp_path / 'context-integration.sqlite3').as_posix()}",
        connect_args={"check_same_thread": False},
    )

    @event.listens_for(engine, "connect")
    def configure_sqlite(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("PRAGMA busy_timeout=5000")

    Base.metadata.create_all(engine)
    factory = sessionmaker(
        bind=engine,
        expire_on_commit=False,
        autoflush=False,
    )
    yield factory
    engine.dispose()


def _settings(
    tmp_path,
    *,
    history_max_chars=32_000,
    history_max_message_chars=8_000,
):
    return Settings(
        app_env="test",
        worker_adapter="codex",
        codex_provider="deepseek",
        codex_sandbox="read-only",
        conversation_workspace_root=str(tmp_path / "workspaces"),
        conversation_history_max_chars=history_max_chars,
        conversation_history_max_message_chars=history_max_message_chars,
        worker_poll_interval=0.01,
        worker_heartbeat_interval=0.02,
        worker_stale_after=0.5,
        codex_output_poll_interval=0.01,
    )


def _cli_paths(tmp_path):
    root = tmp_path / f"cli-{uuid4().hex}"
    node = root / "node.exe"
    node.parent.mkdir(parents=True)
    node.write_text("fake", encoding="utf-8")
    codex_dir = root / "node_modules" / "@openai" / "codex"
    (codex_dir / "bin").mkdir(parents=True)
    js_entry = codex_dir / "bin" / "codex.js"
    js_entry.write_text("// fake", encoding="utf-8")
    (codex_dir / "package.json").write_text(
        json.dumps({"version": "0.148.0"}),
        encoding="utf-8",
    )
    return CodexCliPaths(
        str(node),
        str(js_entry),
        str(root / "CODEX_HOME"),
        "0.148.0",
    )


class _FakeWorkerSupervisor:
    def __init__(self, stdout=b""):
        self._stdout = stdout
        self._stdout_seq = 0
        self._stderr_seq = 0
        self.argv = None
        self.cwd = None
        self.env = None
        self.stdin = bytearray()
        self.closed_stdin = False
        self.terminated = False
        self.closed = False

    def start(self, command, *, cwd=None, env=None, stdio=False):
        self.argv = list(command)
        self.cwd = cwd
        self.env = env
        return SimpleNamespace(
            process_id=1234,
            process_started_at="2026-01-01T00:00:00+00:00",
        )

    def write_stdin(self, data):
        self.stdin.extend(data)
        return {"accepted": True, "pending": 0}

    def flush_stdin(self, timeout=None):
        return {
            "flushed": True,
            "written_bytes": len(self.stdin),
            "pending_bytes": 0,
            "closed": self.closed_stdin,
            "error": None,
        }

    def close_stdin(self):
        self.closed_stdin = True

    def read_output(
        self,
        stream,
        *,
        after_seq=0,
        max_bytes=65536,
    ):
        if stream != "stdout":
            return stream, after_seq, b"", True
        if self._stdout_seq >= len(self._stdout):
            return stream, self._stdout_seq, b"", True
        start = self._stdout_seq
        end = min(start + max_bytes, len(self._stdout))
        chunk = self._stdout[start:end]
        self._stdout_seq = end
        return stream, end, chunk, end >= len(self._stdout)

    def wait(
        self,
        managed,
        *,
        timeout_seconds=None,
        cancellation_requested=None,
        poll_interval=0.1,
    ):
        return SimpleNamespace(state="succeeded", exit_code=0)

    def terminate(self, managed, *, exit_code=1):
        self.terminated = True
        return 1

    def active_processes(self):
        return []

    def close(self):
        self.closed = True


class _BlockingWorkerSupervisor(_FakeWorkerSupervisor):
    def __init__(self, stdout):
        super().__init__(stdout)
        self.started = threading.Event()
        self.release = threading.Event()

    def wait(
        self,
        managed,
        *,
        timeout_seconds=None,
        cancellation_requested=None,
        poll_interval=0.1,
    ):
        self.started.set()
        if not self.release.wait(timeout=15):
            raise AssertionError("timed out waiting to release background task")
        return SimpleNamespace(state="succeeded", exit_code=0)


def _jsonl(thread_id, answer):
    events = [
        {"type": "thread.started", "thread_id": thread_id},
        {"type": "turn.started"},
        {
            "type": "item.completed",
            "item": {"type": "agent_message", "text": answer},
        },
        {"type": "turn.completed", "usage": {"input_tokens": 5}},
    ]
    return (
        "\n".join(
            json.dumps(item, ensure_ascii=False)
            for item in events
        )
        + "\n"
    ).encode("utf-8")


def _patch_fake_provider(monkeypatch):
    monkeypatch.setattr(
        codex_adapter_module,
        "build_provider_env",
        lambda _settings, _spec: {
            "DEEPSEEK_API_KEY": "sk-test-context-integration"
        },
    )


def _create_conversation(factory, *, title, user_id=None):
    with factory() as db:
        user = db.get(User, user_id) if user_id is not None else None
        if user is None:
            user = User(
                username=f"context-{uuid4().hex}",
                display_name="Context Integration",
                status="active",
            )
            db.add(user)
            db.commit()
        conversation = ConversationService(db).create(
            user,
            title=title,
        )
        return user.id, conversation.id


def _append_turn(
    factory,
    settings,
    *,
    user_id,
    conversation_id,
    content,
):
    with factory() as db:
        user = db.get(User, user_id)
        turn = ConversationMessageService(
            db,
            settings=settings,
        ).append_user_message(
            user,
            conversation_id,
            content=content,
            client_message_id=str(uuid4()),
        )
        return (
            turn.task_id,
            turn.approval_id,
            turn.user_message.id,
            turn.assistant_message.id,
        )


def _approve_turn(factory, *, user_id, approval_id):
    with factory() as db:
        user = db.get(User, user_id)
        ApprovalService(db).decide(
            user,
            approval_id,
            approve=True,
            reason="M4-5-3 integration approval",
        )


def _start_worker(factory, settings, tmp_path):
    adapter = CodexAdapter(
        factory,
        settings,
        cli_paths=_cli_paths(tmp_path),
        project_root=tmp_path,
    )
    worker = Worker(
        factory,
        settings,
        adapter=adapter,
        process_supervisor=_FakeWorkerSupervisor(),
        worker_id=f"m453-{uuid4().hex}",
    )
    worker.start()
    return worker


def _stop_worker(worker):
    worker.stop()
    worker._shutdown()


def _run_turn(
    worker,
    *,
    thread_id,
    answer,
):
    supervisor = _FakeWorkerSupervisor(
        _jsonl(thread_id, answer)
    )
    worker.process_supervisor = supervisor
    assert worker.run_once() is True
    return supervisor


class _FakeWeComClient:
    is_connected = True


class _FakeWeComHandle:
    client = _FakeWeComClient()
    closed = False


class _UnexpectedInterpreter:
    def __init__(self):
        self.calls = []

    def interpret(self, text):
        self.calls.append(text)
        raise AssertionError("TaskIntent must not run for a bound identity")


def _create_wecom_binding(
    factory,
    *,
    user_id,
    conversation_id,
):
    bot_id = f"m47-bot-{uuid4().hex}"
    platform_user_id = f"m47-user-{uuid4().hex}"
    with factory() as db:
        user = db.get(User, user_id)
        connector = ChannelConnector(
            channel_type="wecom",
            enabled=True,
            bot_id=bot_id,
            secret_target=f"RemoteAgent/Channels/WeCom/{uuid4()}",
        )
        db.add(connector)
        db.flush()
        identity = ChannelIdentity(
            connector_id=connector.id,
            platform_user_id=platform_user_id,
            user_id=user_id,
        )
        db.add(identity)
        db.commit()
        binding = ConversationChannelBindingService(db).create(
            user,
            conversation_id,
            connector_id=connector.id,
            identity_id=identity.id,
        )
        return {
            "connector_id": connector.id,
            "identity_id": identity.id,
            "binding_id": binding.id,
            "bot_id": bot_id,
            "platform_user_id": platform_user_id,
        }


def _wecom_frame(
    context,
    *,
    message_id,
    content,
):
    return {
        "cmd": "aibot_msg_callback",
        "headers": {"req_id": f"req-{message_id}"},
        "body": {
            "msgid": message_id,
            "aibotid": context["bot_id"],
            "chattype": "single",
            "from": {
                "userid": context["platform_user_id"],
            },
            "msgtype": "text",
            "text": {"content": content},
            "response_url": "https://example.invalid/not-used",
        },
    }


def _process_inbound(
    runner,
    frame,
):
    async def scenario():
        handle = _FakeWeComHandle()
        token = runner.activate_connection(handle)
        submitted = runner.submit_frame(token, frame)
        assert submitted.accepted is True
        return await asyncio.wait_for(
            runner.run_once(),
            timeout=2.0,
        )

    return asyncio.run(scenario())


def _linked_turn(factory, inbound_id):
    with factory() as db:
        link = db.scalar(
            select(ChannelTaskLink).where(
                ChannelTaskLink.origin_inbound_message_id == inbound_id
            )
        )
        task = db.get(Task, link.task_id)
        approval = db.scalar(
            select(Approval).where(Approval.task_id == task.id)
        )
        user_message = db.scalar(
            select(ConversationMessage).where(
                ConversationMessage.task_id == task.id,
                ConversationMessage.role == "user",
            )
        )
        assistant_message = db.scalar(
            select(ConversationMessage).where(
                ConversationMessage.task_id == task.id,
                ConversationMessage.role == "assistant",
            )
        )
        return (
            task.id,
            approval.id,
            user_message.id,
            assistant_message.id,
        )


def _complete_directly(
    factory,
    *,
    user_id,
    task_id,
    approval_id,
    answer,
):
    _approve_turn(
        factory,
        user_id=user_id,
        approval_id=approval_id,
    )
    with factory() as db:
        machine = TaskStateMachine(db)
        machine.transition(
            task_id,
            "running",
            "task.started",
        )
        task = db.get(Task, task_id)
        task.final_answer = answer
        task.final_answer_truncated = False
        machine.transition(
            task_id,
            "succeeded",
            "task.succeeded",
        )


def _transition_turn_to(
    factory,
    *,
    user_id,
    task_id,
    approval_id,
    status,
):
    _approve_turn(
        factory,
        user_id=user_id,
        approval_id=approval_id,
    )
    with factory() as db:
        machine = TaskStateMachine(db)
        machine.transition(
            task_id,
            "running",
            "task.started",
        )
        machine.transition(
            task_id,
            status,
            f"task.{status}",
            content=f"forced {status}",
            error_message=f"forced {status}",
        )


def test_two_turn_stateless_conversation_delivers_first_completed_round(
    integration_db,
    tmp_path,
    monkeypatch,
):
    settings = _settings(tmp_path)
    _patch_fake_provider(monkeypatch)
    worker = _start_worker(integration_db, settings, tmp_path)
    try:
        user_id, conversation_id = _create_conversation(
            integration_db,
            title="Two turn continuity",
        )
        first_request = "请记住本次测试中的标识符 ALPHA-2026。"
        first_answer = "本次测试标识符是 ALPHA-2026。"
        first_task_id, first_approval_id, _, first_assistant_id = (
            _append_turn(
                integration_db,
                settings,
                user_id=user_id,
                conversation_id=conversation_id,
                content=first_request,
            )
        )
        _approve_turn(
            integration_db,
            user_id=user_id,
            approval_id=first_approval_id,
        )
        _run_turn(
            worker,
            thread_id="turn-one",
            answer=first_answer,
        )
        with integration_db() as db:
            first_task = db.get(Task, first_task_id)
            first_assistant = db.get(
                ConversationMessage,
                first_assistant_id,
            )
            assert first_task.status == "succeeded"
            assert first_task.description == first_request
            assert first_assistant.status == "completed"
            assert first_assistant.content == first_answer

        _, other_conversation_id = _create_conversation(
            integration_db,
            title="Other conversation",
            user_id=user_id,
        )
        other_task_id, other_approval_id, _, _ = _append_turn(
            integration_db,
            settings,
            user_id=user_id,
            conversation_id=other_conversation_id,
            content="OTHER-CONVERSATION-USER",
        )
        _complete_directly(
            integration_db,
            user_id=user_id,
            task_id=other_task_id,
            approval_id=other_approval_id,
            answer="OTHER-CONVERSATION-ANSWER",
        )

        second_request = "刚才的测试标识符是什么？"
        second_answer = "ALPHA-2026"
        second_task_id, second_approval_id, _, second_assistant_id = (
            _append_turn(
                integration_db,
                settings,
                user_id=user_id,
                conversation_id=conversation_id,
                content=second_request,
            )
        )
        _approve_turn(
            integration_db,
            user_id=user_id,
            approval_id=second_approval_id,
        )
        second_supervisor = _run_turn(
            worker,
            thread_id="turn-two",
            answer=second_answer,
        )
    finally:
        _stop_worker(worker)

    prompt = second_supervisor.stdin.decode("utf-8")
    assert prompt.startswith(HISTORY_HEADER)
    assert prompt.index(f"User:\n{first_request}") < prompt.index(
        f"Assistant:\n{first_answer}"
    )
    assert prompt.index(f"Assistant:\n{first_answer}") < prompt.index(
        f"[CURRENT REQUEST]\n{second_request}"
    )
    assert prompt.count(second_request) == 1
    assert prompt.endswith(second_request)
    assert "OTHER-CONVERSATION" not in prompt
    assert "resume" not in second_supervisor.argv
    with integration_db() as db:
        second_task = db.get(Task, second_task_id)
        second_assistant = db.get(
            ConversationMessage,
            second_assistant_id,
        )
        first_assistant = db.get(
            ConversationMessage,
            first_assistant_id,
        )
        assert second_task.status == "succeeded"
        assert second_task.description == second_request
        assert second_assistant.status == "completed"
        assert second_assistant.content == second_answer
        assert first_assistant.status == "completed"


def test_three_turn_stateless_history_is_ordered_and_not_duplicated(
    integration_db,
    tmp_path,
    monkeypatch,
):
    settings = _settings(tmp_path)
    _patch_fake_provider(monkeypatch)
    worker = _start_worker(integration_db, settings, tmp_path)
    try:
        user_id, conversation_id = _create_conversation(
            integration_db,
            title="Three turn continuity",
        )
        completed = []
        for index in range(1, 4):
            request = f"ROUND-{index}-USER"
            answer = f"ROUND-{index}-ASSISTANT"
            task_id, approval_id, _, assistant_id = _append_turn(
                integration_db,
                settings,
                user_id=user_id,
                conversation_id=conversation_id,
                content=request,
            )
            _approve_turn(
                integration_db,
                user_id=user_id,
                approval_id=approval_id,
            )
            _run_turn(
                worker,
                thread_id=f"thread-{index}",
                answer=answer,
            )
            completed.append((task_id, assistant_id, request, answer))

        current_request = "ROUND-4-CURRENT"
        current_task_id, current_approval_id, _, _ = _append_turn(
            integration_db,
            settings,
            user_id=user_id,
            conversation_id=conversation_id,
            content=current_request,
        )
        _approve_turn(
            integration_db,
            user_id=user_id,
            approval_id=current_approval_id,
        )
        supervisor = _run_turn(
            worker,
            thread_id="thread-4",
            answer="ROUND-4-ASSISTANT",
        )
    finally:
        _stop_worker(worker)

    prompt = supervisor.stdin.decode("utf-8")
    positions = []
    for _task_id, _assistant_id, request, answer in completed:
        assert prompt.count(request) == 1
        assert prompt.count(answer) == 1
        positions.extend(
            [
                prompt.index(f"User:\n{request}"),
                prompt.index(f"Assistant:\n{answer}"),
            ]
        )
    assert positions == sorted(positions)
    assert prompt.count(current_request) == 1
    assert prompt.endswith(current_request)
    with integration_db() as db:
        assert db.get(Task, current_task_id).description == current_request
        assert all(
            db.get(Task, task_id).status == "succeeded"
            for task_id, _assistant_id, _request, _answer in completed
        )


def test_failed_terminal_outcome_rounds_are_excluded_from_next_stdin(
    integration_db,
    tmp_path,
    monkeypatch,
):
    settings = _settings(tmp_path)
    _patch_fake_provider(monkeypatch)
    worker = _start_worker(integration_db, settings, tmp_path)
    try:
        user_id, conversation_id = _create_conversation(
            integration_db,
            title="Failed round filtering",
        )
        kept_request = "KEEP-SUCCESS-USER"
        kept_answer = "KEEP-SUCCESS-ASSISTANT"
        kept_task_id, kept_approval_id, _, _ = _append_turn(
            integration_db,
            settings,
            user_id=user_id,
            conversation_id=conversation_id,
            content=kept_request,
        )
        _approve_turn(
            integration_db,
            user_id=user_id,
            approval_id=kept_approval_id,
        )
        _run_turn(
            worker,
            thread_id="kept-thread",
            answer=kept_answer,
        )

        excluded_markers = []
        for marker, status in (
            ("EXCLUDE-FAILED-USER", "failed"),
            ("EXCLUDE-TIMEOUT-USER", "timed_out"),
            ("EXCLUDE-INTERRUPTED-USER", "interrupted"),
        ):
            task_id, approval_id, _, _ = _append_turn(
                integration_db,
                settings,
                user_id=user_id,
                conversation_id=conversation_id,
                content=marker,
            )
            _transition_turn_to(
                integration_db,
                user_id=user_id,
                task_id=task_id,
                approval_id=approval_id,
                status=status,
            )
            excluded_markers.append(marker)

        cancelled_task_id, cancelled_approval_id, _, _ = _append_turn(
            integration_db,
            settings,
            user_id=user_id,
            conversation_id=conversation_id,
            content="EXCLUDE-CANCELLED-USER",
        )
        with integration_db() as db:
            user = db.get(User, user_id)
            TaskService(db).cancel(user, cancelled_task_id)
        excluded_markers.append("EXCLUDE-CANCELLED-USER")

        rejected_task_id, rejected_approval_id, _, _ = _append_turn(
            integration_db,
            settings,
            user_id=user_id,
            conversation_id=conversation_id,
            content="EXCLUDE-REJECTED-USER",
        )
        with integration_db() as db:
            user = db.get(User, user_id)
            ApprovalService(db).decide(
                user,
                rejected_approval_id,
                approve=False,
                reason="rejected for integration test",
            )
        excluded_markers.append("EXCLUDE-REJECTED-USER")

        current_request = "CURRENT-AFTER-EXCLUDED-ROUNDS"
        current_task_id, current_approval_id, _, _ = _append_turn(
            integration_db,
            settings,
            user_id=user_id,
            conversation_id=conversation_id,
            content=current_request,
        )
        _approve_turn(
            integration_db,
            user_id=user_id,
            approval_id=current_approval_id,
        )
        supervisor = _run_turn(
            worker,
            thread_id="current-thread",
            answer="CURRENT-ANSWER",
        )
    finally:
        _stop_worker(worker)

    prompt = supervisor.stdin.decode("utf-8")
    assert kept_request in prompt
    assert kept_answer in prompt
    assert current_request in prompt
    assert prompt.count(current_request) == 1
    for marker in excluded_markers:
        assert marker not in prompt
    with integration_db() as db:
        assert db.get(Task, kept_task_id).status == "succeeded"
        assert db.get(Task, cancelled_task_id).status == "cancelled"
        assert db.get(Task, rejected_task_id).status == "cancelled"
        assert db.get(Task, current_task_id).description == current_request


def test_history_budget_bounds_final_stdin_and_keeps_latest_round(
    integration_db,
    tmp_path,
    monkeypatch,
):
    settings = _settings(
        tmp_path,
        history_max_chars=600,
        history_max_message_chars=300,
    )
    _patch_fake_provider(monkeypatch)
    worker = _start_worker(integration_db, settings, tmp_path)
    try:
        user_id, conversation_id = _create_conversation(
            integration_db,
            title="Budget integration",
        )
        turns = [
            (
                "OLD-USER-" + "A" * 400,
                "OLD-ANSWER-" + "B" * 400,
            ),
            (
                "NEW-USER-" + "C" * 400,
                "NEW-ANSWER-" + "D" * 400,
            ),
        ]
        for index, (request, answer) in enumerate(turns, start=1):
            _task_id, approval_id, _, _ = _append_turn(
                integration_db,
                settings,
                user_id=user_id,
                conversation_id=conversation_id,
                content=request,
            )
            _approve_turn(
                integration_db,
                user_id=user_id,
                approval_id=approval_id,
            )
            _run_turn(
                worker,
                thread_id=f"budget-thread-{index}",
                answer=answer,
            )

        current_request = "CURRENT-UNBOUNDED-" + "E" * 2000
        current_task_id, current_approval_id, _, _ = _append_turn(
            integration_db,
            settings,
            user_id=user_id,
            conversation_id=conversation_id,
            content=current_request,
        )
        _approve_turn(
            integration_db,
            user_id=user_id,
            approval_id=current_approval_id,
        )
        supervisor = _run_turn(
            worker,
            thread_id="budget-thread-current",
            answer="CURRENT-ANSWER",
        )
    finally:
        _stop_worker(worker)

    prompt = supervisor.stdin.decode("utf-8")
    history_text, delivered_request = prompt.split(
        CURRENT_REQUEST_SEPARATOR,
        1,
    )
    assert delivered_request == current_request
    assert len(history_text) <= 600
    assert HISTORY_TRUNCATION_MARKER in history_text
    assert "NEW-USER-" in history_text
    assert "NEW-ANSWER-" in history_text
    assert "OLD-USER-" not in history_text
    assert "OLD-ANSWER-" not in history_text
    assert prompt.count(current_request) == 1
    assert (
        len(prompt)
        <= 600 + len(CURRENT_REQUEST_SEPARATOR) + len(current_request)
    )
    with integration_db() as db:
        task = db.get(Task, current_task_id)
        assert task.description == current_request
        event = db.scalar(
            select(TaskEvent).where(
                TaskEvent.task_id == current_task_id,
                TaskEvent.event_type == "task.context",
            )
        )
        assert event is not None
        metadata = event.metadata_json
        assert metadata["history_char_count"] == len(history_text)
        assert metadata["truncated"] is True
        assert metadata["included_round_count"] == 1
        assert metadata["history_injected"] is True


def test_wecom_bound_two_turns_share_conversation_context_and_outbox(
    integration_db,
    tmp_path,
    monkeypatch,
):
    settings = _settings(tmp_path)
    _patch_fake_provider(monkeypatch)
    worker = _start_worker(integration_db, settings, tmp_path)
    try:
        user_id, conversation_id = _create_conversation(
            integration_db,
            title="WeCom context continuity",
        )
        wecom = _create_wecom_binding(
            integration_db,
            user_id=user_id,
            conversation_id=conversation_id,
        )
        interpreter = _UnexpectedInterpreter()
        runner = InboxRunner(
            integration_db,
            wecom["connector_id"],
            wecom["bot_id"],
            settings=settings,
            task_intent_interpreter=interpreter,
        )

        first_request = "请记住本次测试中的标识符 ALPHA-2026。"
        first_answer = "本次测试标识符是 ALPHA-2026。"
        first_inbound = _process_inbound(
            runner,
            _wecom_frame(
                wecom,
                message_id="m47-turn-1",
                content=first_request,
            ),
        )
        assert first_inbound.outcome == "completed"
        first_task_id, first_approval_id, first_user_id, first_assistant_id = (
            _linked_turn(
                integration_db,
                first_inbound.inbound_id,
            )
        )
        _approve_turn(
            integration_db,
            user_id=user_id,
            approval_id=first_approval_id,
        )
        _run_turn(
            worker,
            thread_id="wecom-turn-1",
            answer=first_answer,
        )
        with integration_db() as db:
            first_assistant = db.get(
                ConversationMessage,
                first_assistant_id,
            )
            first_task = db.get(Task, first_task_id)
            assert first_task.project_id is None
            assert first_task.status == "succeeded"
            assert first_task.description == first_request
            assert first_assistant.status == "completed"
            assert first_assistant.content == first_answer

        scan = ChannelTaskEventScanner(
            integration_db,
            wecom["connector_id"],
        ).scan_once()
        assert scan.created_count >= 1
        with integration_db() as db:
            result_outbox = db.scalar(
                select(ChannelOutboxMessage).where(
                    ChannelOutboxMessage.task_id == first_task_id,
                    ChannelOutboxMessage.message_kind == "task_succeeded",
                )
            )
            assert result_outbox is not None
            assert result_outbox.status == "pending"
            assert result_outbox.connector_id == wecom["connector_id"]
            assert result_outbox.identity_id == wecom["identity_id"]

        second_request = "刚才的测试标识符是什么？"
        second_inbound = _process_inbound(
            runner,
            _wecom_frame(
                wecom,
                message_id="m47-turn-2",
                content=second_request,
            ),
        )
        assert second_inbound.outcome == "completed"
        second_task_id, second_approval_id, second_user_id, second_assistant_id = (
            _linked_turn(
                integration_db,
                second_inbound.inbound_id,
            )
        )
        _approve_turn(
            integration_db,
            user_id=user_id,
            approval_id=second_approval_id,
        )
        second_supervisor = _run_turn(
            worker,
            thread_id="wecom-turn-2",
            answer="ALPHA-2026",
        )
    finally:
        _stop_worker(worker)

    prompt = second_supervisor.stdin.decode("utf-8")
    assert interpreter.calls == []
    assert prompt.startswith(HISTORY_HEADER)
    assert prompt.index(f"User:\n{first_request}") < prompt.index(
        f"Assistant:\n{first_answer}"
    )
    assert prompt.index(f"Assistant:\n{first_answer}") < prompt.index(
        f"[CURRENT REQUEST]\n{second_request}"
    )
    assert prompt.count(second_request) == 1
    assert prompt.endswith(second_request)
    with integration_db() as db:
        first_user = db.get(ConversationMessage, first_user_id)
        second_user = db.get(ConversationMessage, second_user_id)
        second_task = db.get(Task, second_task_id)
        second_assistant = db.get(
            ConversationMessage,
            second_assistant_id,
        )
        assert first_user.conversation_id == conversation_id
        assert second_user.conversation_id == conversation_id
        assert first_user.source_inbound_message_id == first_inbound.inbound_id
        assert second_user.source_inbound_message_id == second_inbound.inbound_id
        assert second_task.project_id is None
        assert second_task.session_id == first_task.session_id
        assert second_task.description == second_request
        assert second_assistant.status == "completed"
        assert second_assistant.content == "ALPHA-2026"


def test_wecom_bound_non_success_rounds_are_excluded_from_later_context(
    integration_db,
    tmp_path,
    monkeypatch,
):
    settings = _settings(tmp_path)
    _patch_fake_provider(monkeypatch)
    worker = _start_worker(integration_db, settings, tmp_path)
    try:
        user_id, conversation_id = _create_conversation(
            integration_db,
            title="WeCom failed round filtering",
        )
        wecom = _create_wecom_binding(
            integration_db,
            user_id=user_id,
            conversation_id=conversation_id,
        )
        runner = InboxRunner(
            integration_db,
            wecom["connector_id"],
            wecom["bot_id"],
            settings=settings,
            task_intent_interpreter=_UnexpectedInterpreter(),
        )

        kept_request = "KEEP-WECOM-SUCCESS"
        kept_answer = "KEEP-WECOM-ANSWER"
        kept_inbound = _process_inbound(
            runner,
            _wecom_frame(
                wecom,
                message_id="m47-kept",
                content=kept_request,
            ),
        )
        kept_task_id, kept_approval_id, _, _ = _linked_turn(
            integration_db,
            kept_inbound.inbound_id,
        )
        _approve_turn(
            integration_db,
            user_id=user_id,
            approval_id=kept_approval_id,
        )
        _run_turn(
            worker,
            thread_id="m47-kept-thread",
            answer=kept_answer,
        )

        cancelled_inbound = _process_inbound(
            runner,
            _wecom_frame(
                wecom,
                message_id="m47-cancelled",
                content="EXCLUDE-WECOM-CANCELLED",
            ),
        )
        cancelled_task_id, _, _, _ = _linked_turn(
            integration_db,
            cancelled_inbound.inbound_id,
        )
        with integration_db() as db:
            user = db.get(User, user_id)
            TaskService(db).cancel(user, cancelled_task_id)

        rejected_inbound = _process_inbound(
            runner,
            _wecom_frame(
                wecom,
                message_id="m47-rejected",
                content="EXCLUDE-WECOM-REJECTED",
            ),
        )
        _, rejected_approval_id, _, _ = _linked_turn(
            integration_db,
            rejected_inbound.inbound_id,
        )
        with integration_db() as db:
            user = db.get(User, user_id)
            ApprovalService(db).decide(
                user,
                rejected_approval_id,
                approve=False,
                reason="rejected for WeCom routing test",
            )

        failed_inbound = _process_inbound(
            runner,
            _wecom_frame(
                wecom,
                message_id="m47-failed",
                content="EXCLUDE-WECOM-FAILED",
            ),
        )
        failed_task_id, failed_approval_id, _, _ = _linked_turn(
            integration_db,
            failed_inbound.inbound_id,
        )
        _approve_turn(
            integration_db,
            user_id=user_id,
            approval_id=failed_approval_id,
        )
        with integration_db() as db:
            machine = TaskStateMachine(db)
            machine.transition(
                failed_task_id,
                "running",
                "task.started",
            )
            machine.transition(
                failed_task_id,
                "failed",
                "task.failed",
                content="forced failure",
                error_message="forced failure",
            )

        current_request = "WECOM-CURRENT-AFTER-EXCLUSIONS"
        current_inbound = _process_inbound(
            runner,
            _wecom_frame(
                wecom,
                message_id="m47-current",
                content=current_request,
            ),
        )
        current_task_id, current_approval_id, _, current_assistant_id = (
            _linked_turn(
                integration_db,
                current_inbound.inbound_id,
            )
        )
        _approve_turn(
            integration_db,
            user_id=user_id,
            approval_id=current_approval_id,
        )
        supervisor = _run_turn(
            worker,
            thread_id="m47-current-thread",
            answer="CURRENT-ANSWER",
        )
    finally:
        _stop_worker(worker)

    prompt = supervisor.stdin.decode("utf-8")
    assert kept_request in prompt
    assert kept_answer in prompt
    assert current_request in prompt
    assert prompt.count(current_request) == 1
    for excluded in (
        "EXCLUDE-WECOM-CANCELLED",
        "EXCLUDE-WECOM-REJECTED",
        "EXCLUDE-WECOM-FAILED",
    ):
        assert excluded not in prompt
    with integration_db() as db:
        assert db.get(Task, kept_task_id).status == "succeeded"
        assert db.get(Task, current_task_id).description == current_request
        assert db.get(
            ConversationMessage,
            current_assistant_id,
        ).status == "completed"


def test_switching_conversation_keeps_background_task_and_original_outbox(
    integration_db,
    tmp_path,
    monkeypatch,
):
    settings = _settings(tmp_path)
    _patch_fake_provider(monkeypatch)
    worker = _start_worker(integration_db, settings, tmp_path)
    pool = ThreadPoolExecutor(max_workers=1)
    try:
        user_id, first_conversation_id = _create_conversation(
            integration_db,
            title="后台任务聊天",
        )
        wecom = _create_wecom_binding(
            integration_db,
            user_id=user_id,
            conversation_id=first_conversation_id,
        )
        runner = InboxRunner(
            integration_db,
            wecom["connector_id"],
            wecom["bot_id"],
            settings=settings,
            task_intent_interpreter=_UnexpectedInterpreter(),
        )
        inbound = _process_inbound(
            runner,
            _wecom_frame(
                wecom,
                message_id="m47-background-task",
                content="Run a background task",
            ),
        )
        task_id, approval_id, _user_message_id, assistant_id = _linked_turn(
            integration_db,
            inbound.inbound_id,
        )
        _approve_turn(
            integration_db,
            user_id=user_id,
            approval_id=approval_id,
        )
        supervisor = _BlockingWorkerSupervisor(
            _jsonl("m47-background-thread", "BACKGROUND-OK")
        )
        worker.process_supervisor = supervisor
        future = pool.submit(worker.run_once)
        try:
            assert supervisor.started.wait(timeout=10)
            with integration_db() as db:
                assert db.get(Task, task_id).status == "running"
            switch_inbound = _process_inbound(
                runner,
                _wecom_frame(
                    wecom,
                    message_id="m47-switch-command",
                    content="/new 切换后的聊天",
                )
            )
            assert switch_inbound.result_code == "conversation_created"
            with integration_db() as db:
                assert db.get(Task, task_id).status == "running"
                first_conversation = db.get(
                    Conversation,
                    first_conversation_id,
                )
                assert first_conversation.status == "active"
                active_binding = db.scalar(
                    select(ConversationChannelBinding).where(
                        ConversationChannelBinding.connector_id
                        == wecom["connector_id"],
                        ConversationChannelBinding.identity_id
                        == wecom["identity_id"],
                        ConversationChannelBinding.status == "active",
                    )
                )
                switched_conversation_id = active_binding.conversation_id
                assert switched_conversation_id != first_conversation_id
        finally:
            supervisor.release.set()
        assert future.result(timeout=15) is True

        with integration_db() as db:
            task = db.get(Task, task_id)
            assistant = db.get(ConversationMessage, assistant_id)
            assert task.status == "succeeded"
            assert task.final_answer == "BACKGROUND-OK"
            assert assistant.status == "completed"
            assert assistant.content == "BACKGROUND-OK"

        ChannelTaskEventScanner(
            integration_db,
            wecom["connector_id"],
        ).scan_once()
        with integration_db() as db:
            result_outbox = db.scalar(
                select(ChannelOutboxMessage).where(
                    ChannelOutboxMessage.task_id == task_id,
                    ChannelOutboxMessage.message_kind == "task_succeeded",
                )
            )
            assert result_outbox is not None
            assert result_outbox.identity_id == wecom["identity_id"]
            second_conversation = db.get(
                Conversation,
                switched_conversation_id,
            )
            assert second_conversation.title == "切换后的聊天"
            assert db.scalar(
                select(ChannelTaskLink).where(
                    ChannelTaskLink.task_id == task_id
                )
            ).identity_id == wecom["identity_id"]
    finally:
        pool.shutdown(wait=True)
        _stop_worker(worker)


def test_archive_restore_preserves_workspace_session_and_messages(
    integration_db,
    tmp_path,
):
    settings = _settings(tmp_path)
    user_id, conversation_id = _create_conversation(
        integration_db,
        title="可恢复聊天",
    )
    wecom = _create_wecom_binding(
        integration_db,
        user_id=user_id,
        conversation_id=conversation_id,
    )
    runner = InboxRunner(
        integration_db,
        wecom["connector_id"],
        wecom["bot_id"],
        settings=settings,
        task_intent_interpreter=_UnexpectedInterpreter(),
    )
    inbound = _process_inbound(
        runner,
        _wecom_frame(
            wecom,
            message_id="m47a-archive-restore",
            content="这段历史需要保留",
        ),
    )
    assert inbound.outcome == "completed"
    task_id, _approval_id, user_message_id, assistant_message_id = (
        _linked_turn(integration_db, inbound.inbound_id)
    )
    with integration_db() as db:
        task = db.get(Task, task_id)
        session_id = task.session_id
        session = db.get(SessionRecord, session_id)
        workspace_root = session.workspace_root
        user = db.get(User, user_id)
        TaskService(db).cancel(user, task_id)
        archived = ConversationManagementService(db).execute(
            user,
            connector_id=wecom["connector_id"],
            identity_id=wecom["identity_id"],
            intent=ConversationManagementIntent(action="archive"),
        )
    assert archived.result_code == "conversation_archived"
    assert workspace_root is not None

    with integration_db() as db:
        user = db.get(User, user_id)
        restored = ConversationManagementService(db).execute(
            user,
            connector_id=wecom["connector_id"],
            identity_id=wecom["identity_id"],
            intent=ConversationManagementIntent(
                action="restore",
                selector="可恢复聊天",
            ),
        )
        restored_conversation = db.get(
            Conversation,
            restored.conversation_id,
        )
        restored_session = db.get(SessionRecord, session_id)
        user_message = db.get(ConversationMessage, user_message_id)
        assistant_message = db.get(
            ConversationMessage,
            assistant_message_id,
        )
        assert restored.result_code == "conversation_restored"
        assert restored.conversation_id == conversation_id
        assert restored_conversation.status == "active"
        assert restored_session.conversation_id == conversation_id
        assert restored_session.workspace_root == workspace_root
        assert user_message.content == "这段历史需要保留"
        assert assistant_message.status == "cancelled"
