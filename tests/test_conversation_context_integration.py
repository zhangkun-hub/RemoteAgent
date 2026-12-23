import json
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, event, select
from sqlalchemy.orm import sessionmaker

from backend.adapters import codex_adapter as codex_adapter_module
from backend.adapters.codex_adapter import CodexAdapter
from backend.adapters.codex_cli import CodexCliPaths
from backend.services.approval_service import ApprovalService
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
    Base,
    ConversationMessage,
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
