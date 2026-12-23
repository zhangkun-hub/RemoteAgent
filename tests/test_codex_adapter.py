import json
import os
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, event, select
from sqlalchemy.orm import sessionmaker

from backend.adapters.base import AdapterResult, TaskCancelled, TaskInput, TaskTimedOut
from backend.adapters.codex_adapter import CodexAdapter
from backend.adapters.codex_cli import CodexCliError, CodexCliPaths
from backend.services.conversation_workspace_service import (
    ConversationWorkspaceService,
)
from backend.services.task_state_machine import TaskStateMachine, append_event
from backend.settings import Settings
from backend.storage.models import (
    Base,
    Conversation,
    Project,
    SessionRecord,
    Task,
    TaskEvent,
    User,
)
from backend.storage.models.agent_session import AgentSession
from backend.storage.models.base import utc_now


@pytest.fixture
def db_factory(tmp_path):
    engine = create_engine(
        f"sqlite:///{(tmp_path / 'adapter.sqlite3').as_posix()}",
        connect_args={"check_same_thread": False},
    )

    @event.listens_for(engine, "connect")
    def configure_sqlite(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("PRAGMA busy_timeout=5000")

    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, expire_on_commit=False, autoflush=False)
    yield factory
    engine.dispose()


def seed_codex_task(factory, root, *, agent_type="codex", timeout=None, description="hello"):
    with factory() as db:
        user = User(username=f"u-{uuid4().hex}", display_name="Codex test", status="active")
        project = Project(
            owner=user,
            name=f"p-{uuid4().hex[:8]}",
            root_path=str(root),
            project_type="managed",
            status="active",
        )
        remote_session = SessionRecord(user=user, project=project, status="active", title="t")
        task = Task(
            user=user,
            project=project,
            session=remote_session,
            agent_type=agent_type,
            task_type="codex",
            description=description,
            priority=5,
            timeout_seconds=timeout,
            status="running",
            queued_at=utc_now(),
            policy_decision_required=False,
        )
        db.add_all([user, project, remote_session, task])
        db.commit()
        return task.id, user.id, remote_session.id, project.id


def seed_projectless_codex_task(
    factory,
    conversation_id,
    workspace_root,
    *,
    description="hello in workspace",
):
    with factory() as db:
        user = User(
            username=f"u-{uuid4().hex}",
            display_name="Projectless Codex test",
            status="active",
        )
        db.add(user)
        db.flush()
        conversation = Conversation(
            id=conversation_id,
            user_id=user.id,
            title="Projectless Codex",
        )
        db.add(conversation)
        db.flush()
        remote_session = SessionRecord(
            user_id=user.id,
            project_id=None,
            conversation_id=conversation_id,
            workspace_root=str(workspace_root),
            status="active",
            title="projectless",
        )
        db.add(remote_session)
        db.flush()
        task = Task(
            user_id=user.id,
            project_id=None,
            session_id=remote_session.id,
            agent_type="codex",
            task_type="codex",
            description=description,
            priority=5,
            timeout_seconds=30,
            status="running",
            queued_at=utc_now(),
            policy_decision_required=False,
        )
        db.add(task)
        db.commit()
        return (
            task.id,
            user.id,
            remote_session.id,
            conversation_id,
        )


def make_cli_paths(tmp_path, version="0.148.0"):
    tmp_path.mkdir(parents=True, exist_ok=True)
    node = tmp_path / "node.exe"
    node.write_text("fake")
    codex_dir = tmp_path / "node_modules" / "@openai" / "codex"
    (codex_dir / "bin").mkdir(parents=True)
    codex = codex_dir / "bin" / "codex.js"
    codex.write_text("// fake")
    (codex_dir / "package.json").write_text(json.dumps({"version": version}))
    home = tmp_path / "CODEX_HOME"
    return CodexCliPaths(str(node), str(codex), str(home), "0.148.0")


class FakeSupervisor:
    def __init__(self, stdout=b"", stderr=b"", exit_code=0, state="succeeded", blocking=False):
        self.stdout = stdout
        self.stderr = stderr
        self.exit_code = exit_code
        self.state = state
        self.argv = None
        self.cwd = None
        self.env = None
        self.stdin = bytearray()
        self.closed = False
        self.terminated = False
        self._stdout_seq = 0
        self._stderr_seq = 0
        self.blocking = blocking

    def start(self, command, *, cwd=None, env=None, stdio=False):
        self.argv = list(command)
        self.cwd = cwd
        self.env = env
        return SimpleNamespace(process_id=123, process_started_at="2026-01-01T00:00:00+00:00")

    def write_stdin(self, data):
        self.stdin.extend(data)
        return {"accepted": True, "pending": 0}

    def flush_stdin(self, timeout=None):
        return {
            "flushed": True,
            "written_bytes": len(self.stdin),
            "pending_bytes": 0,
            "closed": self.closed,
            "error": None,
        }

    def close_stdin(self):
        self.closed = True

    def read_output(self, stream, *, after_seq=0, max_bytes=65536):
        if self.blocking:
            return stream, 0, b"", False
        payload = self.stdout if stream == "stdout" else self.stderr
        attr = "_stdout_seq" if stream == "stdout" else "_stderr_seq"
        seq = getattr(self, attr)
        if seq >= len(payload):
            return stream, seq, b"", True
        chunk = payload[seq : seq + max_bytes]
        setattr(self, attr, seq + len(chunk))
        return stream, seq + len(chunk), chunk, seq + len(chunk) >= len(payload)

    def wait(self, managed, *, timeout_seconds=None, cancellation_requested=None, poll_interval=0.1):
        return SimpleNamespace(state=self.state, exit_code=self.exit_code)

    def terminate(self, managed, *, exit_code=1):
        self.terminated = True
        return 1


def jsonl(thread_id="thread-abc"):
    return (
        f'{{"type":"thread.started","thread_id":"{thread_id}"}}\n'
        '{"type":"turn.started"}\n'
        '{"type":"item.completed","item":{"type":"agent_message","text":"hello world"}}\n'
        '{"type":"turn.completed","usage":{"input_tokens":5}}\n'
    ).encode("utf-8")


def test_new_session_succeeds_and_persists_thread_id(db_factory, tmp_path):
    root = tmp_path / "proj"
    root.mkdir()
    task_id, user_id, session_id, project_id = seed_codex_task(db_factory, root)
    adapter = CodexAdapter(db_factory, Settings(codex_output_poll_interval=0.01), cli_paths=make_cli_paths(tmp_path / "cli"), project_root=tmp_path)
    supervisor = FakeSupervisor(stdout=jsonl())
    events = []
    result = adapter.execute(
        TaskInput(task_id, project_id, "codex", "hello", 30),
        emit=lambda t, c, m: events.append((t, c, m)),
        cancellation_requested=lambda: False,
        process_supervisor=supervisor,
    )
    assert result.succeeded is True
    assert "resume" not in supervisor.argv
    assert "--json" in supervisor.argv
    with db_factory() as db:
        agent = db.scalar(
            select(AgentSession).where(
                AgentSession.session_id == session_id,
                AgentSession.agent_type == "codex",
            )
        )
        assert agent is not None and agent.native_session_id == "thread-abc"
    assert any(kind == "agent.output" for kind, _c, _m in events)


def test_projectless_task_uses_validated_session_workspace_as_cwd(
    db_factory,
    tmp_path,
):
    workspace_root = tmp_path / "workspaces"
    conversation_id = uuid4()
    settings = Settings(
        codex_output_poll_interval=0.01,
        conversation_workspace_root=str(workspace_root),
    )
    workspace = ConversationWorkspaceService(settings).ensure_workspace(
        conversation_id
    )
    task_id, _user_id, session_id, _conversation_id = (
        seed_projectless_codex_task(
            db_factory,
            conversation_id,
            workspace,
        )
    )
    adapter = CodexAdapter(
        db_factory,
        settings,
        cli_paths=make_cli_paths(tmp_path / "cli-projectless"),
        project_root=tmp_path,
    )
    class ProtectedStartSupervisor(FakeSupervisor):
        def start(self, command, *, cwd=None, env=None, stdio=False):
            self.removal_blocked = False
            try:
                os.rmdir(cwd)
            except OSError:
                self.removal_blocked = True
            return super().start(
                command,
                cwd=cwd,
                env=env,
                stdio=stdio,
            )

    supervisor = ProtectedStartSupervisor(stdout=jsonl())

    result = adapter.execute(
        TaskInput(
            task_id,
            None,
            "codex",
            "inspect workspace",
            30,
            str(tmp_path / "untrusted-task-input-cwd"),
        ),
        emit=lambda _t, _c, _m: None,
        cancellation_requested=lambda: False,
        process_supervisor=supervisor,
    )

    assert result.succeeded is True
    assert supervisor.cwd == str(workspace)
    assert supervisor.removal_blocked is True
    cwd_index = supervisor.argv.index("-C")
    assert supervisor.argv[cwd_index + 1] == str(workspace)
    assert "--skip-git-repo-check" not in supervisor.argv
    with db_factory() as db:
        task = db.get(Task, task_id)
        assert task.project_id is None
        agent = db.scalar(
            select(AgentSession).where(
                AgentSession.session_id == session_id,
                AgentSession.agent_type == "codex",
            )
        )
        assert agent is not None
        assert agent.working_directory == str(workspace)
    renamed = workspace.with_name("renamed-after-codex-start")
    workspace.rename(renamed)
    assert renamed.is_dir()


def test_project_task_keeps_using_project_root_as_cwd(
    db_factory,
    tmp_path,
):
    project_root = tmp_path / "project-root"
    project_root.mkdir()
    task_id, _user_id, _session_id, project_id = seed_codex_task(
        db_factory,
        project_root,
    )
    adapter = CodexAdapter(
        db_factory,
        Settings(codex_output_poll_interval=0.01),
        cli_paths=make_cli_paths(tmp_path / "cli-project"),
        project_root=tmp_path,
    )
    supervisor = FakeSupervisor(stdout=jsonl())

    result = adapter.execute(
        TaskInput(task_id, project_id, "codex", "hello", 30),
        emit=lambda _t, _c, _m: None,
        cancellation_requested=lambda: False,
        process_supervisor=supervisor,
    )

    assert result.succeeded is True
    assert supervisor.cwd == str(project_root.resolve())


def test_codex_adapter_redacts_exact_provider_secret_from_all_outputs(
    db_factory, tmp_path, monkeypatch
):
    from backend.adapters import codex_adapter as adapter_module

    secret = "sk-test-remoteagent-123456789"
    root = tmp_path / "proj"
    root.mkdir()
    task_id, _user_id, _session_id, project_id = seed_codex_task(
        db_factory, root
    )
    monkeypatch.setattr(
        adapter_module,
        "build_provider_env",
        lambda _settings, _spec: {"DEEPSEEK_API_KEY": secret},
    )
    stdout = make_items_stdout(
        [agent_message(f"credential {secret}")]
    )
    stderr = f"DEEPSEEK_API_KEY={secret}\n".encode("utf-8")
    adapter = CodexAdapter(
        db_factory,
        Settings(
            codex_provider="deepseek",
            codex_output_poll_interval=0.01,
        ),
        cli_paths=make_cli_paths(tmp_path / "cli"),
        project_root=tmp_path,
    )
    supervisor = FakeSupervisor(
        stdout=stdout,
        stderr=stderr,
        exit_code=0,
        state="succeeded",
    )
    events = []

    def capture(kind, content, metadata):
        events.append((kind, content, metadata))
        with db_factory() as db:
            task = db.get(Task, task_id)
            append_event(db, task, kind, content, metadata)
            db.commit()

    result = adapter.execute(
        TaskInput(task_id, project_id, "codex", "hello", 30),
        emit=capture,
        cancellation_requested=lambda: False,
        process_supervisor=supervisor,
    )
    assert result.succeeded is True
    assert result.final_answer == "credential [REDACTED]"
    assert result.summary == "credential [REDACTED]"
    assert secret not in str(events)
    assert any(
        kind == "task.log"
        and content == "DEEPSEEK_API_KEY=[REDACTED]\n"
        for kind, content, _metadata in events
    )
    assert any(
        kind == "agent.output"
        and content == "credential [REDACTED]"
        for kind, content, _metadata in events
    )
    with db_factory() as db:
        persisted = list(
            db.scalars(
                select(TaskEvent)
                .where(TaskEvent.task_id == task_id)
                .order_by(TaskEvent.sequence)
            )
        )
    assert persisted
    assert secret not in str(
        [(event.content, event.metadata_json) for event in persisted]
    )
    assert any(
        event.event_type == "task.log"
        and event.content == "DEEPSEEK_API_KEY=[REDACTED]\n"
        for event in persisted
    )

    with db_factory() as db:
        TaskStateMachine(db).transition(
            task_id,
            "succeeded",
            "task.succeeded",
            content=result.summary,
            result_summary=result.summary,
            error_message=result.error_message,
        )
        db.commit()
        task = db.get(Task, task_id)
        assert secret not in (task.result_summary or "")
        assert secret not in (task.error_message or "")
        assert task.result_summary == "credential [REDACTED]"


def test_codex_adapter_redacts_secret_from_start_failure(
    db_factory, tmp_path, monkeypatch
):
    from backend.adapters import codex_adapter as adapter_module

    secret = "sk-test-remoteagent-start-failure"
    root = tmp_path / "proj"
    root.mkdir()
    task_id, _user_id, _session_id, project_id = seed_codex_task(
        db_factory, root
    )
    monkeypatch.setattr(
        adapter_module,
        "build_provider_env",
        lambda _settings, _spec: {"DEEPSEEK_API_KEY": secret},
    )

    class FailingStartSupervisor(FakeSupervisor):
        def start(self, command, *, cwd=None, env=None, stdio=False):
            raise RuntimeError(f"startup failed with {secret}")

    adapter = CodexAdapter(
        db_factory,
        Settings(
            codex_provider="deepseek",
            codex_output_poll_interval=0.01,
        ),
        cli_paths=make_cli_paths(tmp_path / "cli"),
        project_root=tmp_path,
    )
    with pytest.raises(CodexCliError) as error:
        adapter.execute(
            TaskInput(task_id, project_id, "codex", "hello", 30),
            emit=lambda _kind, _content, _metadata: None,
            cancellation_requested=lambda: False,
            process_supervisor=FailingStartSupervisor(),
        )
    assert secret not in str(error.value)
    assert "[REDACTED]" in str(error.value)


def test_existing_native_session_is_resumed(db_factory, tmp_path):
    root = tmp_path / "proj"
    root.mkdir()
    task_id, user_id, session_id, project_id = seed_codex_task(db_factory, root)
    with db_factory() as db:
        db.add(
            AgentSession(
                session_id=session_id,
                agent_type="codex",
                native_session_id="existing-thread",
                working_directory=str(root.resolve()),
                status="active",
            )
        )
        db.commit()
    adapter = CodexAdapter(db_factory, Settings(codex_output_poll_interval=0.01), cli_paths=make_cli_paths(tmp_path / "cli"), project_root=tmp_path)
    supervisor = FakeSupervisor(stdout=jsonl("existing-thread"))
    result = adapter.execute(
        TaskInput(task_id, project_id, "codex", "hello", 30),
        emit=lambda t, c, m: None,
        cancellation_requested=lambda: False,
        process_supervisor=supervisor,
    )
    assert result.succeeded is True
    assert "resume" in supervisor.argv
    assert "existing-thread" in supervisor.argv


def test_turn_failed_maps_to_failure(db_factory, tmp_path):
    root = tmp_path / "proj"
    root.mkdir()
    task_id, _u, _s, project_id = seed_codex_task(db_factory, root)
    adapter = CodexAdapter(db_factory, Settings(codex_output_poll_interval=0.01), cli_paths=make_cli_paths(tmp_path / "cli"), project_root=tmp_path)
    stdout = b'{"type":"thread.started","thread_id":"t"}\n{"type":"turn.failed"}\n'
    supervisor = FakeSupervisor(stdout=stdout, exit_code=1, state="failed")
    result = adapter.execute(
        TaskInput(task_id, project_id, "codex", "hello", 30),
        emit=lambda t, c, m: None,
        cancellation_requested=lambda: False,
        process_supervisor=supervisor,
    )
    assert result.succeeded is False


def test_missing_turn_completed_is_not_success(db_factory, tmp_path):
    root = tmp_path / "proj"
    root.mkdir()
    task_id, _u, _s, project_id = seed_codex_task(db_factory, root)
    adapter = CodexAdapter(db_factory, Settings(codex_output_poll_interval=0.01), cli_paths=make_cli_paths(tmp_path / "cli"), project_root=tmp_path)
    stdout = b'{"type":"thread.started","thread_id":"t"}\n{"type":"turn.started"}\n'
    supervisor = FakeSupervisor(stdout=stdout, exit_code=0, state="succeeded")
    result = adapter.execute(
        TaskInput(task_id, project_id, "codex", "hello", 30),
        emit=lambda t, c, m: None,
        cancellation_requested=lambda: False,
        process_supervisor=supervisor,
    )
    assert result.succeeded is False


def test_agent_type_mismatch_is_rejected(db_factory, tmp_path):
    root = tmp_path / "proj"
    root.mkdir()
    task_id, _u, _s, project_id = seed_codex_task(db_factory, root, agent_type="claude_code")
    adapter = CodexAdapter(db_factory, Settings(), cli_paths=make_cli_paths(tmp_path / "cli"), project_root=tmp_path)
    with pytest.raises(CodexCliError, match="agent_type"):
        adapter.execute(
            TaskInput(task_id, project_id, "claude_code", "hello", 30),
            emit=lambda t, c, m: None,
            cancellation_requested=lambda: False,
            process_supervisor=FakeSupervisor(),
        )


def test_cancellation_terminates_and_raises(db_factory, tmp_path):
    root = tmp_path / "proj"
    root.mkdir()
    task_id, _u, _s, project_id = seed_codex_task(db_factory, root)
    adapter = CodexAdapter(db_factory, Settings(codex_output_poll_interval=0.01), cli_paths=make_cli_paths(tmp_path / "cli"), project_root=tmp_path)
    supervisor = FakeSupervisor()
    with pytest.raises(TaskCancelled):
        adapter.execute(
            TaskInput(task_id, project_id, "codex", "hello", 30),
            emit=lambda t, c, m: None,
            cancellation_requested=lambda: True,
            process_supervisor=supervisor,
        )
    assert supervisor.terminated is True


def test_timeout_terminates_and_raises(db_factory, tmp_path):
    root = tmp_path / "proj"
    root.mkdir()
    task_id, _u, _s, project_id = seed_codex_task(db_factory, root, timeout=1)
    adapter = CodexAdapter(db_factory, Settings(codex_output_poll_interval=0.01), cli_paths=make_cli_paths(tmp_path / "cli"), project_root=tmp_path)
    supervisor = FakeSupervisor(blocking=True)
    with pytest.raises(TaskTimedOut):
        adapter.execute(
            TaskInput(task_id, project_id, "codex", "hello", 1),
            emit=lambda t, c, m: None,
            cancellation_requested=lambda: False,
            process_supervisor=supervisor,
        )
    assert supervisor.terminated is True


class DrainBlockSupervisor:
    """stdout reaches EOF after turn.completed; stderr never reaches EOF."""

    def __init__(self):
        self.argv = None
        self.stdin = bytearray()
        self.closed = False
        self.terminated = False
        self.stdout = (
            b'{"type":"thread.started","thread_id":"t-drain"}\n'
            b'{"type":"turn.started"}\n'
            b'{"type":"turn.completed","usage":{}}\n'
        )

    def start(self, command, *, cwd=None, env=None, stdio=False):
        self.argv = list(command)
        self.cwd = cwd
        self.env = env
        return SimpleNamespace(process_id=1, process_started_at="2026-01-01T00:00:00+00:00")

    def write_stdin(self, data):
        self.stdin.extend(data)
        return {"accepted": True, "pending": 0}

    def flush_stdin(self, timeout=None):
        return {
            "flushed": True,
            "written_bytes": len(self.stdin),
            "pending_bytes": 0,
            "closed": self.closed,
            "error": None,
        }

    def close_stdin(self):
        self.closed = True

    def read_output(self, stream, *, after_seq=0, max_bytes=65536):
        if stream == "stdout":
            if after_seq >= len(self.stdout):
                return "stdout", after_seq, b"", True
            return "stdout", len(self.stdout), self.stdout, True
        return "stderr", after_seq, b"", False

    def wait(self, managed, *, timeout_seconds=None, cancellation_requested=None, poll_interval=0.1):
        return SimpleNamespace(state="succeeded", exit_code=0)

    def terminate(self, managed, *, exit_code=1):
        self.terminated = True
        return 1


def test_eof_drain_timeout_terminates_after_turn_completed(db_factory, tmp_path):
    root = tmp_path / "proj"
    root.mkdir()
    task_id, _u, _s, project_id = seed_codex_task(db_factory, root, timeout=30)
    adapter = CodexAdapter(
        db_factory,
        Settings(codex_output_poll_interval=0.01, codex_output_eof_timeout=0.2),
        cli_paths=make_cli_paths(tmp_path / "cli"),
        project_root=tmp_path,
    )
    supervisor = DrainBlockSupervisor()
    with pytest.raises(TaskTimedOut, match="drain"):
        adapter.execute(
            TaskInput(task_id, project_id, "codex", "hello", 30),
            emit=lambda t, c, m: None,
            cancellation_requested=lambda: False,
            process_supervisor=supervisor,
        )
    assert supervisor.terminated is True


def make_items_stdout(items):
    events = [{"type": "thread.started", "thread_id": "t-final"}]
    events.extend(items)
    events.append({"type": "turn.completed", "usage": {}})
    return ("\n".join(json.dumps(event) for event in events) + "\n").encode("utf-8")


def agent_message(text):
    return {"type": "item.completed", "item": {"type": "agent_message", "text": text}}


def run_adapter_with_stdout(db_factory, tmp_path, stdout):
    root = tmp_path / "proj"
    root.mkdir()
    task_id, _u, _s, project_id = seed_codex_task(db_factory, root)
    adapter = CodexAdapter(
        db_factory,
        Settings(codex_output_poll_interval=0.01),
        cli_paths=make_cli_paths(tmp_path / "cli"),
        project_root=tmp_path,
    )
    supervisor = FakeSupervisor(stdout=stdout)
    return adapter.execute(
        TaskInput(task_id, project_id, "codex", "hello", 30),
        emit=lambda t, c, m: None,
        cancellation_requested=lambda: False,
        process_supervisor=supervisor,
    )


def test_adapter_result_defaults_are_compatible():
    result = AdapterResult(True, "summary")
    assert result.final_answer is None
    assert result.final_answer_truncated is False


def test_codex_adapter_extracts_final_answer(db_factory, tmp_path):
    result = run_adapter_with_stdout(
        db_factory,
        tmp_path,
        make_items_stdout([agent_message("Probe ID: RA-2026-001")]),
    )
    assert result.final_answer == "Probe ID: RA-2026-001"
    assert result.final_answer_truncated is False


def test_final_answer_not_limited_by_summary_truncation(db_factory, tmp_path):
    long_text = "A" * 5000
    result = run_adapter_with_stdout(db_factory, tmp_path, make_items_stdout([agent_message(long_text)]))
    assert result.final_answer == long_text
    assert result.final_answer_truncated is False
    assert len(result.summary) <= 2000


def test_final_answer_truncation_flag(db_factory, tmp_path, monkeypatch):
    from backend.adapters import codex_adapter as adapter_module

    monkeypatch.setattr(adapter_module, "FINAL_ANSWER_CHAR_LIMIT", 10)
    result = run_adapter_with_stdout(
        db_factory, tmp_path, make_items_stdout([agent_message("X" * 50)])
    )
    assert result.final_answer == "X" * 10
    assert result.final_answer_truncated is True


def test_final_answer_none_without_agent_message(db_factory, tmp_path):
    result = run_adapter_with_stdout(
        db_factory,
        tmp_path,
        make_items_stdout([{"type": "turn.started"}]),
    )
    assert result.final_answer is None


def test_last_agent_message_wins_without_concat(db_factory, tmp_path):
    result = run_adapter_with_stdout(
        db_factory,
        tmp_path,
        make_items_stdout([agent_message("first message"), agent_message("final message")]),
    )
    assert result.final_answer == "final message"


def test_tool_output_is_not_final_answer(db_factory, tmp_path):
    result = run_adapter_with_stdout(
        db_factory,
        tmp_path,
        make_items_stdout(
            [
                {"type": "item.completed", "item": {"type": "command_execution", "text": "cmd output"}},
                agent_message("real answer"),
            ]
        ),
    )
    assert result.final_answer == "real answer"
