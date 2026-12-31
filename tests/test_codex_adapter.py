import json
import os
import threading
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, event, func, null, select, update
from sqlalchemy.orm import sessionmaker

from backend.adapters.base import AdapterResult, TaskCancelled, TaskInput, TaskTimedOut
from backend.adapters.codex_adapter import CodexAdapter
from backend.adapters.codex_cli import CodexCliError, CodexCliPaths
from backend.services.conversation_workspace_service import (
    ConversationWorkspaceService,
)
from backend.services.conversation_context_builder import (
    ConversationContextBuilder,
    HISTORY_FOOTER,
    HISTORY_HEADER,
)
from backend.services.task_state_machine import TaskStateMachine, append_event
from backend.settings import Settings
from backend.storage.models import (
    Base,
    Conversation,
    ConversationMessage,
    Project,
    SessionRecord,
    Task,
    TaskEvent,
    User,
)
from backend.storage.models.agent_session import AgentSession
from backend.storage.models.base import utc_now

_UNSET = object()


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


def seed_conversation_messages(
    factory,
    *,
    task_id,
    user_id,
    session_id,
    conversation_id,
    current_request,
    prior_rounds=(),
):
    created = {"prior_tasks": [], "messages": []}
    with factory() as db:
        current_task = db.get(Task, task_id)
        current_task.description = current_request
        last_sequence = db.scalar(
            select(func.max(ConversationMessage.sequence)).where(
                ConversationMessage.conversation_id == conversation_id
            )
        ) or 0
        for user_content, assistant_content in prior_rounds:
            task = Task(
                user_id=user_id,
                project_id=current_task.project_id,
                session_id=session_id,
                agent_type="codex",
                task_type="agent_task",
                description=user_content,
                status="succeeded",
                priority=5,
                timeout_seconds=30,
                final_answer=assistant_content,
                final_answer_truncated=False,
                policy_decision_required=False,
            )
            db.add(task)
            db.flush()
            user_message = ConversationMessage(
                conversation_id=conversation_id,
                sequence=last_sequence + 1,
                role="user",
                content=user_content,
                status="completed",
                task_id=task.id,
            )
            assistant_message = ConversationMessage(
                conversation_id=conversation_id,
                sequence=last_sequence + 2,
                role="assistant",
                content=assistant_content,
                status="completed",
                task_id=task.id,
            )
            db.add_all([user_message, assistant_message])
            db.flush()
            created["prior_tasks"].append(task.id)
            created["messages"].extend(
                [user_message, assistant_message]
            )
            last_sequence += 2
        current_user_message = ConversationMessage(
            conversation_id=conversation_id,
            sequence=last_sequence + 1,
            role="user",
            content=current_request,
            status="completed",
            task_id=task_id,
        )
        current_assistant_message = ConversationMessage(
            conversation_id=conversation_id,
            sequence=last_sequence + 2,
            role="assistant",
            content="",
            status="pending",
            task_id=task_id,
        )
        db.add_all([current_user_message, current_assistant_message])
        db.commit()
        created["current_user_sequence"] = current_user_message.sequence
        created["message_sequences"] = [
            item.sequence for item in created["messages"]
        ]
    return created


def seed_agent_session(
    factory,
    *,
    session_id,
    working_directory,
    native_session_id,
    provider=None,
    metadata_json=_UNSET,
    status="active",
):
    metadata = (
        ({"provider": provider} if provider is not None else None)
        if metadata_json is _UNSET
        else metadata_json
    )
    with factory() as db:
        record = AgentSession(
            session_id=session_id,
            agent_type="codex",
            native_session_id=native_session_id,
            working_directory=working_directory,
            status=status,
            metadata_json=metadata,
        )
        db.add(record)
        db.commit()
        return record.id


def patch_fake_deepseek_env(monkeypatch):
    from backend.adapters import codex_adapter as adapter_module

    monkeypatch.setattr(
        adapter_module,
        "build_provider_env",
        lambda _settings, _spec: {
            "DEEPSEEK_API_KEY": "sk-test-context-only"
        },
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
    agent_session_id = seed_agent_session(
        db_factory,
        session_id=session_id,
        working_directory=str(root.resolve()),
        native_session_id="existing-thread",
    )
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
    with db_factory() as db:
        agent_session = db.get(AgentSession, agent_session_id)
        assert agent_session.metadata_json == {"provider": "openai"}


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


def test_mcp_failure_metadata_is_safe_and_does_not_change_read_only_success(
    db_factory,
    tmp_path,
):
    root = tmp_path / "proj"
    root.mkdir()
    task_id, _user_id, _session_id, project_id = seed_codex_task(
        db_factory, root
    )
    adapter = CodexAdapter(
        db_factory,
        Settings(codex_output_poll_interval=0.01),
        cli_paths=make_cli_paths(tmp_path / "cli"),
        project_root=tmp_path,
    )
    stdout = make_items_stdout(
        [
            {
                "type": "item.completed",
                "item": {
                    "type": "mcp_tool_call",
                    "server": "remoteagent_file_ops",
                    "tool": "execute_approved_file_operations",
                    "status": "failed",
                    "error": None,
                    "result": {
                        "content": [
                            {
                                "type": "text",
                                "text": "raw-sensitive-tool-output",
                            }
                        ]
                    },
                },
            },
            agent_message("The tool failed."),
        ]
    )
    events = []
    result = adapter.execute(
        TaskInput(task_id, project_id, "codex", "hello", 30),
        emit=lambda event_type, content, metadata: events.append(
            (event_type, content, metadata)
        ),
        cancellation_requested=lambda: False,
        process_supervisor=FakeSupervisor(stdout=stdout),
    )
    assert result.succeeded is True
    mcp_event = next(
        item
        for item in events
        if item[0] == "agent.output"
        and item[2].get("item_type") == "mcp_tool_call"
    )
    assert mcp_event[1] is None
    assert mcp_event[2]["mcp_server"] == "remoteagent_file_ops"
    assert (
        mcp_event[2]["mcp_tool"]
        == "execute_approved_file_operations"
    )
    assert mcp_event[2]["mcp_item_status"] == "failed"
    assert mcp_event[2]["mcp_is_error"] is True
    assert mcp_event[2]["mcp_error_category"] == "mcp_tool_failed"
    assert "raw-sensitive-tool-output" not in json.dumps(mcp_event[2])


def test_stateless_first_turn_sends_current_request_only_without_resume(
    db_factory,
    tmp_path,
    monkeypatch,
):
    conversation_id = uuid4()
    workspace_root = tmp_path / "workspaces"
    settings = Settings(
        codex_provider="deepseek",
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
            description="CURRENT ONLY",
        )
    )
    seed_conversation_messages(
        db_factory,
        task_id=task_id,
        user_id=_user_id,
        session_id=session_id,
        conversation_id=conversation_id,
        current_request="CURRENT ONLY",
    )
    patch_fake_deepseek_env(monkeypatch)
    adapter = CodexAdapter(
        db_factory,
        settings,
        cli_paths=make_cli_paths(tmp_path / "cli-stateless-first"),
        project_root=tmp_path,
    )
    supervisor = FakeSupervisor(stdout=jsonl("deepseek-thread-1"))
    events = []

    result = adapter.execute(
        TaskInput(
            task_id,
            None,
            "agent_task",
            "CURRENT ONLY",
            30,
            str(workspace),
        ),
        emit=lambda kind, content, metadata: events.append(
            (kind, content, metadata)
        ),
        cancellation_requested=lambda: False,
        process_supervisor=supervisor,
    )

    assert result.succeeded is True
    assert supervisor.stdin.decode("utf-8") == "CURRENT ONLY"
    assert "resume" not in supervisor.argv
    assert supervisor.cwd == str(workspace)
    context_event = next(
        metadata
        for kind, _content, metadata in events
        if kind == "task.context"
    )
    assert context_event["provider"] == "deepseek"
    assert context_event["provider_mode"] == "stateless"
    assert context_event["history_loaded"] is True
    assert context_event["history_injected"] is False
    assert context_event["has_history"] is False
    assert context_event["context_injected"] is False
    assert context_event["included_round_count"] == 0
    with db_factory() as db:
        agent = db.scalar(
            select(AgentSession).where(
                AgentSession.session_id == session_id,
                AgentSession.agent_type == "codex",
            )
        )
        assert agent.native_session_id == "deepseek-thread-1"
        assert agent.metadata_json == {"provider": "deepseek"}


def test_stateless_second_turn_injects_ordered_history_and_audits_metadata(
    db_factory,
    tmp_path,
    monkeypatch,
):
    conversation_id = uuid4()
    workspace_root = tmp_path / "workspaces"
    settings = Settings(
        codex_provider="deepseek",
        codex_output_poll_interval=0.01,
        conversation_workspace_root=str(workspace_root),
    )
    workspace = ConversationWorkspaceService(settings).ensure_workspace(
        conversation_id
    )
    task_id, user_id, session_id, _conversation_id = (
        seed_projectless_codex_task(
            db_factory,
            conversation_id,
            workspace,
            description="placeholder",
        )
    )
    current_request = "CURRENT REQUEST ONLY " + "Z" * 300
    history = seed_conversation_messages(
        db_factory,
        task_id=task_id,
        user_id=user_id,
        session_id=session_id,
        conversation_id=conversation_id,
        current_request=current_request,
        prior_rounds=[
            ("FIRST USER", "FIRST ANSWER"),
            ("SECOND USER", "SECOND ANSWER"),
        ],
    )
    patch_fake_deepseek_env(monkeypatch)
    adapter = CodexAdapter(
        db_factory,
        settings,
        cli_paths=make_cli_paths(tmp_path / "cli-stateless-second"),
        project_root=tmp_path,
    )
    supervisor = FakeSupervisor(stdout=jsonl("deepseek-thread-2"))

    def emit(event_type, content, metadata):
        with db_factory() as event_db:
            task = event_db.get(Task, task_id)
            append_event(
                event_db,
                task,
                event_type,
                content,
                metadata,
            )
            event_db.commit()

    result = adapter.execute(
        TaskInput(
            task_id,
            None,
            "agent_task",
            current_request,
            30,
            str(workspace),
        ),
        emit=emit,
        cancellation_requested=lambda: False,
        process_supervisor=supervisor,
    )

    prompt = supervisor.stdin.decode("utf-8")
    assert result.succeeded is True
    assert "resume" not in supervisor.argv
    assert prompt.startswith(HISTORY_HEADER)
    assert HISTORY_FOOTER in prompt
    assert prompt.index("User:\nFIRST USER") < prompt.index(
        "Assistant:\nFIRST ANSWER"
    )
    assert prompt.index("FIRST ANSWER") < prompt.index(
        "User:\nSECOND USER"
    )
    assert prompt.index("SECOND ANSWER") < prompt.index(
        "[CURRENT REQUEST]"
    )
    assert prompt.count(current_request) == 1
    assert prompt.endswith(current_request)
    assert history["message_sequences"] == [1, 2, 3, 4]
    assert history["current_user_sequence"] == 5
    with db_factory() as db:
        event = db.scalar(
            select(TaskEvent).where(
                TaskEvent.task_id == task_id,
                TaskEvent.event_type == "task.context",
            )
        )
        assert event is not None
        assert event.content is None
        metadata = event.metadata_json
        assert metadata == {
            "provider": "deepseek",
            "provider_mode": "stateless",
            "history_loaded": True,
            "history_injected": True,
            "context_injected": True,
            "has_history": True,
            "included_round_count": 2,
            "included_message_count": 4,
            "first_sequence": 1,
            "last_sequence": 4,
            "history_char_count": metadata["history_char_count"],
            "truncated": False,
            "conversation_id": str(conversation_id),
        }
        assert metadata["history_char_count"] > 0
        serialized = json.dumps(metadata, ensure_ascii=False)
        for forbidden in (
            "FIRST USER",
            "FIRST ANSWER",
            "SECOND USER",
            "SECOND ANSWER",
            current_request,
            "sk-test-context-only",
        ):
            assert forbidden not in serialized
        assert db.get(Task, task_id).description == current_request


def test_stateless_ignores_old_native_id_and_preserves_it(
    db_factory,
    tmp_path,
    monkeypatch,
):
    conversation_id = uuid4()
    workspace_root = tmp_path / "workspaces"
    settings = Settings(
        codex_provider="deepseek",
        codex_output_poll_interval=0.01,
        conversation_workspace_root=str(workspace_root),
    )
    workspace = ConversationWorkspaceService(settings).ensure_workspace(
        conversation_id
    )
    task_id, user_id, session_id, _conversation_id = (
        seed_projectless_codex_task(
            db_factory,
            conversation_id,
            workspace,
            description="CURRENT REQUEST",
        )
    )
    seed_conversation_messages(
        db_factory,
        task_id=task_id,
        user_id=user_id,
        session_id=session_id,
        conversation_id=conversation_id,
        current_request="CURRENT REQUEST",
    )
    agent_session_id = seed_agent_session(
        db_factory,
        session_id=session_id,
        working_directory=str(workspace),
        native_session_id="old-native-session",
        provider="deepseek",
    )
    patch_fake_deepseek_env(monkeypatch)
    adapter = CodexAdapter(
        db_factory,
        settings,
        cli_paths=make_cli_paths(tmp_path / "cli-stateless-old"),
        project_root=tmp_path,
    )
    supervisor = FakeSupervisor(stdout=jsonl("new-native-session"))

    result = adapter.execute(
        TaskInput(
            task_id,
            None,
            "agent_task",
            "CURRENT REQUEST",
            30,
            str(workspace),
        ),
        emit=lambda *_args: None,
        cancellation_requested=lambda: False,
        process_supervisor=supervisor,
    )

    assert result.succeeded is True
    assert "resume" not in supervisor.argv
    assert "old-native-session" not in supervisor.argv
    with db_factory() as db:
        agent = db.get(AgentSession, agent_session_id)
        assert agent.native_session_id == "old-native-session"
        assert agent.metadata_json == {"provider": "deepseek"}


def test_stateless_legacy_project_task_keeps_description_only(
    db_factory,
    tmp_path,
    monkeypatch,
):
    project_root = tmp_path / "legacy-project"
    project_root.mkdir()
    task_id, _user_id, _session_id, _project_id = seed_codex_task(
        db_factory,
        project_root,
        description="LEGACY CURRENT REQUEST",
    )
    settings = Settings(
        codex_provider="deepseek",
        codex_output_poll_interval=0.01,
        conversation_workspace_root=str(tmp_path / "workspaces"),
    )
    patch_fake_deepseek_env(monkeypatch)
    adapter = CodexAdapter(
        db_factory,
        settings,
        cli_paths=make_cli_paths(tmp_path / "cli-stateless-legacy"),
        project_root=tmp_path,
    )
    supervisor = FakeSupervisor(stdout=jsonl("legacy-ds-thread"))
    events = []

    result = adapter.execute(
        TaskInput(
            task_id,
            _project_id,
            "agent_task",
            "LEGACY CURRENT REQUEST",
            30,
        ),
        emit=lambda kind, content, metadata: events.append(
            (kind, content, metadata)
        ),
        cancellation_requested=lambda: False,
        process_supervisor=supervisor,
    )

    assert result.succeeded is True
    assert supervisor.stdin.decode("utf-8") == "LEGACY CURRENT REQUEST"
    assert "resume" not in supervisor.argv
    audit = next(
        metadata
        for kind, _content, metadata in events
        if kind == "task.context"
    )
    assert audit["has_history"] is False
    assert audit["history_loaded"] is True
    assert audit["history_injected"] is False
    assert audit["context_injected"] is False
    assert "conversation_id" not in audit


def test_stateful_provider_resumes_without_context_builder_or_history(
    db_factory,
    tmp_path,
    monkeypatch,
):
    conversation_id = uuid4()
    workspace_root = tmp_path / "workspaces"
    settings = Settings(
        codex_provider="openai",
        codex_output_poll_interval=0.01,
        conversation_workspace_root=str(workspace_root),
    )
    workspace = ConversationWorkspaceService(settings).ensure_workspace(
        conversation_id
    )
    task_id, user_id, session_id, _conversation_id = (
        seed_projectless_codex_task(
            db_factory,
            conversation_id,
            workspace,
            description="STATEFUL CURRENT",
        )
    )
    seed_conversation_messages(
        db_factory,
        task_id=task_id,
        user_id=user_id,
        session_id=session_id,
        conversation_id=conversation_id,
        current_request="STATEFUL CURRENT",
        prior_rounds=[("STATEFUL OLD USER", "STATEFUL OLD ANSWER")],
    )
    agent_session_id = seed_agent_session(
        db_factory,
        session_id=session_id,
        working_directory=str(workspace),
        native_session_id="stateful-native-thread",
        provider="openai",
    )

    def unexpected_builder(*_args, **_kwargs):
        raise AssertionError(
            "stateful provider must not call ConversationContextBuilder"
        )

    monkeypatch.setattr(
        ConversationContextBuilder,
        "build_for_task",
        unexpected_builder,
    )
    adapter = CodexAdapter(
        db_factory,
        settings,
        cli_paths=make_cli_paths(tmp_path / "cli-stateful"),
        project_root=tmp_path,
    )
    supervisor = FakeSupervisor(stdout=jsonl("unused-new-thread"))
    events = []

    result = adapter.execute(
        TaskInput(
            task_id,
            None,
            "agent_task",
            "STATEFUL CURRENT",
            30,
            str(workspace),
        ),
        emit=lambda kind, content, metadata: events.append(
            (kind, content, metadata)
        ),
        cancellation_requested=lambda: False,
        process_supervisor=supervisor,
    )

    assert result.succeeded is True
    assert "resume" in supervisor.argv
    resume_index = supervisor.argv.index("resume")
    assert supervisor.argv[resume_index + 1] == "stateful-native-thread"
    assert supervisor.stdin.decode("utf-8") == "STATEFUL CURRENT"
    assert HISTORY_HEADER not in supervisor.stdin.decode("utf-8")
    audit = next(
        metadata
        for kind, _content, metadata in events
        if kind == "task.context"
    )
    assert audit["provider"] == "openai"
    assert audit["provider_mode"] == "stateful"
    assert audit["history_loaded"] is False
    assert audit["history_injected"] is False
    assert audit["context_injected"] is False
    assert audit["has_history"] is None
    assert audit["included_round_count"] == 0
    with db_factory() as db:
        agent = db.get(AgentSession, agent_session_id)
        assert agent.native_session_id == "stateful-native-thread"
        assert agent.metadata_json == {"provider": "openai"}


def test_agent_session_provider_mismatch_is_fail_closed(
    db_factory,
    tmp_path,
):
    conversation_id = uuid4()
    workspace_root = tmp_path / "workspaces"
    provider_settings = Settings(
        codex_provider="deepseek",
        conversation_workspace_root=str(workspace_root),
    )
    workspace = ConversationWorkspaceService(
        provider_settings
    ).ensure_workspace(conversation_id)
    task_id, _user_id, session_id, _conversation_id = (
        seed_projectless_codex_task(
            db_factory,
            conversation_id,
            workspace,
            description="provider mismatch",
        )
    )
    agent_session_id = seed_agent_session(
        db_factory,
        session_id=session_id,
        working_directory=str(workspace),
        native_session_id="deepseek-old-thread",
        provider="deepseek",
    )
    adapter = CodexAdapter(
        db_factory,
        Settings(
            codex_provider="openai",
            codex_output_poll_interval=0.01,
            conversation_workspace_root=str(workspace_root),
        ),
        cli_paths=make_cli_paths(tmp_path / "cli-provider-mismatch"),
        project_root=tmp_path,
    )
    supervisor = FakeSupervisor(stdout=jsonl("must-not-start"))

    with pytest.raises(CodexCliError) as error:
        adapter.execute(
            TaskInput(
                task_id,
                None,
                "agent_task",
                "provider mismatch",
                30,
                str(workspace),
            ),
            emit=lambda *_args: None,
            cancellation_requested=lambda: False,
            process_supervisor=supervisor,
        )

    assert "different provider" in str(error.value)
    assert supervisor.argv is None
    renamed = workspace.with_name(f"{workspace.name}-mismatch-released")
    workspace.rename(renamed)
    assert renamed.is_dir()
    with db_factory() as db:
        agent = db.get(AgentSession, agent_session_id)
        assert agent.native_session_id == "deepseek-old-thread"
        assert agent.metadata_json == {"provider": "deepseek"}


@pytest.mark.parametrize(
    ("storage_kind", "seed_metadata", "expected_metadata"),
    [
        ("sql_null", {}, {"provider": "openai"}),
        ("json_null", None, {"provider": "openai"}),
        ("empty_object", {}, {"provider": "openai"}),
        (
            "other_fields",
            {"trace": "keep", "nested": {"value": 1}},
            {
                "trace": "keep",
                "nested": {"value": 1},
                "provider": "openai",
            },
        ),
    ],
)
def test_agent_session_provider_claim_handles_legacy_metadata_shapes(
    db_factory,
    tmp_path,
    storage_kind,
    seed_metadata,
    expected_metadata,
):
    root = tmp_path / "proj"
    root.mkdir()
    task_id, _user_id, session_id, _project_id = seed_codex_task(
        db_factory,
        root,
    )
    agent_session_id = seed_agent_session(
        db_factory,
        session_id=session_id,
        working_directory=str(root.resolve()),
        native_session_id="legacy-native-thread",
        metadata_json=seed_metadata,
    )
    if storage_kind == "sql_null":
        with db_factory() as db:
            db.execute(
                update(AgentSession)
                .where(AgentSession.id == agent_session_id)
                .values(metadata_json=null())
            )
            db.commit()

    with db_factory() as db:
        agent = db.scalar(
            select(AgentSession).where(
                AgentSession.id == agent_session_id
            )
        )
        claimed = CodexAdapter._claim_agent_session_provider(
            db,
            agent_session_id=agent.id,
            observed_metadata=agent.metadata_json,
            observed_updated_at=agent.updated_at,
            provider_name="openai",
        )

    assert claimed == expected_metadata
    with db_factory() as db:
        agent = db.get(AgentSession, agent_session_id)
        assert agent.metadata_json == expected_metadata
        assert agent.native_session_id == "legacy-native-thread"


def test_legacy_agent_session_provider_claim_allows_only_one_provider(
    db_factory,
    tmp_path,
    monkeypatch,
):
    root = tmp_path / "proj"
    root.mkdir()
    task_id, _user_id, session_id, _project_id = seed_codex_task(
        db_factory,
        root,
    )
    agent_session_id = seed_agent_session(
        db_factory,
        session_id=session_id,
        working_directory=str(root.resolve()),
        native_session_id="legacy-native-thread",
    )
    barrier = threading.Barrier(2)
    original_claim = CodexAdapter._claim_agent_session_provider

    def synchronized_claim(db, **kwargs):
        barrier.wait(timeout=10)
        return original_claim(db, **kwargs)

    monkeypatch.setattr(
        CodexAdapter,
        "_claim_agent_session_provider",
        staticmethod(synchronized_claim),
    )

    def prepare(provider):
        adapter = CodexAdapter(
            db_factory,
            Settings(codex_provider=provider),
            project_root=tmp_path,
        )
        try:
            prepared = adapter._prepare_agent_session(
                task_id,
                provider_name=provider,
            )
        except CodexCliError as exc:
            return provider, False, None, str(exc)
        lease = prepared[-1]
        try:
            return provider, True, prepared[1], None
        finally:
            if lease is not None:
                lease.close()

    with ThreadPoolExecutor(max_workers=2) as pool:
        outcomes = list(pool.map(prepare, ["openai", "deepseek"]))

    successes = [outcome for outcome in outcomes if outcome[1]]
    failures = [outcome for outcome in outcomes if not outcome[1]]
    assert len(successes) == 1
    assert len(failures) == 1
    winner = successes[0]
    loser = failures[0]
    assert winner[2] == "legacy-native-thread"
    assert (
        "different provider" in loser[3]
        or "conflict" in loser[3]
        or "retry" in loser[3]
    )
    with db_factory() as db:
        agent = db.get(AgentSession, agent_session_id)
        assert agent.metadata_json == {"provider": winner[0]}
        assert agent.native_session_id == "legacy-native-thread"


def test_legacy_agent_session_same_provider_claim_is_idempotent(
    db_factory,
    tmp_path,
    monkeypatch,
):
    root = tmp_path / "proj"
    root.mkdir()
    task_id, _user_id, session_id, _project_id = seed_codex_task(
        db_factory,
        root,
    )
    agent_session_id = seed_agent_session(
        db_factory,
        session_id=session_id,
        working_directory=str(root.resolve()),
        native_session_id="legacy-native-thread",
    )
    barrier = threading.Barrier(2)
    original_claim = CodexAdapter._claim_agent_session_provider

    def synchronized_claim(db, **kwargs):
        barrier.wait(timeout=10)
        return original_claim(db, **kwargs)

    monkeypatch.setattr(
        CodexAdapter,
        "_claim_agent_session_provider",
        staticmethod(synchronized_claim),
    )

    def prepare(_index):
        adapter = CodexAdapter(
            db_factory,
            Settings(codex_provider="deepseek"),
            project_root=tmp_path,
        )
        prepared = adapter._prepare_agent_session(
            task_id,
            provider_name="deepseek",
        )
        lease = prepared[-1]
        try:
            return prepared[1]
        finally:
            if lease is not None:
                lease.close()

    with ThreadPoolExecutor(max_workers=2) as pool:
        natives = list(pool.map(prepare, range(2)))

    assert natives == [
        "legacy-native-thread",
        "legacy-native-thread",
    ]
    with db_factory() as db:
        agent = db.get(AgentSession, agent_session_id)
        assert agent.metadata_json == {"provider": "deepseek"}
        assert agent.native_session_id == "legacy-native-thread"


@pytest.mark.parametrize(
    ("latest_status", "expected_native"),
    [
        ("active", "updated-native-thread"),
        ("ended", None),
    ],
)
def test_legacy_agent_session_claim_refreshes_latest_lifecycle_state(
    db_factory,
    tmp_path,
    monkeypatch,
    latest_status,
    expected_native,
):
    root = tmp_path / "proj"
    root.mkdir()
    task_id, _user_id, session_id, _project_id = seed_codex_task(
        db_factory,
        root,
    )
    agent_session_id = seed_agent_session(
        db_factory,
        session_id=session_id,
        working_directory=str(root.resolve()),
        native_session_id="legacy-native-thread",
    )
    entered = threading.Event()
    release = threading.Event()
    original_claim = CodexAdapter._claim_agent_session_provider

    def delayed_claim(db, **kwargs):
        entered.set()
        if not release.wait(timeout=10):
            raise AssertionError("timed out waiting for lifecycle update")
        return original_claim(db, **kwargs)

    monkeypatch.setattr(
        CodexAdapter,
        "_claim_agent_session_provider",
        staticmethod(delayed_claim),
    )
    adapter = CodexAdapter(
        db_factory,
        Settings(codex_provider="deepseek"),
        project_root=tmp_path,
    )

    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(
            adapter._prepare_agent_session,
            task_id,
            provider_name="deepseek",
        )
        try:
            assert entered.wait(timeout=10)
            with db_factory() as winner_db:
                winner = winner_db.get(
                    AgentSession,
                    agent_session_id,
                )
                assert original_claim(
                    winner_db,
                    agent_session_id=winner.id,
                    observed_metadata=winner.metadata_json,
                    observed_updated_at=winner.updated_at,
                    provider_name="deepseek",
                ) == {"provider": "deepseek"}
            with db_factory() as lifecycle_db:
                lifecycle = lifecycle_db.get(
                    AgentSession,
                    agent_session_id,
                )
                lifecycle.native_session_id = "updated-native-thread"
                lifecycle.status = latest_status
                lifecycle_db.commit()
        finally:
            release.set()
        prepared = future.result(timeout=10)

    assert prepared[1] == expected_native
    assert prepared[-1] is None
    with db_factory() as db:
        agent = db.get(AgentSession, agent_session_id)
        assert agent.metadata_json == {"provider": "deepseek"}
        assert agent.native_session_id == "updated-native-thread"
        assert agent.status == latest_status


def test_task_context_emit_failure_fails_closed_and_releases_workspace_lease(
    db_factory,
    tmp_path,
):
    conversation_id = uuid4()
    workspace_root = tmp_path / "workspaces"
    settings = Settings(
        codex_provider="openai",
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
            description="context audit failure",
        )
    )
    seed_agent_session(
        db_factory,
        session_id=session_id,
        working_directory=str(workspace),
        native_session_id=None,
        provider="openai",
    )
    adapter = CodexAdapter(
        db_factory,
        settings,
        cli_paths=make_cli_paths(tmp_path / "cli-context-emit-failure"),
        project_root=tmp_path,
    )
    supervisor = FakeSupervisor(stdout=jsonl("must-not-start"))
    emitted = []
    audit_error = RuntimeError("task.context write failed")

    def emit(event_type, _content, _metadata):
        emitted.append(event_type)
        if event_type == "task.context":
            raise audit_error

    with pytest.raises(RuntimeError) as caught:
        adapter.execute(
            TaskInput(
                task_id,
                None,
                "agent_task",
                "context audit failure",
                30,
                str(workspace),
            ),
            emit=emit,
            cancellation_requested=lambda: False,
            process_supervisor=supervisor,
        )

    assert caught.value is audit_error
    assert emitted == ["task.context"]
    assert supervisor.argv is None
    assert not supervisor.stdin
    renamed = workspace.with_name(f"{workspace.name}-emit-released")
    workspace.rename(renamed)
    assert renamed.is_dir()


@pytest.mark.parametrize("outcome", ["failure", "timeout", "cancel"])
def test_stateless_non_success_then_retry_does_not_resume_native_id(
    db_factory,
    tmp_path,
    monkeypatch,
    outcome,
):
    conversation_id = uuid4()
    workspace_root = tmp_path / "workspaces"
    settings = Settings(
        codex_provider="deepseek",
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
            description="outcome request",
        )
    )
    seed_conversation_messages(
        db_factory,
        task_id=task_id,
        user_id=_user_id,
        session_id=session_id,
        conversation_id=conversation_id,
        current_request="outcome request",
    )
    patch_fake_deepseek_env(monkeypatch)

    class ThreadStartedBlockingSupervisor(FakeSupervisor):
        def __init__(self):
            super().__init__(blocking=True)
            self._pending = (
                b'{"type":"thread.started",'
                b'"thread_id":"first-thread"}\n'
            )
            self.thread_started_delivered = False

        def read_output(
            self,
            stream,
            *,
            after_seq=0,
            max_bytes=65536,
        ):
            if stream == "stdout" and not self.thread_started_delivered:
                self.thread_started_delivered = True
                return (
                    "stdout",
                    len(self._pending),
                    self._pending,
                    False,
                )
            return stream, after_seq, b"", False

    if outcome == "failure":
        supervisor = FakeSupervisor(
            stdout=(
                b'{"type":"thread.started","thread_id":"first-thread"}\n'
                b'{"type":"turn.failed"}\n'
            )
        )
    else:
        supervisor = ThreadStartedBlockingSupervisor()
    adapter = CodexAdapter(
        db_factory,
        settings,
        cli_paths=make_cli_paths(
            tmp_path / f"cli-stateless-{outcome}"
        ),
        project_root=tmp_path,
    )

    try:
        result = adapter.execute(
            TaskInput(
                task_id,
                None,
                "agent_task",
                "outcome request",
                0.5 if outcome == "timeout" else 30,
                str(workspace),
            ),
            emit=lambda *_args: None,
            cancellation_requested=lambda: (
                outcome == "cancel"
                and getattr(
                    supervisor,
                    "thread_started_delivered",
                    False,
                )
            ),
            process_supervisor=supervisor,
        )
    except TaskTimedOut:
        assert outcome == "timeout"
    except TaskCancelled:
        assert outcome == "cancel"
    else:
        assert outcome == "failure"
        assert result.succeeded is False

    assert "resume" not in supervisor.argv
    with db_factory() as db:
        agent = db.scalar(
            select(AgentSession).where(
                AgentSession.session_id == session_id,
                AgentSession.agent_type == "codex",
            )
        )
        assert agent.native_session_id == "first-thread"
        assert agent.metadata_json == {"provider": "deepseek"}

    retry_supervisor = FakeSupervisor(stdout=jsonl("second-thread"))
    retry_result = adapter.execute(
        TaskInput(
            task_id,
            None,
            "agent_task",
            "outcome request",
            30,
            str(workspace),
        ),
        emit=lambda *_args: None,
        cancellation_requested=lambda: False,
        process_supervisor=retry_supervisor,
    )

    assert retry_result.succeeded is True
    assert "resume" not in retry_supervisor.argv
    assert "first-thread" not in retry_supervisor.argv
    assert (
        retry_supervisor.stdin.decode("utf-8")
        == "outcome request"
    )
    with db_factory() as db:
        agent = db.scalar(
            select(AgentSession).where(
                AgentSession.session_id == session_id,
                AgentSession.agent_type == "codex",
            )
        )
        assert agent.native_session_id == "first-thread"
        assert agent.metadata_json == {"provider": "deepseek"}
