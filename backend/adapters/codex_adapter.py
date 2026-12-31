"""Codex CLI adapter implementing the shared AgentAdapter contract."""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any
from uuid import UUID

from sqlalchemy import JSON, select, update
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import selectinload, sessionmaker

from backend.adapters.base import AdapterResult, TaskCancelled, TaskInput, TaskTimedOut
from backend.adapters.codex_cli import (
    SAFE_SANDBOX_MODES,
    CodexCliError,
    CodexCliPaths,
    ControlledExecutionContext,
    assert_no_forbidden_arguments,
    build_argv,
    build_env,
)
from backend.adapters.codex_provider import build_provider_env, resolve_provider
from backend.adapters.codex_jsonl import (
    CodexEvent,
    CodexJsonlError,
    CodexJsonlParser,
    extract_item_text,
    extract_item_type,
    extract_mcp_tool_observation,
    extract_thread_id,
    extract_usage,
)
from backend.process.ipc import (
    OutputOverflowError,
    StdinBackpressure,
    SupervisorClient,
)
from backend.security.redaction import (
    redact_metadata,
    redact_text,
    secret_values_from_env,
)
from backend.services.session_service import SessionService
from backend.services.conversation_context_builder import (
    ConversationContext,
    ConversationContextBuilder,
)
from backend.services.conversation_workspace_service import (
    ConversationWorkspaceService,
)
from backend.services.errors import DomainError
from backend.services.workspace_directory_guard import (
    DirectoryGuardError,
    WorkspaceDirectoryLease,
)
from backend.settings import Settings
from backend.storage.models import AgentSession, Task, User
from backend.storage.models.base import utc_now

logger = logging.getLogger(__name__)

# Upper bound (in Unicode characters) for the in-memory final answer handed to a
# validator.  Longer answers are truncated and flagged, never silently dropped.
FINAL_ANSWER_CHAR_LIMIT = 100_000
_CURRENT_REQUEST_SEPARATOR = "\n\n[CURRENT REQUEST]\n"


class CodexAdapter:
    """Run a RemoteAgent task through the pinned, Supervisor-managed Codex CLI."""

    def __init__(
        self,
        session_factory: sessionmaker,
        settings: Settings,
        *,
        cli_paths: CodexCliPaths | None = None,
        sandbox: str | None = None,
        project_root: Path | None = None,
    ):
        self.session_factory = session_factory
        self.settings = settings
        self.cli_paths = cli_paths
        self.sandbox = sandbox or settings.codex_sandbox
        self.project_root = project_root

    def execute(
        self,
        task: TaskInput,
        *,
        emit: Callable[[str, str | None, dict | None], None],
        cancellation_requested: Callable[[], bool],
        process_supervisor,
    ) -> AdapterResult:
        if self.sandbox not in SAFE_SANDBOX_MODES:
            raise CodexCliError(f"Refusing unsafe Codex sandbox mode: {self.sandbox!r}")
        execution_sandbox = task.sandbox_mode or self.sandbox
        if execution_sandbox not in SAFE_SANDBOX_MODES:
            raise CodexCliError(
                f"Refusing unsafe task sandbox mode: {execution_sandbox!r}"
            )
        if (
            execution_sandbox == "workspace-write"
            and self.sandbox != "workspace-write"
        ):
            raise CodexCliError(
                "CodexAdapter is not configured for workspace-write"
            )
        if (
            execution_sandbox == "workspace-write"
            and not isinstance(process_supervisor, SupervisorClient)
        ):
            raise CodexCliError(
                "workspace-write requires the controlled Process Supervisor"
            )
        spec = resolve_provider(self.settings)
        paths = self.cli_paths or CodexCliPaths(
            node_exe=spec.node_exe,
            js_entry=spec.js_entry,
            codex_home=spec.home,
            expected_version=spec.expected_version,
            config_template=spec.config_template,
        )
        paths.validate(self.project_root)
        paths.verify_version()

        workspace_lease = None
        conversation_context: ConversationContext | None = None
        try:
            (
                working_directory,
                native_session_id,
                agent_session_id,
                session_id,
                user_id,
                workspace_lease,
            ) = self._prepare_agent_session(
                task.id,
                provider_name=spec.name,
            )
            resume_id = native_session_id
            execution_input = task.description
            if spec.stateless_responses:
                resume_id = None
                conversation_context = self._load_conversation_context(
                    task.id
                )
                execution_input = self._execution_input(
                    task.description,
                    conversation_context,
                )
            provider_env = build_provider_env(self.settings, spec)
            redaction_secrets = secret_values_from_env(provider_env)
            runtime_env = dict(provider_env)
            controlled_context: ControlledExecutionContext | None = None
            if task.controlled_file_operations:
                if not isinstance(
                    process_supervisor,
                    SupervisorClient,
                ):
                    raise CodexCliError(
                        "Controlled file operations require Supervisor"
                    )
                execution_id = getattr(
                    process_supervisor,
                    "execution_id",
                    None,
                )
                job_id = getattr(process_supervisor, "job_id", None)
                bound_task_id = getattr(
                    process_supervisor,
                    "task_id",
                    None,
                )
                if (
                    execution_id is None
                    or job_id is None
                    or bound_task_id != str(task.id)
                ):
                    raise CodexCliError(
                        "Controlled file operation execution context missing"
                    )
                try:
                    controlled_context = ControlledExecutionContext(
                        execution_id=UUID(str(execution_id)),
                        job_id=UUID(str(job_id)),
                        task_id=UUID(str(task.id)),
                        database_url=self.settings.database_url,
                        supervisor_pipe_name=(
                            self.settings.supervisor_pipe_name
                        ),
                    )
                except (CodexCliError, TypeError, ValueError):
                    raise CodexCliError(
                        "Controlled file operation execution context is invalid"
                    ) from None
                runtime_env.update(controlled_context.environment())
            argv = build_argv(
                paths,
                cwd=working_directory,
                sandbox=execution_sandbox,
                resume_id=resume_id,
                model=spec.model,
                skip_git_repo_check=self.settings.codex_skip_git_repo_check,
                controlled_file_operations=(
                    task.controlled_file_operations
                ),
                controlled_execution_context=controlled_context,
            )
            assert_no_forbidden_arguments(argv)
            env = build_env(paths, extra=runtime_env)

            def safe_emit(
                event_type: str,
                content: str | None,
                metadata: dict | None,
            ) -> None:
                emit(
                    event_type,
                    redact_text(content, redaction_secrets)
                    if content is not None
                    else None,
                    redact_metadata(metadata, redaction_secrets)
                    if metadata is not None
                    else None,
                )

            safe_emit(
                "task.context",
                None,
                self._context_audit_metadata(
                    spec=spec,
                    context=conversation_context,
                ),
            )
            safe_emit(
                "task.progress",
                "Starting Codex CLI",
                {"agent": "codex", "phase": "start"},
            )
            managed = None
            try:
                if workspace_lease is not None:
                    workspace_lease.assert_current()
                managed = process_supervisor.start(
                    argv,
                    cwd=working_directory,
                    env=env,
                    stdio=True,
                )
                if workspace_lease is not None:
                    workspace_lease.assert_current()
            except DirectoryGuardError as exc:
                if managed is not None:
                    try:
                        process_supervisor.terminate(managed)
                    except Exception:
                        pass
                raise CodexCliError(
                    "Workspace protection failed during process start"
                ) from None
            except Exception as exc:
                detail = redact_text(str(exc), redaction_secrets)
                raise CodexCliError(f"Could not start Codex CLI: {detail}") from None
        finally:
            if workspace_lease is not None:
                workspace_lease.close()

        if not self._deliver_prompt(
            process_supervisor,
            execution_input.encode("utf-8"),
        ):
            process_supervisor.terminate(managed)
            return AdapterResult(
                False,
                "stdin delivery failed",
                exit_code=1,
                error_message="stdin delivery failed",
            )
        process_supervisor.close_stdin()

        parser = CodexJsonlParser(max_record_bytes=self.settings.codex_jsonl_max_record_bytes)
        state: dict[str, Any] = {
            "thread_id": None,
            "turn_completed": False,
            "turn_failed": False,
            "saw_error": False,
            "final_text": "",
            "usage": {},
        }
        stdout_seq = 0
        stderr_seq = 0
        stdout_eof = False
        stderr_eof = False
        deadline = None if task.timeout_seconds is None else time.monotonic() + task.timeout_seconds
        eof_deadline = None

        try:
            while not (stdout_eof and stderr_eof):
                if cancellation_requested():
                    process_supervisor.terminate(managed)
                    raise TaskCancelled("Codex execution cancelled")
                if deadline is not None and time.monotonic() >= deadline:
                    process_supervisor.terminate(managed)
                    raise TaskTimedOut("Codex execution timed out")
                if state["turn_completed"]:
                    if eof_deadline is None:
                        eof_deadline = time.monotonic() + self.settings.codex_output_eof_timeout
                    if time.monotonic() >= eof_deadline:
                        process_supervisor.terminate(managed)
                        raise TaskTimedOut(
                            "Codex turn completed but its process tree did not stop within "
                            "the output drain timeout"
                        )

                progressed = False
                if not stdout_eof:
                    _stream, stdout_seq, data, stdout_eof = process_supervisor.read_output(
                        "stdout",
                        after_seq=stdout_seq,
                        max_bytes=self.settings.supervisor_output_chunk_size,
                    )
                    if data:
                        progressed = True
                        for event in parser.feed(data):
                            self._apply_event(event, state, safe_emit)
                            self._persist_thread_id(
                                event, state, native_session_id, session_id, user_id, agent_session_id
                            )
                if not stderr_eof:
                    _stream, stderr_seq, data, stderr_eof = process_supervisor.read_output(
                        "stderr",
                        after_seq=stderr_seq,
                        max_bytes=self.settings.supervisor_output_chunk_size,
                    )
                    if data:
                        progressed = True
                        safe_emit(
                            "task.log",
                            data.decode("utf-8", errors="replace")[:4000],
                            {"agent": "codex", "stream": "stderr"},
                        )
                if not progressed:
                    time.sleep(self.settings.codex_output_poll_interval)

            for event in parser.finalize():
                self._apply_event(event, state, safe_emit)
                self._persist_thread_id(
                    event, state, native_session_id, session_id, user_id, agent_session_id
                )

            remaining = None if deadline is None else max(0.0, deadline - time.monotonic())
            result = process_supervisor.wait(
                managed,
                timeout_seconds=remaining,
                cancellation_requested=cancellation_requested,
                poll_interval=self.settings.codex_output_poll_interval,
            )
            if result.state == "cancelled":
                raise TaskCancelled("Codex execution cancelled")
            if result.state == "timed_out":
                raise TaskTimedOut("Codex execution timed out")
            exit_code = result.exit_code
        except OutputOverflowError as exc:
            return AdapterResult(
                False,
                "Codex output overflowed",
                exit_code=1,
                error_message=redact_text(str(exc), redaction_secrets),
            )
        except CodexJsonlError as exc:
            process_supervisor.terminate(managed)
            return AdapterResult(
                False,
                "Codex output could not be parsed",
                exit_code=1,
                error_message=redact_text(str(exc), redaction_secrets),
            )
        except (TaskCancelled, TaskTimedOut):
            raise

        succeeded = (
            state["turn_completed"]
            and not state["turn_failed"]
            and not state["saw_error"]
            and exit_code == 0
        )
        summary = redact_text(
            state["final_text"] or ("Codex completed" if succeeded else "Codex failed"),
            redaction_secrets,
        )
        error_message = None if succeeded else "Codex run did not reach a successful terminal state"
        final_answer = (
            redact_text(state["final_text"], redaction_secrets)
            if state["final_text"]
            else None
        )
        final_answer_truncated = False
        if final_answer is not None and len(final_answer) > FINAL_ANSWER_CHAR_LIMIT:
            final_answer = final_answer[:FINAL_ANSWER_CHAR_LIMIT]
            final_answer_truncated = True
        return AdapterResult(
            succeeded,
            summary[:2000],
            exit_code=exit_code,
            error_message=error_message,
            final_answer=final_answer,
            final_answer_truncated=final_answer_truncated,
        )

    def _load_conversation_context(
        self,
        task_id: UUID,
    ) -> ConversationContext:
        try:
            with self.session_factory() as db:
                return ConversationContextBuilder(
                    db,
                    self.settings,
                ).build_for_task(task_id)
        except DomainError as exc:
            raise CodexCliError(
                "Conversation context is unavailable"
            ) from exc

    @staticmethod
    def _execution_input(
        current_request: str,
        context: ConversationContext,
    ) -> str:
        if not context.has_history:
            return current_request
        return (
            f"{context.history_text}"
            f"{_CURRENT_REQUEST_SEPARATOR}"
            f"{current_request}"
        )

    @staticmethod
    def _context_audit_metadata(
        *,
        spec,
        context: ConversationContext | None,
    ) -> dict[str, Any]:
        """Describe the final execution_input preparation.

        ``history_injected`` and ``context_injected`` mean that history was
        included in the final execution_input. They do not prove that the
        Supervisor process started or that stdin delivery completed.
        """
        stateless = bool(spec.stateless_responses)
        metadata: dict[str, Any] = {
            "provider": spec.name,
            "provider_mode": "stateless" if stateless else "stateful",
            "history_loaded": bool(
                stateless and context is not None
            ),
            "history_injected": bool(
                stateless
                and context is not None
                and context.has_history
            ),
            "context_injected": bool(
                stateless
                and context is not None
                and context.has_history
            ),
            "has_history": (
                context.has_history
                if stateless and context is not None
                else None
            ),
            "included_round_count": (
                context.included_round_count
                if stateless and context is not None
                else 0
            ),
            "included_message_count": (
                context.included_message_count
                if stateless and context is not None
                else 0
            ),
            "first_sequence": (
                context.first_sequence
                if stateless and context is not None
                else None
            ),
            "last_sequence": (
                context.last_sequence
                if stateless and context is not None
                else None
            ),
            "history_char_count": (
                context.history_char_count
                if stateless and context is not None
                else 0
            ),
            "truncated": bool(
                stateless
                and context is not None
                and context.truncated
            ),
        }
        if (
            stateless
            and context is not None
            and context.conversation_id is not None
        ):
            metadata["conversation_id"] = str(context.conversation_id)
        return metadata

    def _deliver_prompt(self, supervisor, prompt: bytes) -> bool:
        chunk_size = 64 * 1024
        deadline = time.monotonic() + self.settings.supervisor_stdin_flush_timeout
        for offset in range(0, len(prompt), chunk_size):
            chunk = prompt[offset : offset + chunk_size]
            while True:
                if time.monotonic() >= deadline:
                    return False
                try:
                    response = supervisor.write_stdin(chunk)
                except StdinBackpressure:
                    time.sleep(self.settings.codex_output_poll_interval)
                    continue
                if response.get("accepted"):
                    break
                time.sleep(self.settings.codex_output_poll_interval)
        status = supervisor.flush_stdin(self.settings.supervisor_stdin_flush_timeout)
        return bool(status.get("flushed"))

    @staticmethod
    def _apply_event(
        event: CodexEvent,
        state: dict[str, Any],
        emit: Callable[[str, str | None, dict | None], None],
    ) -> None:
        event_type = event.type
        if event_type == "thread.started":
            thread_id = extract_thread_id(event)
            if thread_id:
                state["thread_id"] = thread_id
            emit("agent.session", None, {"agent": "codex", "thread_id": thread_id})
        elif event_type == "turn.started":
            emit("task.progress", "Codex turn started", {"agent": "codex"})
        elif event_type == "item.started":
            metadata = {
                "agent": "codex",
                "item_type": extract_item_type(event),
            }
            observation = extract_mcp_tool_observation(event)
            if observation is not None:
                metadata.update(observation)
            emit("task.progress", None, metadata)
        elif event_type == "item.completed":
            text = extract_item_text(event)
            item_type = extract_item_type(event)
            if text and item_type == "agent_message":
                state["final_text"] = text
            metadata = {
                "agent": "codex",
                "item_type": item_type,
            }
            observation = extract_mcp_tool_observation(event)
            if observation is not None:
                metadata.update(observation)
            emit(
                "agent.output",
                text[:2000] if text else None,
                metadata,
            )
        elif event_type == "turn.completed":
            state["turn_completed"] = True
            state["usage"] = extract_usage(event)
            emit("turn.completed", None, {"agent": "codex", "usage": state["usage"]})
        elif event_type == "turn.failed":
            state["turn_failed"] = True
            emit("task.error", "Codex turn failed", {"agent": "codex"})
        elif event_type == "error":
            state["saw_error"] = True
            emit(
                "task.error",
                str(event.data.get("message", "Codex error"))[:1000],
                {"agent": "codex"},
            )
        else:
            emit("agent.event", None, {"agent": "codex", "event_type": event_type})

    def _persist_thread_id(
        self,
        event: CodexEvent,
        state: dict[str, Any],
        native_session_id: str | None,
        session_id: UUID,
        user_id: UUID,
        agent_session_id: UUID | None,
    ) -> None:
        if event.type != "thread.started" or native_session_id is not None:
            return
        thread_id = state.get("thread_id")
        if not thread_id or agent_session_id is None:
            return
        try:
            with self.session_factory() as db:
                user = db.get(User, user_id)
                SessionService(db).patch_agent_session(
                    user,
                    session_id,
                    agent_session_id,
                    native_session_id=thread_id,
                    status=None,
                )
                db.commit()
        except Exception:
            logger.exception("Could not persist Codex native_session_id session_id=%s", session_id)

    def _prepare_agent_session(
        self,
        task_id: UUID,
        *,
        provider_name: str,
    ) -> tuple[
        str,
        UUID | None,
        UUID | None,
        UUID,
        UUID,
        WorkspaceDirectoryLease | None,
    ]:
        workspace_lease = None
        with self.session_factory() as db:
            task = db.scalar(
                select(Task)
                .where(Task.id == task_id)
                .options(selectinload(Task.user), selectinload(Task.project), selectinload(Task.session))
            )
            if task is None or task.user is None or task.session is None:
                raise CodexCliError(
                    "Task or its owner/session is missing"
                )
            if task.agent_type not in (None, "codex"):
                raise CodexCliError(f"CodexAdapter cannot run agent_type {task.agent_type!r}")
            if task.project_id is not None:
                if task.project is None:
                    raise CodexCliError("Task project is missing")
                if task.project.status != "active":
                    raise CodexCliError("Project is not active")
                root = Path(task.project.root_path).resolve()
                if not root.is_dir():
                    raise CodexCliError(
                        "Project root directory does not exist"
                    )
                working_directory = str(root)
            else:
                remote_session = task.session
                if (
                    remote_session.user_id != task.user_id
                    or remote_session.project_id is not None
                    or remote_session.conversation_id is None
                    or not remote_session.workspace_root
                    or remote_session.status != "active"
                ):
                    raise CodexCliError(
                        "Projectless session context is invalid"
                    )
                try:
                    workspace_lease = ConversationWorkspaceService(
                        self.settings
                    ).acquire_existing_workspace(
                        remote_session.workspace_root,
                        remote_session.conversation_id,
                    )
                    workspace = workspace_lease.target_path
                except (DirectoryGuardError, DomainError) as exc:
                    if workspace_lease is not None:
                        workspace_lease.close()
                    raise CodexCliError(
                        "Projectless workspace is unavailable"
                    ) from exc
                working_directory = str(workspace)
            try:
                agent = db.scalar(
                    select(AgentSession).where(
                        AgentSession.session_id == task.session_id,
                        AgentSession.agent_type == "codex",
                        AgentSession.working_directory == working_directory,
                    )
                )
                if agent is None:
                    record = SessionService(
                        db,
                        self.settings,
                    ).create_agent_session(
                        task.user,
                        task.session_id,
                        agent_type="codex",
                        working_directory=working_directory,
                        native_session_id=None,
                        metadata_json={"provider": provider_name},
                    )
                    db.commit()
                    return (
                        working_directory,
                        None,
                        record.id,
                        task.session_id,
                        task.user.id,
                        workspace_lease,
                    )
                metadata = agent.metadata_json
                if metadata is not None and not isinstance(metadata, dict):
                    raise CodexCliError(
                        "AgentSession metadata is invalid"
                    )
                metadata = dict(metadata or {})
                stored_provider = metadata.get("provider")
                if stored_provider is None:
                    session_id = task.session_id
                    user_id = task.user.id
                    agent_id = agent.id
                    claimed_metadata = (
                        self._claim_agent_session_provider(
                            db,
                            agent_session_id=agent_id,
                            observed_metadata=agent.metadata_json,
                            observed_updated_at=agent.updated_at,
                            provider_name=provider_name,
                        )
                    )
                    if claimed_metadata.get("provider") != provider_name:
                        raise CodexCliError(
                            "AgentSession provider claim could not be confirmed"
                        )
                    latest = db.scalar(
                        select(AgentSession)
                        .where(AgentSession.id == agent_id)
                        .execution_options(populate_existing=True)
                    )
                    if latest is None:
                        raise CodexCliError(
                            "AgentSession disappeared after provider claim"
                        )
                    latest_metadata = latest.metadata_json
                    if (
                        not isinstance(latest_metadata, dict)
                        or latest_metadata.get("provider") != provider_name
                    ):
                        raise CodexCliError(
                            "AgentSession provider claim could not be confirmed"
                        )
                    native = (
                        latest.native_session_id
                        if latest.status == "active"
                        else None
                    )
                    return (
                        working_directory,
                        native,
                        agent_id,
                        session_id,
                        user_id,
                        workspace_lease,
                    )
                elif stored_provider != provider_name:
                    raise CodexCliError(
                        "AgentSession belongs to a different provider; "
                        "create a new Session"
                    )
                native = agent.native_session_id if agent.status == "active" else None
                return (
                    working_directory,
                    native,
                    agent.id,
                    task.session_id,
                    task.user.id,
                    workspace_lease,
                )
            except Exception:
                if workspace_lease is not None:
                    workspace_lease.close()
                raise

    @staticmethod
    def _claim_agent_session_provider(
        db,
        *,
        agent_session_id: UUID,
        observed_metadata: dict[str, Any] | None,
        observed_updated_at,
        provider_name: str,
    ) -> dict[str, Any]:
        """Claim an unmarked AgentSession with a compare-and-swap update."""
        metadata = dict(observed_metadata or {})
        metadata["provider"] = provider_name
        if observed_metadata is None:
            # SQLAlchemy JSON stores Python None as JSON "null" by default,
            # while legacy rows may contain a real SQL NULL.
            metadata_condition = (
                AgentSession.metadata_json.is_(None)
                | (AgentSession.metadata_json == JSON.NULL)
            )
        else:
            metadata_condition = (
                AgentSession.metadata_json == observed_metadata
            )
        # End the preceding read transaction so the conditional UPDATE is the
        # first SQLite statement in the new transaction. This avoids SQLite
        # read-to-write upgrade deadlocks between concurrent claimers.
        db.rollback()
        try:
            claimed = db.execute(
                update(AgentSession)
                .where(
                    AgentSession.id == agent_session_id,
                    AgentSession.updated_at == observed_updated_at,
                    metadata_condition,
                )
                .values(
                    metadata_json=metadata,
                    updated_at=utc_now(),
                )
                .execution_options(synchronize_session=False)
            )
        except OperationalError as exc:
            db.rollback()
            raise CodexCliError(
                "AgentSession provider claim conflicted; retry"
            ) from exc
        if claimed.rowcount == 1:
            db.commit()
            return metadata

        db.rollback()
        latest = db.scalar(
            select(AgentSession)
            .where(AgentSession.id == agent_session_id)
            .execution_options(populate_existing=True)
        )
        if latest is None:
            raise CodexCliError(
                "AgentSession disappeared during provider claim"
            )
        latest_metadata = latest.metadata_json
        if not isinstance(latest_metadata, dict):
            raise CodexCliError(
                "AgentSession provider claim could not be confirmed"
            )
        latest_provider = latest_metadata.get("provider")
        if latest_provider != provider_name:
            raise CodexCliError(
                "AgentSession belongs to a different provider; "
                "create a new Session"
            )
        return latest_metadata
