"""Common contract between Workers and task execution adapters."""

from dataclasses import dataclass
from typing import TYPE_CHECKING, Callable, Protocol
from uuid import UUID

if TYPE_CHECKING:
    from backend.process.supervisor import ProcessSupervisor


@dataclass(frozen=True)
class TaskInput:
    id: UUID
    project_id: UUID | None
    task_type: str
    description: str
    timeout_seconds: int | None
    workspace_root: str | None = None
    sandbox_mode: str | None = None
    controlled_file_operations: bool = False


@dataclass(frozen=True)
class AdapterResult:
    succeeded: bool
    summary: str
    exit_code: int | None = 0
    error_message: str | None = None
    final_answer: str | None = None
    final_answer_truncated: bool = False


class TaskCancelled(Exception):
    """Raised after the adapter confirms execution has stopped on request."""


class TaskTimedOut(Exception):
    """Raised after the adapter confirms execution has stopped on timeout."""


class AgentAdapter(Protocol):
    def execute(
        self,
        task: TaskInput,
        *,
        emit: Callable[[str, str | None, dict | None], None],
        cancellation_requested: Callable[[], bool],
        process_supervisor: "ProcessSupervisor",
    ) -> AdapterResult: ...
