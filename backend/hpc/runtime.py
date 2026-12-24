"""FastAPI-lifespan owned background HPC Runtime."""

from __future__ import annotations

from contextlib import asynccontextmanager
from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum
import logging
from pathlib import Path
import threading
from typing import Any

from sqlalchemy import exists, func, inspect, select, text
from sqlalchemy.exc import SQLAlchemyError

from backend.hpc.dmrg_spec import (
    DmrgBinaryConfig,
    DmrgConfigurationError,
)
from backend.hpc.hpc_execution_service import (
    HpcExecutionMode,
    HpcExecutionService,
)
from backend.settings import HpcRuntimeMode, Settings
from backend.storage.database import SessionLocal
from backend.storage.models import (
    Approval,
    ConversationMessage,
    HpcJob,
    Task,
    TaskEvent,
)

logger = logging.getLogger(__name__)

HPC_RUNTIME_SCHEMA_REVISION = "c4f2b8d9a1e7"
_REQUIRED_SCHEMA_COLUMNS = {
    "tasks": frozenset(
        column.name for column in Task.__table__.columns
    ),
    "hpc_jobs": frozenset(
        column.name for column in HpcJob.__table__.columns
    ),
    "approvals": frozenset(
        column.name for column in Approval.__table__.columns
    ),
    "task_events": frozenset(
        column.name for column in TaskEvent.__table__.columns
    ),
    "conversation_messages": frozenset(
        column.name
        for column in ConversationMessage.__table__.columns
    ),
}


class HpcRuntimeState(StrEnum):
    NEW = "NEW"
    STARTING = "STARTING"
    RUNNING = "RUNNING"
    STOPPING = "STOPPING"
    STOPPED = "STOPPED"
    DEGRADED = "DEGRADED"


class HpcRuntimePreflightError(RuntimeError):
    """The local HPC Runtime preflight rejected startup."""


@dataclass(frozen=True)
class HpcRuntimeStartupReport:
    mode: HpcRuntimeMode
    actionable_task_count: int
    staged_task_count: int
    active_job_count: int
    unknown_submission_count: int


@dataclass(frozen=True)
class HpcRuntimeSnapshot:
    state: HpcRuntimeState
    worker_alive: bool
    poll_count: int
    failure_count: int
    last_error: str | None
    mode: HpcRuntimeMode = HpcRuntimeMode.DISABLED
    actionable_task_count: int = 0


def _runtime_mode(settings: Settings) -> HpcRuntimeMode:
    try:
        return HpcRuntimeMode(settings.hpc_runtime_mode)
    except ValueError as exc:
        raise ValueError("Invalid hpc_runtime_mode") from exc


def _validate_runtime_configuration(
    settings: Settings,
    mode: HpcRuntimeMode,
) -> None:
    if mode is HpcRuntimeMode.DISABLED:
        return
    if not (settings.hpc_remote_root or "").strip():
        raise ValueError(
            "HPC runtime requires hpc_remote_root"
        )
    try:
        DmrgBinaryConfig.from_settings(settings)
    except DmrgConfigurationError as exc:
        raise ValueError(
            f"HPC runtime DMRG binary configuration invalid: {exc}"
        ) from exc
    if not Path(settings.hpc_local_file_root).is_absolute():
        raise ValueError(
            "HPC runtime requires an absolute hpc_local_file_root"
        )


def validate_hpc_runtime_startup(
    settings: Settings,
    session_factory,
    mode: HpcRuntimeMode | None = None,
) -> HpcRuntimeStartupReport:
    """Perform local config/schema checks without any remote operation."""
    resolved_mode = mode or _runtime_mode(settings)
    if resolved_mode is HpcRuntimeMode.DISABLED:
        raise HpcRuntimePreflightError(
            "HPC runtime is disabled"
        )
    _validate_runtime_configuration(settings, resolved_mode)
    with session_factory() as db:
        try:
            revisions = list(
                db.execute(
                    text("SELECT version_num FROM alembic_version")
                ).scalars()
            )
        except SQLAlchemyError as exc:
            raise HpcRuntimePreflightError(
                "HPC runtime requires a readable alembic_version table"
            ) from exc
        if (
            len(revisions) != 1
            or revisions[0] != HPC_RUNTIME_SCHEMA_REVISION
        ):
            raise HpcRuntimePreflightError(
                "HPC runtime schema revision mismatch: "
                f"expected={HPC_RUNTIME_SCHEMA_REVISION} "
                f"actual={revisions}"
            )

        inspector = inspect(db.connection())
        for table_name, required_columns in (
            _REQUIRED_SCHEMA_COLUMNS.items()
        ):
            if not inspector.has_table(table_name):
                raise HpcRuntimePreflightError(
                    f"HPC runtime schema table missing: {table_name}"
                )
            actual_columns = {
                column["name"]
                for column in inspector.get_columns(table_name)
            }
            missing_columns = sorted(
                required_columns - actual_columns
            )
            if missing_columns:
                raise HpcRuntimePreflightError(
                    "HPC runtime schema columns missing: "
                    f"{table_name}={','.join(missing_columns)}"
                )

        approved = exists().where(
            Approval.task_id == Task.id,
            Approval.status == "approved",
        )
        staged = exists().where(
            TaskEvent.task_id == Task.id,
            TaskEvent.event_type == "hpc.files_staged",
        )
        actionable = (
            select(func.count(Task.id))
            .select_from(Task)
            .join(HpcJob, HpcJob.task_id == Task.id)
            .where(
                Task.status == "queued",
                Task.execution_backend == "hpc",
                HpcJob.state == "pending_submit",
                approved,
            )
        )
        if resolved_mode is HpcRuntimeMode.STAGING_ONLY:
            actionable = actionable.where(
                Task.task_type == "hpc_dmrg",
                ~staged,
            )
        else:
            actionable = actionable.where(
                Task.task_type.in_(("hpc_dmrg", "hpc_slurm"))
            )
        actionable_count = db.scalar(actionable) or 0
        staged_count = db.scalar(
            select(func.count(Task.id))
            .select_from(Task)
            .join(HpcJob, HpcJob.task_id == Task.id)
            .where(
                Task.status == "queued",
                Task.execution_backend == "hpc",
                Task.task_type == "hpc_dmrg",
                HpcJob.state == "pending_submit",
                staged,
            )
        ) or 0
        active_count = db.scalar(
            select(func.count(HpcJob.id))
            .join(Task, Task.id == HpcJob.task_id)
            .where(
                Task.execution_backend == "hpc",
                HpcJob.state.in_(
                    ("submitted", "pending", "running")
                ),
            )
        ) or 0
        unknown_count = db.scalar(
            select(func.count(HpcJob.id))
            .join(Task, Task.id == HpcJob.task_id)
            .where(
                Task.execution_backend == "hpc",
                HpcJob.state == "submission_unknown",
            )
        ) or 0
    return HpcRuntimeStartupReport(
        mode=resolved_mode,
        actionable_task_count=int(actionable_count),
        staged_task_count=int(staged_count),
        active_job_count=int(active_count),
        unknown_submission_count=int(unknown_count),
    )


class HpcRuntime:
    """Runs HpcExecutionService in a bounded polling thread.

    The Runtime owns no database Session across iterations. It stops polling
    without cancelling remote Slurm jobs; the next start resumes all
    nonterminal HpcJob records from SQLite.
    """

    def __init__(
        self,
        settings: Settings,
        *,
        session_factory=SessionLocal,
        execution_service=None,
        startup_validator=None,
    ) -> None:
        self.settings = settings
        self.mode = _runtime_mode(settings)
        _validate_runtime_configuration(settings, self.mode)
        self.session_factory = session_factory
        if self.mode is HpcRuntimeMode.DISABLED:
            self.execution_service = execution_service
        else:
            execution_mode = (
                HpcExecutionMode.STAGING_ONLY
                if self.mode is HpcRuntimeMode.STAGING_ONLY
                else HpcExecutionMode.SUBMIT
            )
            self.execution_service = (
                execution_service
                or HpcExecutionService(
                    session_factory,
                    settings,
                    mode=execution_mode,
                )
            )
        self._startup_validator = (
            startup_validator or validate_hpc_runtime_startup
        )
        self._lock = threading.RLock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._state = HpcRuntimeState.NEW
        self._poll_count = 0
        self._failure_count = 0
        self._last_error: str | None = None
        self._actionable_task_count = 0

    @property
    def state(self) -> HpcRuntimeState:
        with self._lock:
            return self._state

    def snapshot(self) -> HpcRuntimeSnapshot:
        with self._lock:
            return HpcRuntimeSnapshot(
                state=self._state,
                worker_alive=(
                    self._thread is not None and self._thread.is_alive()
                ),
                poll_count=self._poll_count,
                failure_count=self._failure_count,
                last_error=self._last_error,
                mode=self.mode,
                actionable_task_count=self._actionable_task_count,
            )

    def start(self) -> HpcRuntimeSnapshot:
        with self._lock:
            if self.mode is HpcRuntimeMode.DISABLED:
                raise ValueError("HPC runtime is disabled")
            if (
                self._state
                in {HpcRuntimeState.STARTING, HpcRuntimeState.RUNNING}
                or (
                    self._thread is not None
                    and self._thread.is_alive()
                )
            ):
                return self.snapshot()
            report = self._startup_validator(
                self.settings,
                self.session_factory,
                self.mode,
            )
            if not isinstance(report, HpcRuntimeStartupReport):
                raise HpcRuntimePreflightError(
                    "HPC runtime startup validator returned invalid report"
                )
            self._actionable_task_count = (
                report.actionable_task_count
            )
            logger.info(
                "HPC Runtime preflight passed mode=%s "
                "actionable_tasks=%d staged_tasks=%d "
                "active_jobs=%d unknown_submissions=%d",
                report.mode.value,
                report.actionable_task_count,
                report.staged_task_count,
                report.active_job_count,
                report.unknown_submission_count,
            )
            if report.actionable_task_count:
                if report.mode is HpcRuntimeMode.SUBMIT:
                    action = "stage and automatically submit"
                else:
                    action = "stage without submitting"
                logger.warning(
                    "HPC Runtime startup found %d approved executable "
                    "pending HPC tasks; mode=%s will %s them",
                    report.actionable_task_count,
                    report.mode.value,
                    action,
                )
            self._stop.clear()
            self._state = HpcRuntimeState.STARTING
            self._thread = threading.Thread(
                target=self._run_loop,
                name="remote-agent-hpc-runtime",
                daemon=True,
            )
            self._thread.start()
            self._state = HpcRuntimeState.RUNNING
            return self.snapshot()

    def stop(self, *, timeout: float = 10.0) -> HpcRuntimeSnapshot:
        with self._lock:
            if self._state in {
                HpcRuntimeState.NEW,
                HpcRuntimeState.STOPPED,
            }:
                self._state = HpcRuntimeState.STOPPED
                return self.snapshot()
            self._state = HpcRuntimeState.STOPPING
            self._stop.set()
            thread = self._thread
        if (
            thread is not None
            and thread is not threading.current_thread()
        ):
            thread.join(timeout=timeout)
        with self._lock:
            if thread is not None and thread.is_alive():
                self._state = HpcRuntimeState.DEGRADED
            else:
                self._state = HpcRuntimeState.STOPPED
                self._thread = None
            return self.snapshot()

    def _run_loop(self) -> None:
        poll_interval = self.settings.hpc_poll_interval_seconds
        backoff = self.settings.hpc_runtime_backoff_seconds
        try:
            while not self._stop.is_set():
                try:
                    self.execution_service.run_once()
                except Exception as exc:
                    with self._lock:
                        self._failure_count += 1
                        self._last_error = type(exc).__name__
                        self._state = HpcRuntimeState.DEGRADED
                    logger.exception(
                        "HPC Runtime polling failed; retaining persisted state"
                    )
                    if self._stop.wait(backoff):
                        break
                    continue
                with self._lock:
                    self._poll_count += 1
                    self._last_error = None
                    if not self._stop.is_set():
                        self._state = HpcRuntimeState.RUNNING
                if self._stop.wait(poll_interval):
                    break
        finally:
            with self._lock:
                if not self._stop.is_set():
                    self._state = HpcRuntimeState.DEGRADED


def create_hpc_runtime_lifespan(
    settings: Settings,
    *,
    runtime_factory: Callable[[Settings], Any] | None = None,
):
    """Build the FastAPI lifespan that owns local HPC polling."""

    @asynccontextmanager
    async def lifespan(application: Any):
        if _runtime_mode(settings) is HpcRuntimeMode.DISABLED:
            yield
            return
        runtime = (
            runtime_factory(settings)
            if runtime_factory is not None
            else HpcRuntime(
                settings,
                session_factory=SessionLocal,
            )
        )
        application.state.hpc_runtime = runtime
        application.state.hpc_runtime_snapshot = runtime.start()
        body_error: BaseException | None = None
        try:
            try:
                yield
            except BaseException as error:
                body_error = error
                raise
        finally:
            # Stopping the Runtime only stops local polling. It never calls
            # scancel or otherwise terminates a remote Slurm job.
            try:
                application.state.hpc_runtime_snapshot = runtime.stop()
            except BaseException as stop_error:
                application.state.hpc_runtime_shutdown_error = stop_error
                if body_error is None:
                    raise

    return lifespan
