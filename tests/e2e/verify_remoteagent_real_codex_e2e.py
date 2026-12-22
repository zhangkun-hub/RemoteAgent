"""Explicit offline three-process RemoteAgent + Codex CLI E2E harness.

This script starts production FastAPI, Worker, and Supervisor entry points as
three independent OS processes. The Worker process uses a test-only launcher
that replaces the CredentialStore with an in-memory synthetic value and points
Codex at a loopback Mock Responses Provider.

It never reads real credentials, never uses a real Provider, and is not
collected by ``pytest tests``.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import signal
import shutil
import socket
import stat
import subprocess
import sys
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable
from uuid import uuid4

PROJECT_ROOT = Path(__file__).resolve().parents[2]
E2E_DIR = Path(__file__).resolve().parent
for path in (PROJECT_ROOT, E2E_DIR):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))

from support import (  # noqa: E402
    CLI_SPECS,
    MOCK_MODEL,
    build_isolated_env,
    cleanup_run_root,
    create_run_root,
    initialize_disposable_project,
    package_version,
    python_executable_dir,
    read_e1_precondition_config_evidence,
    write_e1_precondition_config,
)
from mock_responses_provider import (  # noqa: E402
    MockResponsesProvider,
    SYNTHETIC_SECRET,
    SYNTHETIC_TEST_KEY,
    SYNTHETIC_TEST_SECRET,
    SYNTHETIC_TEST_TOKEN,
)


EXPECTED_MARKER = "MOCK_THREE_PROCESS_E2E_OK"
SYNTHETIC_SECRET_ENV = "REMOTEAGENT_E2E_SYNTHETIC_SECRET"
API_STOP_FILE_ENV = "REMOTEAGENT_E2E_API_STOP_FILE"
HARNESS_PREFIX = "pytest-e2e-three-process-"
EVIDENCE_PREFIX = "pytest-e2e-evidence-"
OVERALL_TIMEOUT_SECONDS = 150.0
CLEANUP_TIMEOUT_SECONDS = 60.0
SQLITE_BUSY_TIMEOUT_MAX_MS = 5000
SUPERVISOR_TIMEOUT_SECONDS = 30.0
WORKER_TIMEOUT_SECONDS = 30.0
API_TIMEOUT_SECONDS = 30.0
TASK_TIMEOUT_SECONDS = 90.0
STOP_TIMEOUT_SECONDS = 15.0
FORCED_STOP_TIMEOUT_SECONDS = 5.0


@dataclass(frozen=True)
class EvidenceDirectoryIdentity:
    device_id: int
    file_id: int


@dataclass(frozen=True)
class RunLayout:
    run_id: str
    root: Path
    evidence_root: Path
    evidence_identity: EvidenceDirectoryIdentity
    database: Path
    projects_root: Path
    project_root: Path
    codex_home: Path
    spool: Path
    logs: Path
    pipe_name: str
    worker_id: str


class HarnessDeadlineExceeded(TimeoutError):
    def __init__(self, stage: str):
        self.stage = stage
        super().__init__(f"Harness overall deadline exhausted during {stage}")


class HarnessInitializationError(RuntimeError):
    def __init__(
        self,
        stage: str,
        original_error: Exception,
        *,
        residual_paths: list[str] | None = None,
        cleanup_error: Exception | None = None,
    ):
        self.stage = stage
        self.original_error = original_error
        self.residual_paths = list(residual_paths or [])
        self.cleanup_error = cleanup_error
        details = [
            f"Harness initialization failed during {stage}",
            f"original={type(original_error).__name__}: {original_error}",
        ]
        if cleanup_error is not None:
            details.append(
                f"cleanup={type(cleanup_error).__name__}: {cleanup_error}"
            )
        if self.residual_paths:
            details.append(
                "residual_paths=" + ", ".join(self.residual_paths)
            )
        super().__init__("; ".join(details))


@dataclass
class TimeBudget:
    timeout_seconds: float
    clock: Callable[[], float] = time.monotonic
    started_at: float = 0.0
    deadline: float = 0.0
    exhausted: bool = False
    exhausted_stage: str | None = None

    def __post_init__(self) -> None:
        if self.timeout_seconds <= 0:
            raise ValueError("Budget timeout must be positive")
        self.started_at = float(self.clock())
        self.deadline = self.started_at + self.timeout_seconds

    def remaining(self) -> float:
        return max(0.0, self.deadline - float(self.clock()))

    def elapsed(self) -> float:
        return max(0.0, float(self.clock()) - self.started_at)

    def constrain(self, stage: str, local_timeout: float) -> float:
        remaining = self.remaining()
        if remaining <= 0:
            self.exhausted = True
            self.exhausted_stage = stage
            raise HarnessDeadlineExceeded(stage)
        return min(float(local_timeout), remaining)

    def mark_exhausted(self, stage: str) -> HarnessDeadlineExceeded:
        self.exhausted = True
        self.exhausted_stage = stage
        return HarnessDeadlineExceeded(stage)


class SqliteBusyTimeoutController:
    """Apply the remaining overall budget to every SQLite connection checkout."""

    def __init__(self, budget: TimeBudget, *, max_timeout_ms: int = SQLITE_BUSY_TIMEOUT_MAX_MS):
        self.budget = budget
        self.max_timeout_ms = max_timeout_ms

    def timeout_ms(self, stage: str = "sqlite") -> int:
        remaining = self.budget.remaining()
        if remaining <= 0:
            raise self.budget.mark_exhausted(stage)
        return min(self.max_timeout_ms, int(remaining * 1000))

    def configure(self, connection: Any, *, stage: str = "sqlite") -> int:
        timeout_ms = self.timeout_ms(stage)
        connection.execute(f"PRAGMA busy_timeout={timeout_ms}")
        return timeout_ms


@dataclass
class ChildProcess:
    name: str
    process: subprocess.Popen[bytes]
    log_path: Path
    log_handle: Any


def is_within(path: Path, root: Path) -> bool:
    try:
        return Path(
            os.path.commonpath([str(path.resolve()), str(root.resolve())])
        ).samefile(
            root.resolve()
        )
    except (OSError, ValueError):
        return False


def _create_evidence_directory(path: Path) -> None:
    path.mkdir(exist_ok=False)


def _evidence_directory_identity(path: Path) -> EvidenceDirectoryIdentity:
    project_root = PROJECT_ROOT.resolve(strict=True)
    if (
        not path.is_absolute()
        or path.parent != project_root
        or not path.name.startswith(EVIDENCE_PREFIX)
    ):
        raise RuntimeError("Evidence directory is outside the approved project root")
    try:
        metadata = os.lstat(path)
    except OSError as exc:
        raise RuntimeError(f"Evidence directory is unavailable: {path}") from exc
    reparse_mask = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)
    if (
        path.is_symlink()
        or path.is_junction()
        or getattr(metadata, "st_file_attributes", 0) & reparse_mask
    ):
        raise RuntimeError(
            "Evidence directory must not be a symlink, junction, or reparse point"
        )
    if not stat.S_ISDIR(metadata.st_mode):
        raise RuntimeError("Evidence path must be a directory")
    if not metadata.st_dev or not metadata.st_ino:
        raise RuntimeError("Stable Evidence directory identity is unavailable")
    return EvidenceDirectoryIdentity(
        device_id=int(metadata.st_dev),
        file_id=int(metadata.st_ino),
    )


def _validate_evidence_directory(
    path: Path,
    expected_identity: EvidenceDirectoryIdentity,
) -> None:
    actual_identity = _evidence_directory_identity(path)
    if actual_identity != expected_identity:
        raise RuntimeError("Evidence directory identity does not match this run")
    resolved = path.resolve(strict=True)
    if _evidence_directory_identity(resolved) != expected_identity:
        raise RuntimeError("Resolved Evidence directory identity does not match this run")


def _cleanup_evidence_directory(
    path: Path,
    expected_identity: EvidenceDirectoryIdentity,
) -> None:
    if not os.path.lexists(path):
        return
    _validate_evidence_directory(path, expected_identity)
    shutil.rmtree(path)


def create_run_layout(
    *,
    root_creator: Callable[[], Path] = create_run_root,
    evidence_creator: Callable[[Path], None] = _create_evidence_directory,
    root_cleanup: Callable[[Path], None] = cleanup_run_root,
    evidence_cleanup: Callable[
        [Path, EvidenceDirectoryIdentity],
        None,
    ] = _cleanup_evidence_directory,
) -> RunLayout:
    try:
        root = root_creator()
    except Exception as exc:
        raise HarnessInitializationError(
            "temporary_root",
            exc,
        ) from exc
    run_id = root.name.rsplit("-", 1)[-1]
    evidence_root = PROJECT_ROOT / f"pytest-e2e-evidence-{run_id}"
    stage = "evidence_directory"
    projects_root = root / "projects"
    project_root = projects_root / "disposable-project"
    codex_home = root / "codex_home"
    spool = root / "spool"
    logs = root / "logs"
    evidence_created = False
    evidence_identity: EvidenceDirectoryIdentity | None = None
    try:
        evidence_creator(evidence_root)
        evidence_created = True
        evidence_identity = _evidence_directory_identity(evidence_root)
        stage = "layout_setup"
        for directory in (projects_root, codex_home, spool, logs):
            directory.mkdir(parents=True, exist_ok=True)
        initialize_disposable_project(project_root)
        layout = RunLayout(
            run_id=run_id,
            root=root,
            evidence_root=evidence_root,
            evidence_identity=evidence_identity,
            database=root / "database.sqlite",
            projects_root=projects_root,
            project_root=project_root,
            codex_home=codex_home,
            spool=spool,
            logs=logs,
            pipe_name=f"RemoteAgent.E2E.ThreeProcess.{uuid4().hex}",
            worker_id=f"e2e-three-process-{uuid4().hex[:12]}",
        )
        validate_run_layout(layout)
        return layout
    except Exception as original:
        cleanup_errors: list[Exception] = []
        try:
            if root.exists():
                root_cleanup(root)
        except Exception as exc:
            cleanup_errors.append(exc)
        try:
            if (
                evidence_created
                and evidence_identity is not None
                and os.path.lexists(evidence_root)
            ):
                evidence_cleanup(evidence_root, evidence_identity)
        except Exception as exc:
            cleanup_errors.append(exc)
        residual_paths: list[str] = []
        if root.exists():
            residual_paths.append(str(root.resolve()))
        if evidence_created and os.path.lexists(evidence_root):
            residual_paths.append(str(evidence_root))
        cleanup_error = cleanup_errors[0] if cleanup_errors else None
        raise HarnessInitializationError(
            stage,
            original,
            residual_paths=residual_paths,
            cleanup_error=cleanup_error,
        ) from original


def validate_run_layout(layout: RunLayout) -> None:
    if os.name != "nt":
        raise RuntimeError("The three-process E2E harness is Windows-only")
    root = layout.root.resolve()
    project_root = PROJECT_ROOT.resolve()
    if root.parent != project_root or not root.name.startswith("pytest-"):
        raise RuntimeError("E2E root is outside the approved pytest-* project area")
    for path in (
        layout.database,
        layout.projects_root,
        layout.project_root,
        layout.codex_home,
        layout.spool,
        layout.logs,
    ):
        if not is_within(path, root):
            raise RuntimeError(f"E2E path escapes the run root: {path}")
        if path != layout.database and path.is_symlink():
            raise RuntimeError(f"E2E directory must not be a symlink: {path}")
    _validate_evidence_directory(
        layout.evidence_root,
        layout.evidence_identity,
    )
    evidence_root = layout.evidence_root.resolve(strict=True)
    if (
        evidence_root.parent != project_root
        or not evidence_root.name.startswith(EVIDENCE_PREFIX)
        or is_within(evidence_root, root)
    ):
        raise RuntimeError("Evidence root must be an independent pytest evidence directory")
    if not layout.pipe_name.startswith("RemoteAgent.E2E.ThreeProcess."):
        raise RuntimeError("E2E harness requires a unique isolated pipe name")
    if not layout.worker_id.startswith("e2e-three-process-"):
        raise RuntimeError("E2E harness requires a unique isolated worker id")


def cleanup_layout(layout: RunLayout) -> None:
    if layout.root.exists():
        cleanup_run_root(layout.root)
    if os.path.lexists(layout.evidence_root):
        _cleanup_evidence_directory(
            layout.evidence_root,
            layout.evidence_identity,
        )


def project_fingerprint(project_root: Path) -> str:
    digest = hashlib.sha256()
    for path in sorted(project_root.rglob("*")):
        if ".git" in path.parts or not path.is_file():
            continue
        relative = path.relative_to(project_root).as_posix()
        digest.update(relative.encode("utf-8"))
        digest.update(b"\0")
        digest.update(path.read_bytes())
        digest.update(b"\0")
    return "sha256:" + digest.hexdigest()


def files_containing_secret(root: Path, secret: str) -> list[str]:
    needle = secret.encode("utf-8")
    matches: list[str] = []
    for path in sorted(root.rglob("*")):
        if not path.is_file():
            continue
        try:
            if needle in path.read_bytes():
                matches.append(path.relative_to(root).as_posix())
        except OSError:
            matches.append(f"unreadable:{path.relative_to(root).as_posix()}")
    return matches


def reserve_loopback_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def process_environment(
    layout: RunLayout,
    *,
    role: str,
    user_id: str,
    api_base_url: str,
) -> dict[str, str]:
    env = build_isolated_env(
        codex_home=layout.codex_home,
        python_dir=python_executable_dir(),
    )
    for key in (
        "DEEPSEEK_API_KEY",
        "REMOTEAGENT_TEST_KEY",
        "REMOTEAGENT_TEST_SECRET",
        "REMOTEAGENT_TEST_TOKEN",
        "REMOTEAGENT_SAFE_SENTINEL",
        "CODEX_HOME",
    ):
        env.pop(key, None)
    database_url = f"sqlite:///{layout.database.as_posix()}"
    env.update(
        {
            "REMOTE_AGENT_DATABASE_URL": database_url,
            "REMOTE_AGENT_APP_ENV": "development",
            "REMOTE_AGENT_DEVELOPMENT_AUTH_ENABLED": "true",
            "REMOTE_AGENT_DEVELOPMENT_USER_ID": user_id,
            "REMOTE_AGENT_AUTH_ALLOWED_ORIGINS": json.dumps([api_base_url]),
            "REMOTE_AGENT_ALLOWED_PROJECT_ROOTS": json.dumps(
                [str(layout.project_root)]
            ),
            "REMOTE_AGENT_MANAGED_PROJECTS_ROOT": str(layout.projects_root),
            "REMOTE_AGENT_CONNECTOR_RUNTIME_ENABLED": "false",
            "REMOTE_AGENT_WORKER_ADAPTER": "codex",
            "REMOTE_AGENT_WORKER_ID": layout.worker_id,
            "REMOTE_AGENT_WORKER_POLL_INTERVAL": "0.05",
            "REMOTE_AGENT_WORKER_HEARTBEAT_INTERVAL": "0.1",
            "REMOTE_AGENT_WORKER_STALE_AFTER": "1.0",
            "REMOTE_AGENT_SUPERVISOR_PIPE_NAME": layout.pipe_name,
            "REMOTE_AGENT_SUPERVISOR_RECOVERY_INTERVAL": "0.1",
            "REMOTE_AGENT_SUPERVISOR_OPERATION_TIMEOUT": "10",
            "REMOTE_AGENT_SUPERVISOR_STARTUP_TIMEOUT": "20",
            "REMOTE_AGENT_SUPERVISOR_SPOOL_DIR": str(layout.spool),
            "REMOTE_AGENT_SUPERVISOR_OUTPUT_MEMORY_LIMIT": "4096",
            "REMOTE_AGENT_SUPERVISOR_OUTPUT_MEMORY_GLOBAL_LIMIT": "1048576",
            "REMOTE_AGENT_SUPERVISOR_OUTPUT_EXECUTION_LIMIT": "1048576",
            "REMOTE_AGENT_CODEX_PROVIDER": "deepseek",
            "REMOTE_AGENT_CODEX_SANDBOX": "read-only",
            "REMOTE_AGENT_CODEX_DEEPSEEK_HOME": str(layout.codex_home),
            "REMOTE_AGENT_CODEX_DEEPSEEK_CONFIG_TEMPLATE": str(
                layout.codex_home / "config.toml"
            ),
            "REMOTE_AGENT_CODEX_DEEPSEEK_MODEL": MOCK_MODEL,
            "REMOTE_AGENT_CODEX_DEEPSEEK_NODE_EXE": str(
                CLI_SPECS["0.164.0"].node_exe
            ),
            "REMOTE_AGENT_CODEX_DEEPSEEK_JS_ENTRY": str(
                CLI_SPECS["0.164.0"].js_entry
            ),
            "REMOTE_AGENT_CODEX_DEEPSEEK_EXPECTED_VERSION": "0.164.0",
            "REMOTE_AGENT_CODEX_PROXY_URL": "http://127.0.0.1:9",
            "REMOTE_AGENT_CODEX_NO_PROXY": "127.0.0.1,localhost,::1",
            "REMOTE_AGENT_CODEX_OUTPUT_EOF_TIMEOUT": "20",
            "REMOTE_AGENT_LOG_FILE": str(layout.logs / f"{role}.log"),
            "PYTHONDONTWRITEBYTECODE": "1",
        }
    )
    if role == "worker":
        env[SYNTHETIC_SECRET_ENV] = SYNTHETIC_SECRET
    if role == "api":
        env[API_STOP_FILE_ENV] = str(layout.logs / "api.stop")
    return env


def _run_subprocess(
    command: list[str],
    *,
    cwd: Path,
    env: dict[str, str],
    log_path: Path,
    timeout: float,
) -> subprocess.CompletedProcess[str]:
    with log_path.open("wb") as handle:
        completed = subprocess.run(
            command,
            cwd=str(cwd),
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=handle,
            stderr=subprocess.STDOUT,
            timeout=timeout,
            check=False,
        )
    return subprocess.CompletedProcess(
        command,
        completed.returncode,
        "",
        log_path.read_text(encoding="utf-8", errors="replace"),
    )


def run_database_migrations(
    layout: RunLayout,
    env: dict[str, str],
    budget: TimeBudget,
) -> None:
    effective_timeout = budget.constrain("database_migration", 45.0)
    completed = _run_subprocess(
        [sys.executable, "-m", "alembic", "-c", "alembic.ini", "upgrade", "head"],
        cwd=PROJECT_ROOT,
        env=env,
        log_path=layout.logs / "migration.log",
        timeout=effective_timeout,
    )
    if completed.returncode != 0:
        raise RuntimeError(
            f"Temporary database migration failed with exit code {completed.returncode}"
        )


def seed_development_user(layout: RunLayout, budget: TimeBudget):
    from backend.storage.models import User

    factory = _database_factory(
        layout,
        budget,
        stage="seed_development_user",
    )
    user = User(
        username=f"e2e-three-process-{uuid4().hex[:10]}",
        display_name="Three Process E2E Owner",
        status="active",
    )
    with factory() as db:
        db.add(user)
        db.commit()
        user_id = str(user.id)
    database_url = str(factory.kw["bind"].url)
    factory.kw["bind"].dispose()
    return database_url, user_id


def _json_request(
    method: str,
    url: str,
    *,
    payload: dict[str, Any] | None = None,
    csrf_token: str | None = None,
    origin: str | None = None,
    timeout: float = 10.0,
    budget: TimeBudget | None = None,
    stage: str = "api_request",
    urlopen_fn: Callable[..., Any] = urllib.request.urlopen,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> Any:
    headers = {"Accept": "application/json"}
    data = None
    if payload is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(payload).encode("utf-8")
    if origin:
        headers["Origin"] = origin
    if csrf_token:
        headers["X-CSRF-Token"] = csrf_token
    for attempt in range(20):
        effective_timeout = (
            budget.constrain(stage, timeout) if budget is not None else timeout
        )
        request = urllib.request.Request(
            url,
            data=data,
            headers=headers,
            method=method,
        )
        try:
            with urlopen_fn(
                request,
                timeout=effective_timeout,
            ) as response:
                raw = response.read()
                return json.loads(raw.decode("utf-8")) if raw else None
        except urllib.error.HTTPError as exc:
            body = exc.read().decode("utf-8", errors="replace")[:1000]
            if (
                exc.code == 409
                and "Database is busy; refresh and retry" in body
                and attempt < 19
            ):
                backoff = 0.05 * (attempt + 1)
                if budget is not None:
                    remaining = budget.remaining()
                    if remaining <= 0:
                        raise budget.mark_exhausted(stage) from None
                    backoff = min(backoff, remaining)
                sleep_fn(backoff)
                continue
            raise RuntimeError(f"HTTP {exc.code} for {method} {url}: {body}") from None
        except TimeoutError:
            if budget is not None and budget.remaining() <= 0:
                raise budget.mark_exhausted(stage) from None
            raise
    raise RuntimeError(f"HTTP busy retry limit exhausted for {method} {url}")


def _wait_for(
    predicate,
    *,
    timeout: float,
    label: str,
    children: list[ChildProcess] | None = None,
    budget: TimeBudget | None = None,
    stage: str | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
):
    effective_stage = stage or label
    effective_timeout = (
        budget.constrain(effective_stage, timeout)
        if budget is not None
        else timeout
    )
    clock = budget.clock if budget is not None else time.monotonic
    deadline = clock() + effective_timeout
    while clock() < deadline:
        for child in children or []:
            if child.process.poll() is not None:
                raise RuntimeError(
                    f"{child.name} exited while waiting for {label}; "
                    f"exit_code={child.process.returncode}"
                )
        value = predicate()
        if value:
            return value
        sleep_fn(min(0.05, max(0.0, deadline - clock())))
    if budget is not None and budget.remaining() <= 0:
        raise budget.mark_exhausted(effective_stage)
    raise TimeoutError(f"Timed out waiting for {label}")


def _spawn_child(
    name: str,
    command: list[str],
    *,
    env: dict[str, str],
    layout: RunLayout,
) -> ChildProcess:
    log_path = layout.logs / f"{name}.process.log"
    log_handle = log_path.open("ab", buffering=0)
    process = subprocess.Popen(
        command,
        cwd=str(PROJECT_ROOT),
        env=env,
        stdin=subprocess.DEVNULL,
        stdout=log_handle,
        stderr=subprocess.STDOUT,
        creationflags=subprocess.CREATE_NEW_PROCESS_GROUP,
    )
    return ChildProcess(name, process, log_path, log_handle)


def _stop_child(
    child: ChildProcess,
    timeout: float,
    *,
    stop_file: Path | None = None,
    budget: TimeBudget | None = None,
    stage: str | None = None,
) -> dict[str, Any]:
    effective_stage = stage or f"cleanup_{child.name}"
    result = {
        "name": child.name,
        "pid": child.process.pid,
        "already_exited": child.process.poll() is not None,
        "graceful_stop_requested": False,
        "graceful_exit": False,
        "forced_termination": False,
        "exit_code": child.process.poll(),
        "still_running": child.process.poll() is None,
        "cleanup_budget_exhausted": False,
    }
    if child.process.poll() is None:
        try:
            graceful_timeout = (
                budget.constrain(effective_stage, timeout)
                if budget is not None
                else timeout
            )
        except HarnessDeadlineExceeded:
            result["cleanup_budget_exhausted"] = True
            try:
                child.log_handle.close()
            except OSError:
                pass
            return result
        if stop_file is not None:
            stop_file.write_text("stop", encoding="utf-8")
        else:
            child.process.send_signal(signal.CTRL_BREAK_EVENT)
        result["graceful_stop_requested"] = True
        try:
            child.process.wait(timeout=graceful_timeout)
        except subprocess.TimeoutExpired:
            child.process.terminate()
            result["forced_termination"] = True
            try:
                forced_timeout = (
                    budget.constrain(
                        f"{effective_stage}_forced",
                        FORCED_STOP_TIMEOUT_SECONDS,
                    )
                    if budget is not None
                    else FORCED_STOP_TIMEOUT_SECONDS
                )
                child.process.wait(timeout=forced_timeout)
            except (subprocess.TimeoutExpired, HarnessDeadlineExceeded):
                pass
    result["exit_code"] = child.process.poll()
    result["still_running"] = child.process.poll() is None
    result["graceful_exit"] = bool(
        result["graceful_stop_requested"]
        and not result["forced_termination"]
        and result["exit_code"] == 0
    )
    try:
        child.log_handle.close()
    except OSError:
        pass
    return result


def evaluate_cleanup(process_results: list[dict[str, Any]]) -> dict[str, Any]:
    remaining = [
        {"name": item["name"], "pid": item["pid"]}
        for item in process_results
        if item.get("still_running")
    ]
    all_stopped = not remaining
    all_graceful = all(item.get("graceful_exit") for item in process_results)
    return {
        "all_stopped": all_stopped,
        "all_graceful": all_graceful,
        "remaining_processes": remaining,
        "safe_to_remove_root": bool(all_stopped and all_graceful),
    }


def wait_supervisor_ready(
    layout: RunLayout,
    children: list[ChildProcess],
    budget: TimeBudget,
) -> str:
    from backend.process.ipc import SupervisorClient

    client = SupervisorClient(
        layout.pipe_name,
        worker_id="e2e-harness-health",
        instance_id=str(uuid4()),
        process_id=os.getpid(),
        connect_retries=1,
        connect_backoff=0.05,
    )

    def ready():
        try:
            return client.health()
        except Exception:
            return None

    state = _wait_for(
        lambda: ready() == "READY",
        timeout=SUPERVISOR_TIMEOUT_SECONDS,
        label="Supervisor READY",
        children=children,
        budget=budget,
        stage="supervisor_ready",
    )
    return "READY" if state else "UNKNOWN"


def wait_worker_registered(
    layout: RunLayout,
    worker: ChildProcess,
    budget: TimeBudget,
) -> dict[str, Any]:
    from sqlalchemy import select

    from backend.storage.models import Worker

    from_db_factory = _database_factory(
        layout,
        budget,
        stage="worker_registration",
    )

    def registered():
        with from_db_factory() as db:
            record = db.scalar(
                select(Worker).where(
                    Worker.worker_id == layout.worker_id,
                    Worker.process_id == worker.process.pid,
                )
            )
            if record is None or record.status != "idle" or record.current_task_id:
                return None
            return {
                "instance_id": str(record.instance_id),
                "status": record.status,
                "current_task_id": (
                    str(record.current_task_id)
                    if record.current_task_id is not None
                    else None
                ),
            }

    try:
        return _wait_for(
            registered,
            timeout=WORKER_TIMEOUT_SECONDS,
            label="Worker registration",
            children=[worker],
            budget=budget,
            stage="worker_registration",
        )
    finally:
        from_db_factory.kw["bind"].dispose()


def wait_api_ready(
    api_base_url: str,
    children: list[ChildProcess],
    budget: TimeBudget,
) -> None:
    def healthy():
        try:
            payload = _json_request(
                "GET",
                f"{api_base_url}/health",
                budget=budget,
                stage="api_health",
            )
            return payload == {"status": "ok"}
        except Exception:
            return False

    _wait_for(
        healthy,
        timeout=API_TIMEOUT_SECONDS,
        label="FastAPI health",
        children=children,
        budget=budget,
        stage="api_health",
    )


def create_approved_task_via_api(
    api_base_url: str,
    layout: RunLayout,
    budget: TimeBudget,
) -> dict[str, str]:
    me = _json_request(
        "GET",
        f"{api_base_url}/api/auth/me",
        budget=budget,
        stage="api_auth_me",
    )
    csrf = str(me["csrf_token"])
    common = {"csrf_token": csrf, "origin": api_base_url}
    project = _json_request(
        "POST",
        f"{api_base_url}/api/projects",
        payload={
            "name": f"three-process-{uuid4().hex[:8]}",
            "root_path": str(layout.project_root),
            "project_type": "existing",
            "description": "Disposable three-process E2E project",
        },
        **common,
        budget=budget,
        stage="api_create_project",
    )
    remote_session = _json_request(
        "POST",
        f"{api_base_url}/api/sessions",
        payload={"project_id": project["id"], "title": "Three Process E2E"},
        **common,
        budget=budget,
        stage="api_create_session",
    )
    task = _json_request(
        "POST",
        f"{api_base_url}/api/tasks",
        payload={
            "project_id": project["id"],
            "session_id": remote_session["id"],
            "agent_type": "codex",
            "task_type": "agent_task",
            "description": (
                f"Reply with exactly {EXPECTED_MARKER} and nothing else. "
                "Do not use tools or modify files."
            ),
            "priority": 5,
            "timeout_seconds": 60,
            "validation": {
                "version": 1,
                "mode": "all",
                "rules": [
                    {
                        "id": "three-process-marker",
                        "type": "contains",
                        "value": EXPECTED_MARKER,
                        "case_sensitive": True,
                        "normalize_whitespace": True,
                    }
                ],
            },
        },
        **common,
        budget=budget,
        stage="api_create_task",
    )
    approvals = _json_request(
        "GET",
        f"{api_base_url}/api/approvals?status=pending&offset=0&limit=50",
        budget=budget,
        stage="api_pending_approvals",
    )
    approval = next(
        (item for item in approvals if item["task_id"] == task["id"]),
        None,
    )
    if approval is None:
        raise RuntimeError("Created Generic Codex task has no pending owner approval")
    approved = _json_request(
        "POST",
        f"{api_base_url}/api/approvals/{approval['id']}/approve",
        payload={"reason": "Offline three-process E2E approval"},
        **common,
        budget=budget,
        stage="api_approve_task",
    )
    if approved.get("status") != "approved":
        raise RuntimeError("Owner approval was not persisted")
    return {
        "csrf_token": csrf,
        "project_id": str(project["id"]),
        "session_id": str(remote_session["id"]),
        "task_id": str(task["id"]),
        "approval_id": str(approval["id"]),
    }


def wait_task_terminal_via_api(
    api_base_url: str,
    task_id: str,
    budget: TimeBudget,
) -> dict[str, Any]:
    terminal = {"succeeded", "failed", "cancelled", "timed_out", "interrupted"}

    def terminal_task():
        task = _json_request(
            "GET",
            f"{api_base_url}/api/tasks/{task_id}",
            budget=budget,
            stage="task_terminal",
        )
        return task if task["status"] in terminal else None

    return _wait_for(
        terminal_task,
        timeout=TASK_TIMEOUT_SECONDS,
        label="Task terminal state",
        budget=budget,
        stage="task_terminal",
    )


def create_harness_engine(
    layout: RunLayout,
    budget: TimeBudget,
    *,
    stage: str,
    engine_factory: Callable[..., Any] | None = None,
):
    from sqlalchemy import create_engine, event

    factory = engine_factory or create_engine
    engine = factory(
        f"sqlite:///{layout.database.as_posix()}",
        connect_args={"check_same_thread": False},
    )
    busy_controller = SqliteBusyTimeoutController(budget)

    @event.listens_for(engine, "connect")
    def configure_sqlite(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")
        busy_controller.configure(connection, stage=stage)

    @event.listens_for(engine, "checkout")
    def configure_checkout(dbapi_connection, _record, _proxy):
        busy_controller.configure(dbapi_connection, stage=stage)

    @event.listens_for(engine, "before_cursor_execute")
    def enforce_sqlite_deadline(
        _connection,
        cursor,
        _statement,
        _parameters,
        _context,
        _executemany,
    ):
        busy_controller.configure(cursor, stage=stage)
        if busy_controller.budget.remaining() <= 0:
            raise busy_controller.budget.mark_exhausted(stage)

    return engine


def _database_factory(
    layout: RunLayout,
    budget: TimeBudget,
    *,
    stage: str,
):
    from sqlalchemy.orm import sessionmaker

    engine = create_harness_engine(
        layout,
        budget,
        stage=stage,
    )
    return sessionmaker(bind=engine, expire_on_commit=False, autoflush=False)


def collect_database_evidence(
    layout: RunLayout,
    task_id: str,
    session_id: str,
    budget: TimeBudget,
) -> dict[str, Any]:
    from sqlalchemy import select
    from backend.process.identity import process_identity_matches
    from backend.process.supervisor import ProcessSupervisor
    from backend.storage.models import (
        AgentSession,
        Task,
        TaskEvent,
        Worker,
    )
    from uuid import UUID

    factory = _database_factory(
        layout,
        budget,
        stage="database_evidence",
    )
    with factory() as db:
        task = db.get(Task, UUID(task_id))
        events = list(
            db.scalars(
                select(TaskEvent)
                .where(TaskEvent.task_id == UUID(task_id))
                .order_by(TaskEvent.sequence)
            )
        )
        agent_session = db.scalar(
            select(AgentSession).where(
                AgentSession.session_id == UUID(session_id),
                AgentSession.agent_type == "codex",
            )
        )
        worker = db.scalar(
            select(Worker).where(Worker.worker_id == layout.worker_id)
        )
        execution_event = next(
            (event for event in events if event.event_type == "execution.created"),
            None,
        )
        metadata = execution_event.metadata_json if execution_event else None
        execution_id = metadata.get("execution_id") if isinstance(metadata, dict) else None
        job_id = metadata.get("job_id") if isinstance(metadata, dict) else None

    started_event = next(
        (event for event in events if event.event_type == "process.started"),
        None,
    )
    started_metadata = (
        started_event.metadata_json if started_event is not None else None
    )
    started_pid = (
        started_metadata.get("pid")
        if isinstance(started_metadata, dict)
        else None
    )
    started_at_raw = (
        started_metadata.get("process_started_at")
        if isinstance(started_metadata, dict)
        else None
    )
    from datetime import datetime

    started_at = (
        datetime.fromisoformat(started_at_raw)
        if isinstance(started_at_raw, str)
        else None
    )
    pid_alive_after = (
        process_identity_matches(int(started_pid), started_at)
        if started_pid is not None and started_at is not None
        else None
    )

    job_active_processes: int | None
    if job_id:
        try:
            job_active_processes = ProcessSupervisor.recover_named_job(
                f"Global\\RemoteAgent.{job_id}",
                terminate=False,
            )
        except OSError as exc:
            job_active_processes = 0 if getattr(exc, "winerror", None) == 2 else None
    else:
        job_active_processes = None

    event_rows = [
        {
            "sequence": event.sequence,
            "event_type": event.event_type,
            "metadata_keys": (
                sorted(event.metadata_json)
                if isinstance(event.metadata_json, dict)
                else []
            ),
        }
        for event in events
    ]
    result = {
        "task": {
            "status": task.status if task else None,
            "result_summary": task.result_summary if task else None,
            "error_message": task.error_message if task else None,
            "exit_code": task.exit_code if task else None,
        },
        "events": event_rows,
        "event_types": [event.event_type for event in events],
        "execution_id": execution_id,
        "job_id": job_id,
        "agent_session": (
            {
                "id": str(agent_session.id),
                "native_session_id": agent_session.native_session_id,
                "status": agent_session.status,
                "working_directory": agent_session.working_directory,
            }
            if agent_session
            else None
        ),
        "worker": (
            {
                "worker_id": worker.worker_id,
                "status": worker.status,
                "current_task_id": (
                    str(worker.current_task_id)
                    if worker.current_task_id is not None
                    else None
                ),
            }
            if worker
            else None
        ),
        "process_started_pid": started_pid,
        "process_started_pid_alive_after": pid_alive_after,
        "job_active_processes_after": job_active_processes,
        "stop_confirmed_matches": any(
            event.event_type == "process.stop_confirmed"
            and isinstance(event.metadata_json, dict)
            and event.metadata_json.get("execution_id") == execution_id
            and event.metadata_json.get("job_id") == job_id
            for event in events
        ),
    }
    factory.kw["bind"].dispose()
    return result


def validate_event_chain(event_types: list[str]) -> dict[str, Any]:
    required = [
        "task.created",
        "task.policy_decision",
        "task.approval_requested",
        "task.approval_approved",
        "task.queued",
        "task.started",
        "execution.created",
        "process.start_requested",
        "process.job_created",
        "process.started",
        "agent.session",
        "agent.output",
        "turn.completed",
        "process.stop_confirmed",
        "task.execution_result",
        "task.validation_report",
        "task.succeeded",
    ]
    missing = [name for name in required if name not in event_types]
    positions = {
        name: event_types.index(name) if name in event_types else None
        for name in required
    }
    ordered_pairs = [
        ("task.started", "execution.created"),
        ("execution.created", "process.start_requested"),
        ("process.start_requested", "process.job_created"),
        ("process.job_created", "process.started"),
        ("process.started", "agent.session"),
        ("agent.output", "turn.completed"),
        ("process.started", "process.stop_confirmed"),
        ("process.stop_confirmed", "task.execution_result"),
        ("task.execution_result", "task.validation_report"),
        ("task.validation_report", "task.succeeded"),
    ]
    order_failures = [
        {"before": left, "after": right}
        for left, right in ordered_pairs
        if positions[left] is None
        or positions[right] is None
        or positions[left] >= positions[right]
    ]
    return {
        "required": required,
        "missing": missing,
        "order_failures": order_failures,
        "passed": not missing and not order_failures,
    }


def validate_provider_summary(summary: dict[str, Any]) -> dict[str, Any]:
    checks = {
        "one_request": summary.get("request_count") == 1,
        "auth_matched": summary.get("auth_match_count") == 1,
        "tools_empty": bool(
            summary.get("tool_declaration_observed")
            and not summary.get("tool_names")
        ),
        "no_tool_calls": summary.get("tool_call_count") == 0,
        "direct_text": summary.get("behavior") == "direct_text",
    }
    return {"checks": checks, "passed": all(checks.values())}


def classify_process_exit(outcome: dict[str, Any]) -> str:
    if outcome.get("still_running"):
        return "still_running"
    if outcome.get("forced_termination"):
        return "forced_termination"
    if outcome.get("exit_code") == 0:
        return "normal"
    return "abnormal_exit"


def finalize_evidence_and_cleanup(
    layout: RunLayout,
    evidence: dict[str, Any],
    *,
    pass_status: bool,
    keep_evidence: bool,
    cleanup_func: Callable[[Path], None] = cleanup_run_root,
    evidence_writer: Callable[[Path, dict[str, Any]], None] | None = None,
) -> dict[str, Any]:
    writer = evidence_writer or (
        lambda path, payload: path.write_text(
            json.dumps(payload, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
    )
    evidence_path = layout.evidence_root / "three-process-evidence.json"
    cleanup_requested = not keep_evidence
    cleanup_started = False
    cleanup_completed = False
    cleanup_error: str | None = None
    temporary_root_removed = False
    evidence_write_error: str | None = None

    evidence.update(
        {
            "run_id": layout.run_id,
            "temporary_root": str(layout.root),
            "evidence_root": str(layout.evidence_root),
            "evidence_path": str(evidence_path),
            "cleanup_requested": cleanup_requested,
            "cleanup_started": False,
            "cleanup_completed": False,
            "cleanup_error": None,
            "temporary_root_removed": False,
            "status": "PENDING",
            "final_status": "PENDING",
        }
    )
    try:
        _validate_evidence_directory(
            layout.evidence_root,
            layout.evidence_identity,
        )
        writer(evidence_path, evidence)
    except Exception as exc:
        evidence_write_error = f"{type(exc).__name__}: {exc}"
        evidence["evidence_write_error"] = evidence_write_error
        evidence["status"] = "FAIL"
        evidence["final_status"] = "FAIL"
        return evidence

    cleanup = evidence.get("cleanup", {})
    if (
        cleanup_requested
        and pass_status
        and cleanup.get("safe_to_remove_root")
    ):
        cleanup_started = True
        evidence["cleanup_started"] = True
        try:
            cleanup_func(layout.root)
            cleanup_completed = not layout.root.exists()
            temporary_root_removed = cleanup_completed
            if not cleanup_completed:
                cleanup_error = "Cleanup function returned while temporary root still exists"
        except Exception as exc:
            cleanup_error = f"{type(exc).__name__}: {exc}"

    remaining_processes = list(cleanup.get("remaining_processes") or [])
    remaining_resources = {
        "processes": remaining_processes,
        "temporary_root": (
            str(layout.root) if layout.root.exists() else None
        ),
        "evidence_root": (
            str(layout.evidence_root)
            if os.path.lexists(layout.evidence_root)
            else None
        ),
    }
    final_status = (
        "PASS"
        if bool(
            pass_status
            and not cleanup_error
            and (not cleanup_requested or temporary_root_removed)
            and not remaining_processes
        )
        else "FAIL"
    )
    evidence.update(
        {
            "cleanup_started": cleanup_started,
            "cleanup_completed": cleanup_completed,
            "cleanup_error": cleanup_error,
            "temporary_root_removed": temporary_root_removed,
            "remaining_resources": remaining_resources,
            "status": final_status,
            "final_status": final_status,
        }
    )
    try:
        _validate_evidence_directory(
            layout.evidence_root,
            layout.evidence_identity,
        )
        writer(evidence_path, evidence)
    except Exception as exc:
        evidence["evidence_write_error"] = f"{type(exc).__name__}: {exc}"
        evidence["status"] = "FAIL"
        evidence["final_status"] = "FAIL"
    return evidence


def _run_worker_process() -> None:
    secret = os.environ.pop(SYNTHETIC_SECRET_ENV, None)
    if not secret:
        raise RuntimeError("Missing synthetic E2E credential")

    from backend.adapters import codex_provider
    from backend.security.credential_store import InMemoryCredentialStore

    store = InMemoryCredentialStore(
        {"RemoteAgent/Codex/deepseek": secret}
    )
    codex_provider.get_credential_store = lambda: store
    from backend.workers.main import main as worker_main

    worker_main()


def _run_api_process(port: int) -> None:
    import threading

    import uvicorn

    stop_file = Path(os.environ.pop(API_STOP_FILE_ENV))
    config = uvicorn.Config(
        "backend.main:app",
        host="127.0.0.1",
        port=port,
        log_level="warning",
    )
    server = uvicorn.Server(config)

    def request_stop() -> None:
        while not server.should_exit:
            if stop_file.exists():
                server.should_exit = True
                return
            time.sleep(0.05)

    watchdog = threading.Thread(
        target=request_stop,
        name="e2e-api-stop-watch",
        daemon=True,
    )
    watchdog.start()
    server.run()


def run_three_process_e2e(
    *,
    cli_version: str = "0.164.0",
    keep_evidence: bool = True,
    monotonic: Callable[[], float] = time.monotonic,
    cleanup_func: Callable[[Path], None] = cleanup_run_root,
    layout_factory: Callable[[], RunLayout] = create_run_layout,
) -> dict[str, Any]:
    budget = TimeBudget(
        OVERALL_TIMEOUT_SECONDS,
        clock=monotonic,
    )
    failure_stage = "preflight"
    if cli_version != "0.164.0":
        raise ValueError("Three-process Mock Provider harness requires Codex CLI 0.164.0")
    if package_version(CLI_SPECS[cli_version]) != cli_version:
        raise RuntimeError("Codex CLI package version does not match 0.164.0")

    try:
        layout = layout_factory()
    except HarnessInitializationError as exc:
        return {
            "harness": "batch-4d-2-b-offline-three-process",
            "real_provider_called": False,
            "cli_version": cli_version,
            "status": "FAIL",
            "final_status": "FAIL",
            "failure_stage": f"initialization:{exc.stage}",
            "initialization_error": str(exc),
            "evidence_initialized": False,
            "residual_paths": exc.residual_paths,
            "overall_timeout_seconds": OVERALL_TIMEOUT_SECONDS,
            "elapsed_seconds": round(budget.elapsed(), 6),
            "deadline_exceeded": budget.exhausted,
            "child_processes_started": False,
            "errors": [f"{type(exc).__name__}: {exc}"],
        }
    fixture = layout.project_root / "README.txt"
    fixture.write_text(
        "Disposable three-process E2E project. Do not modify.\n",
        encoding="utf-8",
    )
    fingerprint_before = project_fingerprint(layout.project_root)
    provider = MockResponsesProvider(
        tool_command="",
        tool_workdir=str(layout.project_root),
        expected_secret=SYNTHETIC_SECRET,
        model=MOCK_MODEL,
        behavior="direct_text",
        final_text=EXPECTED_MARKER,
    )
    children: dict[str, ChildProcess] = {}
    cleanup_results: list[dict[str, Any]] = []
    errors: list[str] = []
    evidence: dict[str, Any] = {
        "harness": "batch-4d-2-b-offline-three-process",
        "run_id": layout.run_id,
        "real_provider_called": False,
        "cli_version": cli_version,
        "run_root": str(layout.root),
        "temporary_root": str(layout.root),
        "evidence_root": str(layout.evidence_root),
        "database": str(layout.database),
        "pipe_name": layout.pipe_name,
        "worker_id": layout.worker_id,
        "mock_provider": "loopback-only",
    }
    task_succeeded = False
    task_identifiers: dict[str, str] = {}
    try:
        failure_stage = "database_migration"
        env_base_user_id = str(uuid4())
        setup_env = process_environment(
            layout,
            role="migration",
            user_id=env_base_user_id,
            api_base_url="http://127.0.0.1:9",
        )
        run_database_migrations(layout, setup_env, budget)
        failure_stage = "seed_development_user"
        _database_url, user_id = seed_development_user(layout, budget)
        failure_stage = "mock_provider_start"
        provider.start()
        config_path = write_e1_precondition_config(
            layout.codex_home,
            provider.base_url,
        )
        config_evidence = read_e1_precondition_config_evidence(config_path)
        evidence["config"] = config_evidence
        if (
            config_evidence["provider_base_url"] != provider.base_url
            or config_evidence["windows_sandbox"] != "mxc"
            or config_evidence["request_max_retries"] != 0
            or config_evidence["stream_max_retries"] != 0
            or config_evidence["web_search"] != "disabled"
        ):
            raise RuntimeError("Generated Mock Provider config failed isolation validation")

        api_port = reserve_loopback_port()
        api_base_url = f"http://127.0.0.1:{api_port}"
        failure_stage = "process_environment"
        supervisor_env = process_environment(
            layout,
            role="supervisor",
            user_id=user_id,
            api_base_url=api_base_url,
        )
        worker_env = process_environment(
            layout,
            role="worker",
            user_id=user_id,
            api_base_url=api_base_url,
        )
        api_env = process_environment(
            layout,
            role="api",
            user_id=user_id,
            api_base_url=api_base_url,
        )

        failure_stage = "supervisor_start"
        children["supervisor"] = _spawn_child(
            "supervisor",
            [sys.executable, "-m", "backend.process.supervisor_main"],
            env=supervisor_env,
            layout=layout,
        )
        supervisor_state = wait_supervisor_ready(
            layout,
            [children["supervisor"]],
            budget,
        )

        failure_stage = "worker_start"
        children["worker"] = _spawn_child(
            "worker",
            [sys.executable, str(Path(__file__).resolve()), "--worker-process"],
            env=worker_env,
            layout=layout,
        )
        worker_registration = wait_worker_registered(
            layout,
            children["worker"],
            budget,
        )

        failure_stage = "api_start"
        children["api"] = _spawn_child(
            "api",
            [
                sys.executable,
                str(Path(__file__).resolve()),
                "--api-process",
                "--port",
                str(api_port),
            ],
            env=api_env,
            layout=layout,
        )
        wait_api_ready(api_base_url, [children["api"]], budget)

        pids = {name: child.process.pid for name, child in children.items()}
        if len(set(pids.values())) != len(pids):
            raise RuntimeError("FastAPI, Worker, and Supervisor must have distinct PIDs")
        evidence.update(
            {
                "pids": pids,
                "supervisor_state": supervisor_state,
                "worker_registration": worker_registration,
                "api_health_url": f"{api_base_url}/health",
            }
        )

        failure_stage = "api_task_create_and_approve"
        task_identifiers = create_approved_task_via_api(
            api_base_url,
            layout,
            budget,
        )
        failure_stage = "task_terminal"
        final_api_task = wait_task_terminal_via_api(
            api_base_url,
            task_identifiers["task_id"],
            budget,
        )
        failure_stage = "database_evidence"
        evidence["api_terminal_task"] = {
            "status": final_api_task["status"],
            "result_summary": final_api_task.get("result_summary"),
            "error_message": final_api_task.get("error_message"),
            "exit_code": final_api_task.get("exit_code"),
        }
        database_evidence = collect_database_evidence(
            layout,
            task_identifiers["task_id"],
            task_identifiers["session_id"],
            budget,
        )
        evidence["database"] = database_evidence
        event_validation = validate_event_chain(database_evidence["event_types"])
        provider_summary = provider.summary()
        provider_validation = validate_provider_summary(provider_summary)
        fingerprint_after = project_fingerprint(layout.project_root)
        evidence["event_validation"] = event_validation
        evidence["provider_summary"] = {
            "request_count": provider_summary["request_count"],
            "auth_match_count": provider_summary["auth_match_count"],
            "tool_declaration_observed": provider_summary[
                "tool_declaration_observed"
            ],
            "tool_names": provider_summary["tool_names"],
            "tool_call_count": provider_summary["tool_call_count"],
            "behavior": provider_summary["behavior"],
        }
        evidence["provider_validation"] = provider_validation
        evidence["project_fingerprint_before"] = fingerprint_before
        evidence["project_fingerprint_after"] = fingerprint_after
        evidence["project_unchanged"] = fingerprint_before == fingerprint_after

        task = database_evidence["task"]
        agent_session = database_evidence["agent_session"]
        worker = database_evidence["worker"]
        task_succeeded = bool(
            final_api_task["status"] == "succeeded"
            and task["status"] == "succeeded"
            and EXPECTED_MARKER in (task["result_summary"] or "")
            and database_evidence["stop_confirmed_matches"]
            and database_evidence["job_active_processes_after"] == 0
            and database_evidence["process_started_pid_alive_after"] is False
            and agent_session
            and agent_session["native_session_id"]
            and worker
            and worker["status"] == "idle"
            and worker["current_task_id"] is None
            and event_validation["passed"]
            and provider_validation["passed"]
            and evidence["project_unchanged"]
        )
        if not task_succeeded:
            errors.append("Three-process task acceptance checks did not all pass")
    except HarnessDeadlineExceeded as exc:
        failure_stage = exc.stage
        budget.exhausted = True
        budget.exhausted_stage = exc.stage
        errors.append(f"HarnessDeadlineExceeded: {exc}")
    except Exception as exc:
        if budget.remaining() <= 0:
            budget.exhausted = True
            budget.exhausted_stage = failure_stage
            failure_stage = budget.exhausted_stage
        errors.append(f"{type(exc).__name__}: {exc}")
    finally:
        cleanup_budget = TimeBudget(
            CLEANUP_TIMEOUT_SECONDS,
            clock=monotonic,
        )
        try:
            provider.stop()
        except Exception as exc:
            errors.append(f"Mock Provider cleanup failed: {type(exc).__name__}: {exc}")
        for role in ("api", "worker", "supervisor"):
            child = children.get(role)
            if child is not None:
                cleanup_results.append(
                    _stop_child(
                        child,
                        STOP_TIMEOUT_SECONDS,
                        stop_file=(
                            layout.logs / "api.stop" if role == "api" else None
                        ),
                        budget=cleanup_budget,
                        stage=f"cleanup_{role}",
                    )
                )
        cleanup = evaluate_cleanup(cleanup_results)
        secret_files = files_containing_secret(layout.root, SYNTHETIC_SECRET)
        evidence["cleanup"] = {
            "processes": [
                {**item, "classification": classify_process_exit(item)}
                for item in cleanup_results
            ],
            **cleanup,
            "budget_seconds": CLEANUP_TIMEOUT_SECONDS,
            "elapsed_seconds": cleanup_budget.elapsed(),
            "deadline_exceeded": cleanup_budget.exhausted,
            "exhausted_stage": cleanup_budget.exhausted_stage,
        }
        evidence["synthetic_secret_scan"] = {
            "files_containing_secret": secret_files,
            "secret_absent": not secret_files,
        }
        provider_summary = provider.summary()
        evidence["provider_request_count"] = provider_summary["request_count"]
        if provider_summary["request_count"] != 1:
            errors.append(
                f"Expected exactly one Mock Provider request, got {provider_summary['request_count']}"
            )

    pass_status = bool(
        not errors
        and not budget.exhausted
        and task_succeeded
        and evidence.get("cleanup", {}).get("all_stopped")
        and evidence.get("cleanup", {}).get("all_graceful")
        and not cleanup_budget.exhausted
        and evidence.get("synthetic_secret_scan", {}).get("secret_absent")
    )
    evidence["status"] = "PASS" if pass_status else "FAIL"
    evidence["errors"] = errors
    evidence["overall_timeout_seconds"] = OVERALL_TIMEOUT_SECONDS
    evidence["elapsed_seconds"] = round(budget.elapsed(), 6)
    evidence["deadline_exceeded"] = budget.exhausted
    evidence["failure_stage"] = (
        budget.exhausted_stage
        if budget.exhausted
        else (failure_stage if errors else None)
    )
    evidence["cleanup_budget_seconds"] = CLEANUP_TIMEOUT_SECONDS
    evidence["cleanup_elapsed_seconds"] = round(cleanup_budget.elapsed(), 6)
    evidence["cleanup_deadline_exceeded"] = cleanup_budget.exhausted
    evidence["kept_for_evidence"] = bool(not pass_status or keep_evidence)
    return finalize_evidence_and_cleanup(
        layout,
        evidence,
        pass_status=pass_status,
        keep_evidence=keep_evidence,
        cleanup_func=cleanup_func,
    )


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Offline three-process RemoteAgent + Codex CLI/Mock Provider E2E"
    )
    parser.add_argument("--worker-process", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--api-process", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--port", type=int, default=0)
    parser.add_argument(
        "--keep-evidence",
        dest="keep_evidence",
        action="store_true",
        help="Retain the isolated evidence directory (default)",
    )
    parser.add_argument(
        "--cleanup",
        dest="keep_evidence",
        action="store_false",
        help="Remove the isolated evidence directory after a fully successful run",
    )
    parser.set_defaults(keep_evidence=True)
    args = parser.parse_args()
    if args.worker_process:
        _run_worker_process()
        return 0
    if args.api_process:
        if not args.port:
            raise RuntimeError("API process requires --port")
        _run_api_process(args.port)
        return 0
    evidence = run_three_process_e2e(keep_evidence=args.keep_evidence)
    print(json.dumps(evidence, ensure_ascii=False, indent=2))
    return 0 if evidence["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
