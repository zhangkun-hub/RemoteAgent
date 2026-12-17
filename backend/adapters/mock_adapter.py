"""Deterministic, non-shell adapter used to validate Worker behavior."""

import json
import time
from collections.abc import Callable

from backend.adapters.base import AdapterResult, TaskCancelled, TaskInput, TaskTimedOut
from backend.process.supervisor import ProcessSupervisor


class MockAdapter:
    def __init__(self, *, progress_interval: float = 1.0, poll_interval: float = 0.05):
        self.progress_interval = progress_interval
        self.poll_interval = poll_interval

    def execute(
        self,
        task: TaskInput,
        *,
        emit: Callable[[str, str | None, dict | None], None],
        cancellation_requested: Callable[[], bool],
        process_supervisor: ProcessSupervisor,
    ) -> AdapterResult:
        options = self._options(task.description)
        mode = options.get("mode", "success")
        duration = options.get("duration_seconds", 0)
        message = str(options.get("message", "Mock task completed"))
        if mode not in {"success", "delay", "failure", "timeout", "exception"}:
            raise ValueError(f"Unsupported mock mode: {mode}")
        if not isinstance(duration, (int, float)) or not 0 <= duration <= 3600:
            raise ValueError("Mock duration_seconds must be between 0 and 3600")

        started = time.monotonic()
        next_progress = started + self.progress_interval
        deadline = started + task.timeout_seconds if task.timeout_seconds is not None else None
        while time.monotonic() - started < duration:
            if cancellation_requested():
                raise TaskCancelled("Mock execution stopped after cancellation")
            now = time.monotonic()
            if deadline is not None and now >= deadline:
                raise TaskTimedOut("Mock execution stopped after timeout")
            if now >= next_progress:
                percent = min(99, int((now - started) / duration * 100))
                emit("task.progress", None, {"progress": percent})
                next_progress = now + self.progress_interval
            wait_for = min(self.poll_interval, duration - (now - started))
            if deadline is not None:
                wait_for = min(wait_for, max(0, deadline - now))
            time.sleep(max(0, wait_for))

        if cancellation_requested():
            raise TaskCancelled("Mock execution stopped after cancellation")
        if deadline is not None and time.monotonic() >= deadline:
            raise TaskTimedOut("Mock execution stopped after timeout")
        if mode == "timeout":
            raise TaskTimedOut(message)
        if mode == "exception":
            raise RuntimeError(message)
        if mode == "failure":
            return AdapterResult(False, message, exit_code=1, error_message=message)
        emit("task.progress", None, {"progress": 100})
        return AdapterResult(True, message, exit_code=0)

    @staticmethod
    def _options(description: str) -> dict:
        try:
            value = json.loads(description)
        except (json.JSONDecodeError, TypeError):
            return {}
        return value if isinstance(value, dict) else {}
