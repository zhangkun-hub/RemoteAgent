"""Core Connector runtime state machine and generation lifecycle."""

from __future__ import annotations

import asyncio
from collections import deque
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from enum import StrEnum
import logging
import math
from typing import Any, Protocol
from uuid import UUID

from backend.channels.wecom_client import (
    WeComClientFactory,
    WeComClientHandle,
    WeComClientSetupError,
)
from backend.channels.inbox_runner import (
    InboxRunner,
    InboundConnectionToken,
)
from backend.channels.inbound_staging import (
    InboundStagingQueue,
    StagedInboundFrame,
    StagingState,
    decode_staged_frame,
)
from backend.channels.wecom_sender import WeComSdkSender


logger = logging.getLogger(__name__)


class ConnectorState(StrEnum):
    STARTING = "STARTING"
    INITIALIZING = "INITIALIZING"
    CONNECTING = "CONNECTING"
    RUNNING = "RUNNING"
    RESET_REQUIRED = "RESET_REQUIRED"
    STOPPING = "STOPPING"
    STOPPED = "STOPPED"
    FAILED = "FAILED"


RESET_FAULT_CODES = frozenset(
    {
        "authentication_failure",
        "authentication_timeout",
        "connection_failed",
        "connection_lost",
        "connection_unhealthy",
        "disconnected",
        "heartbeat_timeout",
        "outbox_runner_stopped",
        "sdk_error",
        "sdk_retry_suppressed",
        "transport_reset_required",
    }
)

_STAGING_BUSINESS_REJECTION_CODES = frozenset(
    {
        "bot_mismatch",
        "invalid_command",
        "invalid_frame",
        "invalid_message_id",
        "invalid_sender",
        "invalid_text",
        "unsupported_chat_type",
        "unsupported_command",
        "unsupported_message_type",
    }
)

_TERMINAL_STATES = frozenset({ConnectorState.STOPPED, ConnectorState.FAILED})
_STARTUP_RECOVERY_BATCH_LIMIT = 100
_ALLOWED_TRANSITIONS = {
    ConnectorState.STARTING: {
        ConnectorState.INITIALIZING,
        ConnectorState.STOPPING,
        ConnectorState.FAILED,
    },
    ConnectorState.INITIALIZING: {
        ConnectorState.CONNECTING,
        ConnectorState.STOPPING,
        ConnectorState.FAILED,
    },
    ConnectorState.CONNECTING: {
        ConnectorState.RUNNING,
        ConnectorState.RESET_REQUIRED,
        ConnectorState.STOPPING,
        ConnectorState.FAILED,
    },
    ConnectorState.RUNNING: {
        ConnectorState.RESET_REQUIRED,
        ConnectorState.STOPPING,
        ConnectorState.FAILED,
    },
    ConnectorState.RESET_REQUIRED: {
        ConnectorState.INITIALIZING,
        ConnectorState.STOPPING,
        ConnectorState.FAILED,
    },
    ConnectorState.STOPPING: {
        ConnectorState.STOPPED,
        ConnectorState.FAILED,
    },
    ConnectorState.STOPPED: set(),
    ConnectorState.FAILED: set(),
}


class OutboxRunnerLike(Protocol):
    def request_stop(self) -> None: ...

    async def shutdown(self) -> None: ...

    async def run_forever(self) -> None: ...


@dataclass(frozen=True, slots=True, repr=False)
class GenerationCallbacks:
    generation: int
    staging: InboundStagingQueue
    _request_reset: Callable[[str], None]

    def __repr__(self) -> str:
        return f"GenerationCallbacks(generation={self.generation})"

    def request_reset(self, fault_code: str) -> None:
        self._request_reset(fault_code)

    def _message_text(self, frame: object) -> None:
        self.staging.offer(frame)

    def configure_client(self, client: Any) -> None:
        client.on("message.text", self._message_text)
        client.on(
            "disconnected",
            lambda *_args: self.request_reset("disconnected"),
        )
        client.on(
            "error",
            lambda *_args: self.request_reset("sdk_error"),
        )
        client.on(
            "reconnecting",
            lambda *_args: self.request_reset("sdk_error"),
        )


@dataclass
class _ConnectionGeneration:
    generation: int
    staging: InboundStagingQueue
    callbacks: GenerationCallbacks
    factory: WeComClientFactory | None = None
    handle: WeComClientHandle | None = None
    inbox_token: InboundConnectionToken | None = None
    inbox_task: asyncio.Task[Any] | None = None
    sender: WeComSdkSender | None = None
    outbox_runner: OutboxRunnerLike | None = None
    outbox_task: asyncio.Task[Any] | None = None
    outbox_error: BaseException | None = None
    factory_task: asyncio.Task[WeComClientHandle] | None = None
    factory_cancel_requested: bool = False
    close_task: asyncio.Task[bool] | None = None
    fault_code: str | None = None
    internal_error: BaseException | None = None
    inbox_error: BaseException | None = None
    accepting_callbacks: bool = True
    staging_remainder: tuple[StagedInboundFrame, ...] = ()
    staging_remaining: deque[StagedInboundFrame] = field(
        default_factory=deque
    )
    staging_deadline: float | None = None
    inbox_closing: bool = False
    cleanup_deadline: float | None = None
    cleanup_failure_stage: str | None = None


class ConnectorRuntime:
    def __init__(
        self,
        connector_id: UUID,
        *,
        factory_builder: Callable[[GenerationCallbacks], WeComClientFactory],
        outbox_runner_builder: Callable[
            [int, WeComClientHandle, WeComSdkSender],
            OutboxRunnerLike,
        ],
        inbox_runner: InboxRunner | None = None,
        staging_factory: Callable[
            [Callable[[], None]],
            InboundStagingQueue,
        ]
        | None = None,
        sender_builder: Callable[[WeComClientHandle], WeComSdkSender] | None = None,
        reset_backoff_initial: float = 1.0,
        reset_backoff_max: float = 30.0,
        shutdown_timeout_seconds: float = 15.0,
        staging_drain_timeout_seconds: float = 5.0,
        inbox_idle_interval: float = 0.1,
        backoff_sleep: Callable[[float], Awaitable[None]] | None = None,
    ) -> None:
        if not isinstance(connector_id, UUID):
            raise ValueError("connector_id must be a UUID")
        for name, value in (
            ("reset_backoff_initial", reset_backoff_initial),
            ("reset_backoff_max", reset_backoff_max),
            ("shutdown_timeout_seconds", shutdown_timeout_seconds),
            ("staging_drain_timeout_seconds", staging_drain_timeout_seconds),
            ("inbox_idle_interval", inbox_idle_interval),
        ):
            if (
                isinstance(value, bool)
                or not isinstance(value, (int, float))
                or not math.isfinite(float(value))
                or float(value) <= 0
            ):
                raise ValueError(f"{name} must be positive")
        if reset_backoff_max < reset_backoff_initial:
            raise ValueError(
                "reset_backoff_max must be greater than or equal to initial"
            )
        self._connector_id = connector_id
        self._factory_builder = factory_builder
        self._outbox_runner_builder = outbox_runner_builder
        self._inbox_runner = inbox_runner
        self._staging_factory = staging_factory or (
            lambda notify: InboundStagingQueue(notify=notify)
        )
        self._sender_builder = sender_builder or (
            lambda handle: WeComSdkSender(handle.client)
        )
        self._reset_backoff_initial = float(reset_backoff_initial)
        self._reset_backoff_max = float(reset_backoff_max)
        self._shutdown_timeout_seconds = float(shutdown_timeout_seconds)
        self._staging_drain_timeout_seconds = float(
            staging_drain_timeout_seconds
        )
        self._inbox_idle_interval = float(inbox_idle_interval)
        self._backoff_sleep = backoff_sleep

        self._state = ConnectorState.STARTING
        self._state_history = [ConnectorState.STARTING]
        self._started = False
        self._loop: asyncio.AbstractEventLoop | None = None
        self._wakeup = asyncio.Event()
        self._inbox_wakeup = asyncio.Event()
        self._stop_requested = False
        self._inbox_scheduling_enabled = False
        self._active_inbox_generation: _ConnectionGeneration | None = None
        self._generation_counter = 0
        self._current_generation: _ConnectionGeneration | None = None
        self._reset_faults: list[tuple[int, str]] = []
        self._staging_handed_off_count = 0
        self._staging_business_rejected_count = 0
        self._staging_dropped_count = 0
        self._inbox_dropped_count = 0

    @property
    def state(self) -> ConnectorState:
        return self._state

    @property
    def state_history(self) -> tuple[ConnectorState, ...]:
        return tuple(self._state_history)

    @property
    def generation(self) -> int | None:
        if self._current_generation is None:
            return None
        return self._current_generation.generation

    @property
    def reset_faults(self) -> tuple[tuple[int, str], ...]:
        return tuple(self._reset_faults)

    @property
    def staging_dropped_count(self) -> int:
        return self._staging_dropped_count

    @property
    def staging_handed_off_count(self) -> int:
        return self._staging_handed_off_count

    @property
    def staging_business_rejected_count(self) -> int:
        return self._staging_business_rejected_count

    @property
    def inbox_dropped_count(self) -> int:
        return self._inbox_dropped_count

    def _notify_inbound(self) -> None:
        self._signal_loop(self._inbox_wakeup.set)

    def _record_reset_fault(self, generation: _ConnectionGeneration) -> None:
        if generation.fault_code is None:
            return
        record = (generation.generation, generation.fault_code)
        if record not in self._reset_faults:
            self._reset_faults.append(record)

    def _transition(self, next_state: ConnectorState) -> None:
        if next_state == self._state:
            return
        if next_state not in _ALLOWED_TRANSITIONS[self._state]:
            raise RuntimeError(
                f"Invalid connector transition {self._state} -> {next_state}"
            )
        previous_state = self._state
        self._state = next_state
        self._state_history.append(next_state)
        logger.info(
            "connector_state_changed connector_id=%s generation=%s "
            "previous_state=%s state=%s",
            self._connector_id,
            self.generation,
            previous_state.value,
            next_state.value,
        )

    def _log_reconnect_scheduled(
        self,
        generation: int | None,
        retry_attempt: int,
        delay: float,
    ) -> None:
        logger.info(
            "connector_reconnect_scheduled connector_id=%s generation=%s "
            "attempt=%s delay_seconds=%s",
            self._connector_id,
            generation,
            retry_attempt,
            delay,
        )

    def _signal_loop(self, callback: Callable[..., None], *args: Any) -> None:
        loop = self._loop
        if loop is None or loop.is_closed():
            callback(*args)
            return
        loop.call_soon_threadsafe(callback, *args)

    def request_stop(self) -> None:
        self._stop_requested = True
        self._signal_loop(self._wakeup.set)

    def request_reset(self, generation: int, fault_code: str) -> None:
        if fault_code not in RESET_FAULT_CODES:
            raise ValueError("Invalid connector fault code")
        self._signal_loop(self._latch_fault, generation, fault_code)

    def _latch_fault(self, generation: int, fault_code: str) -> None:
        current = self._current_generation
        if (
            self._stop_requested
            or current is None
            or current.generation != generation
            or self._state in _TERMINAL_STATES
            or self._state in {ConnectorState.STOPPING}
        ):
            return
        if current.fault_code is None:
            current.fault_code = fault_code
            logger.warning(
                "connector_fault connector_id=%s generation=%s code=%s",
                self._connector_id,
                generation,
                fault_code,
            )
            self._wakeup.set()

    def _runner_done(
        self,
        generation: _ConnectionGeneration,
        task: asyncio.Task[Any],
    ) -> None:
        try:
            error = task.exception()
        except asyncio.CancelledError:
            error = None
        if error is not None and generation.outbox_error is None:
            generation.outbox_error = error
        if error is not None and generation.internal_error is None:
            generation.internal_error = error
        if (
            self._current_generation is not generation
            or self._state is not ConnectorState.RUNNING
            or self._stop_requested
        ):
            return
        if error is not None:
            generation.internal_error = error
        generation.fault_code = (
            "sdk_error"
            if error is not None
            else "outbox_runner_stopped"
        )
        self._wakeup.set()

    @staticmethod
    def _client_connected(handle: WeComClientHandle) -> bool:
        try:
            return bool(handle.client.is_connected)
        except Exception:
            return False

    async def _cancel_or_collect_factory_task(
        self,
        generation: _ConnectionGeneration,
        task: asyncio.Task[WeComClientHandle],
    ) -> WeComClientSetupError | None:
        if not task.done() and not generation.factory_cancel_requested:
            task.cancel()
            generation.factory_cancel_requested = True
        try:
            handle = await asyncio.shield(task)
        except asyncio.CancelledError:
            if task.cancelled():
                return None
            raise
        except WeComClientSetupError as error:
            if error.error_code == "client_cleanup_timeout":
                return error
            return None
        except Exception as error:
            generation.internal_error = error
            return None
        generation.handle = handle
        return None

    def _ensure_cleanup_deadline(
        self,
        generation: _ConnectionGeneration,
    ) -> float:
        if generation.cleanup_deadline is None:
            generation.cleanup_deadline = (
                asyncio.get_running_loop().time()
                + self._shutdown_timeout_seconds
            )
        return generation.cleanup_deadline

    def _cleanup_time_remaining(
        self,
        generation: _ConnectionGeneration,
    ) -> float:
        deadline = self._ensure_cleanup_deadline(generation)
        return max(
            0.0,
            deadline - asyncio.get_running_loop().time(),
        )

    async def _wait_until_cleanup_deadline(
        self,
        operation: Awaitable[Any],
        generation: _ConnectionGeneration,
    ) -> bool:
        remaining = self._cleanup_time_remaining(generation)
        if remaining <= 0:
            if asyncio.iscoroutine(operation):
                operation.close()
            return False
        try:
            await asyncio.wait_for(operation, timeout=remaining)
            return True
        except TimeoutError:
            return False

    async def _cancel_factory_for_cleanup(
        self,
        generation: _ConnectionGeneration,
        task: asyncio.Task[WeComClientHandle],
    ) -> WeComClientSetupError | None:
        remaining = self._cleanup_time_remaining(generation)
        if remaining <= 0:
            error = WeComClientSetupError(
                "client_cleanup_timeout",
                retryable=False,
            )
            generation.internal_error = error
            generation.cleanup_failure_stage = "factory_cleanup_timeout"
            return error
        try:
            return await asyncio.wait_for(
                self._cancel_or_collect_factory_task(generation, task),
                timeout=remaining,
            )
        except TimeoutError:
            error = WeComClientSetupError(
                "client_cleanup_timeout",
                retryable=False,
            )
            generation.internal_error = error
            generation.cleanup_failure_stage = "factory_cleanup_timeout"
            return error

    async def _connect_generation(
        self,
        generation: _ConnectionGeneration,
    ) -> None:
        task = asyncio.create_task(generation.factory.create(self._connector_id))
        generation.factory_task = task

        while not task.done():
            if self._stop_requested or generation.fault_code is not None:
                cleanup_timeout = await self._cancel_factory_for_cleanup(
                    generation,
                    task,
                )
                if cleanup_timeout is not None:
                    generation.internal_error = cleanup_timeout
                return
            self._wakeup.clear()
            if self._stop_requested or generation.fault_code is not None:
                cleanup_timeout = await self._cancel_factory_for_cleanup(
                    generation,
                    task,
                )
                if cleanup_timeout is not None:
                    generation.internal_error = cleanup_timeout
                return
            wake_task = asyncio.create_task(self._wakeup.wait())
            try:
                await asyncio.wait(
                    {task, wake_task},
                    return_when=asyncio.FIRST_COMPLETED,
                )
            finally:
                if not wake_task.done():
                    wake_task.cancel()
                try:
                    await wake_task
                except asyncio.CancelledError:
                    pass

        if self._stop_requested or generation.fault_code is not None:
            cleanup_timeout = await self._cancel_factory_for_cleanup(
                generation,
                task,
            )
            if cleanup_timeout is not None:
                generation.internal_error = cleanup_timeout
            return
        try:
            handle = task.result()
        except WeComClientSetupError as error:
            generation.internal_error = error
            return
        except asyncio.CancelledError:
            generation.internal_error = asyncio.CancelledError()
            return
        except Exception as error:
            generation.internal_error = error
            return
        generation.handle = handle

    async def _wait_for_factory_disposition(
        self,
        generation: _ConnectionGeneration,
    ) -> str:
        await self._connect_generation(generation)
        if generation.internal_error is not None:
            error = generation.internal_error
            if isinstance(error, WeComClientSetupError):
                if error.error_code == "client_cleanup_timeout":
                    return "cleanup_timeout"
            if self._stop_requested:
                return "stopped"
            if isinstance(error, asyncio.CancelledError):
                return "cancelled"
            if isinstance(error, WeComClientSetupError):
                return "retryable" if error.retryable else "permanent"
            return "error"
        if generation.fault_code is not None:
            return "stopped" if self._stop_requested else "fault"
        if self._stop_requested:
            return "stopped"
        handle = generation.handle
        if handle is None:
            return "retryable"
        if handle.closed or not self._client_connected(handle):
            generation.fault_code = "connection_failed"
            return "fault"
        return "connected"

    def _activate_inbox_generation(
        self,
        generation: _ConnectionGeneration,
    ) -> None:
        if self._inbox_runner is None:
            generation.staging.begin_draining()
            generation.staging.activate_if_empty()
            return
        handle = generation.handle
        if handle is None:
            raise RuntimeError("Connected generation has no handle")
        before_dropped = getattr(
            self._inbox_runner,
            "stale_generation_dropped_count",
            0,
        )
        token = self._inbox_runner.activate_connection(handle)
        after_dropped = getattr(
            self._inbox_runner,
            "stale_generation_dropped_count",
            0,
        )
        if (
            isinstance(before_dropped, int)
            and isinstance(after_dropped, int)
            and after_dropped > before_dropped
        ):
            self._inbox_dropped_count += after_dropped - before_dropped
        if not generation.staging.begin_draining():
            raise RuntimeError("Generation staging is not in STAGING state")
        generation.inbox_token = token
        self._active_inbox_generation = generation
        self._inbox_scheduling_enabled = True
        generation.inbox_task = asyncio.create_task(
            self._inbox_loop(generation)
        )
        self._inbox_wakeup.set()

    def _submit_staged_frame(
        self,
        generation: _ConnectionGeneration,
        staged: StagedInboundFrame,
    ) -> str:
        if self._inbox_runner is None or generation.inbox_token is None:
            return "unavailable"
        try:
            frame = decode_staged_frame(staged)
        except Exception as error:
            generation.internal_error = error
            raise
        result = self._inbox_runner.submit_staged_frame(
            generation.inbox_token,
            frame,
        )
        if result.accepted:
            if not generation.staging.discard(staged.sequence):
                raise RuntimeError("Staged frame sequence changed before discard")
            self._staging_handed_off_count += 1
            return "accepted"
        if result.code in _STAGING_BUSINESS_REJECTION_CODES:
            if not generation.staging.discard(staged.sequence):
                raise RuntimeError("Staged frame sequence changed before discard")
            self._staging_business_rejected_count += 1
            return "business_rejected"
        if result.code == "queue_full":
            return "queue_full"
        if result.code in {"stale_connection", "connection_unavailable"}:
            generation.fault_code = "connection_lost"
            self._wakeup.set()
            return "stale"
        raise RuntimeError("Unexpected staged-frame submit result")

    def _drain_staging_available(
        self,
        generation: _ConnectionGeneration,
    ) -> None:
        while self._current_generation is generation:
            staged = generation.staging.peek()
            if staged is None:
                state = generation.staging.state
                if state is StagingState.DRAINING:
                    if generation.staging.activate_if_empty():
                        return
                    continue
                if state is StagingState.ACTIVE:
                    return
                return
            result = self._submit_staged_frame(generation, staged)
            if result == "queue_full":
                return
            if result == "stale":
                return

    def _drop_staging_remaining(
        self,
        generation: _ConnectionGeneration,
    ) -> None:
        if not generation.staging_remaining:
            return
        remaining = tuple(generation.staging_remaining)
        generation.staging_remainder = remaining
        self._staging_dropped_count += len(remaining)
        generation.staging_remaining.clear()

    def _staging_deadline_expired(
        self,
        generation: _ConnectionGeneration,
    ) -> bool:
        deadline = generation.staging_deadline
        return (
            deadline is not None
            and asyncio.get_running_loop().time() >= deadline
        )

    def _drain_closed_staging_available(
        self,
        generation: _ConnectionGeneration,
    ) -> None:
        while generation.staging_remaining:
            if self._staging_deadline_expired(generation):
                self._drop_staging_remaining(generation)
                return
            staged = generation.staging_remaining[0]
            result = self._submit_closed_staged_frame(
                generation,
                staged,
            )
            if result in {"accepted", "business_rejected"}:
                generation.staging_remaining.popleft()
                continue
            if result == "queue_full":
                return
            if result in {"stale", "unavailable"}:
                self._drop_staging_remaining(generation)
                return
            raise RuntimeError("Unexpected closed-staging submit result")

    async def _inbox_loop(
        self,
        generation: _ConnectionGeneration,
    ) -> None:
        runner = self._inbox_runner
        if runner is None:
            return
        try:
            while (
                self._inbox_scheduling_enabled
                and self._current_generation is generation
            ):
                if (
                    not generation.inbox_closing
                    and (
                        self._stop_requested
                        or generation.fault_code is not None
                    )
                ):
                    self._inbox_wakeup.clear()
                    await self._inbox_wakeup.wait()
                    continue
                self._inbox_wakeup.clear()
                if generation.inbox_closing:
                    self._drain_closed_staging_available(generation)
                    if self._staging_deadline_expired(generation):
                        self._drop_staging_remaining(generation)
                        return
                else:
                    self._drain_staging_available(generation)
                if (
                    not generation.inbox_closing
                    and (
                        self._stop_requested
                        or generation.fault_code is not None
                    )
                ):
                    continue
                result = await runner.run_once()
                if generation.inbox_closing:
                    if generation.staging_remaining:
                        if result.outcome not in {
                            "empty",
                            "retryable",
                            "deferred",
                        }:
                            continue
                    elif result.outcome == "empty":
                        return
                    if self._staging_deadline_expired(generation):
                        self._drop_staging_remaining(generation)
                        return
                if result.outcome in {"empty", "retryable", "deferred"}:
                    idle_interval = self._inbox_idle_interval
                    deadline = generation.staging_deadline
                    if generation.inbox_closing and deadline is not None:
                        remaining_time = (
                            deadline - asyncio.get_running_loop().time()
                        )
                        if remaining_time <= 0:
                            self._drop_staging_remaining(generation)
                            return
                        idle_interval = min(
                            idle_interval,
                            remaining_time,
                        )
                    try:
                        await asyncio.wait_for(
                            self._inbox_wakeup.wait(),
                            timeout=idle_interval,
                        )
                    except TimeoutError:
                        pass
        except asyncio.CancelledError:
            raise
        except Exception as error:
            generation.inbox_error = error
            generation.internal_error = error
            self._wakeup.set()

    def _submit_closed_staged_frame(
        self,
        generation: _ConnectionGeneration,
        staged: StagedInboundFrame,
    ) -> str:
        if self._inbox_runner is None or generation.inbox_token is None:
            return "unavailable"
        try:
            frame = decode_staged_frame(staged)
        except Exception as error:
            generation.inbox_error = error
            generation.internal_error = error
            raise
        result = self._inbox_runner.submit_staged_frame(
            generation.inbox_token,
            frame,
        )
        if result.accepted:
            self._staging_handed_off_count += 1
            return "accepted"
        if result.code in _STAGING_BUSINESS_REJECTION_CODES:
            self._staging_business_rejected_count += 1
            return "business_rejected"
        if result.code == "queue_full":
            return "queue_full"
        if result.code in {"stale_connection", "connection_unavailable"}:
            return "stale"
        raise RuntimeError("Unexpected staged-frame submit result")

    async def _run_runner(
        self,
        generation: _ConnectionGeneration,
    ) -> None:
        handle = generation.handle
        if handle is None or generation.factory is None:
            raise RuntimeError("Connected generation has no handle")
        sender = self._sender_builder(handle)
        generation.sender = sender
        runner = self._outbox_runner_builder(
            generation.generation,
            handle,
            sender,
        )
        generation.outbox_runner = runner
        task = asyncio.create_task(runner.run_forever())
        generation.outbox_task = task
        task.add_done_callback(
            lambda completed: self._runner_done(generation, completed)
        )

    async def _wait_while_running(
        self,
        generation: _ConnectionGeneration,
    ) -> None:
        while True:
            if self._stop_requested:
                return
            task = generation.outbox_task
            if task is not None and task.done():
                try:
                    error = task.exception()
                except asyncio.CancelledError:
                    error = None
                if error is not None:
                    generation.internal_error = error
                return
            if generation.fault_code is not None:
                return
            if generation.internal_error is not None:
                return
            self._wakeup.clear()
            if (
                self._stop_requested
                or generation.fault_code is not None
                or (task is not None and task.done())
            ):
                continue
            await self._wakeup.wait()

    @staticmethod
    def _consume_background_exception(task: asyncio.Task[Any]) -> None:
        if not task.cancelled():
            task.exception()

    async def _drain_generation(
        self,
        generation: _ConnectionGeneration,
    ) -> bool:
        cleanup_ok = True
        runner = generation.outbox_runner
        if runner is not None:
            runner.request_stop()
        outbox_error_before = generation.outbox_error
        internal_error_before = generation.internal_error
        self._ensure_cleanup_deadline(generation)
        generation.accepting_callbacks = False
        remaining = generation.staging.close()
        generation.staging_remaining.extend(remaining)
        generation.inbox_closing = True
        staging_deadline = (
            asyncio.get_running_loop().time()
            + self._staging_drain_timeout_seconds
        )
        generation.staging_deadline = (
            min(staging_deadline, generation.cleanup_deadline)
            if generation.cleanup_deadline is not None
            else staging_deadline
        )
        self._inbox_wakeup.set()

        factory_task = generation.factory_task
        if factory_task is not None and generation.handle is None:
            try:
                cleanup_timeout = await self._cancel_factory_for_cleanup(
                    generation,
                    factory_task,
                )
            except asyncio.CancelledError:
                raise
            if cleanup_timeout is not None:
                generation.cleanup_failure_stage = (
                    "factory_cleanup_timeout"
                )
                return False

        inbox_task = generation.inbox_task
        if inbox_task is not None:
            try:
                completed = await self._wait_until_cleanup_deadline(
                    asyncio.shield(inbox_task),
                    generation,
                )
            except asyncio.CancelledError:
                raise
            except Exception:
                try:
                    error = inbox_task.exception()
                except asyncio.CancelledError:
                    error = asyncio.CancelledError()
                generation.inbox_error = error
                generation.internal_error = error
                cleanup_ok = False
            else:
                if not completed:
                    generation.cleanup_failure_stage = "inbox_task_timeout"
                    return False
        else:
            self._drop_staging_remaining(generation)

        if generation.inbox_error is not None:
            if generation.staging_remaining:
                generation.staging_remainder = tuple(
                    generation.staging_remaining
                )
                generation.staging_remaining.clear()
            cleanup_ok = False

        if generation.staging_remaining:
            if not self._staging_deadline_expired(generation):
                generation.staging_remainder = tuple(
                    generation.staging_remaining
                )
                generation.cleanup_failure_stage = (
                    "inbox_staging_not_drained"
                )
                return False
            self._drop_staging_remaining(generation)

        self._inbox_scheduling_enabled = False

        if generation.inbox_token is not None and self._inbox_runner is not None:
            try:
                completed = await self._wait_until_cleanup_deadline(
                    self._inbox_runner.wait_until_idle(),
                    generation,
                )
            except asyncio.CancelledError:
                raise
            except Exception as error:
                generation.inbox_error = error
                if generation.internal_error is None:
                    generation.internal_error = error
                cleanup_ok = False
            else:
                if not completed:
                    generation.cleanup_failure_stage = (
                        "inbox_database_timeout"
                    )
                    return False
            dropped = self._inbox_runner.invalidate_connection(
                generation.inbox_token,
                discard_queued=True,
            )
            if isinstance(dropped, int):
                self._inbox_dropped_count += dropped
            generation.inbox_token = None

        if self._active_inbox_generation is generation:
            self._active_inbox_generation = None

        if runner is not None:
            try:
                completed = await self._wait_until_cleanup_deadline(
                    runner.shutdown(),
                    generation,
                )
            except asyncio.CancelledError:
                raise
            except Exception as error:
                generation.cleanup_failure_stage = "outbox_shutdown_failed"
                if generation.internal_error is None:
                    generation.internal_error = error
                return False
            else:
                if not completed:
                    generation.cleanup_failure_stage = (
                        "outbox_shutdown_timeout"
                    )
                    return False
        task = generation.outbox_task
        if task is not None:
            try:
                completed = await self._wait_until_cleanup_deadline(
                    asyncio.shield(task),
                    generation,
                )
            except asyncio.CancelledError:
                raise
            except Exception as error:
                if generation.outbox_error is None:
                    generation.outbox_error = error
                if generation.internal_error is None:
                    generation.internal_error = error
            else:
                if not completed:
                    generation.cleanup_failure_stage = (
                        "outbox_task_timeout"
                    )
                    return False

        if (
            generation.outbox_error is not None
            and outbox_error_before is None
            and internal_error_before is None
            and not self._stop_requested
        ):
            cleanup_ok = False

        handle = generation.handle
        if handle is not None:
            if generation.close_task is None:
                if self._cleanup_time_remaining(generation) <= 0:
                    generation.cleanup_failure_stage = "client_close_timeout"
                    return False
                generation.close_task = asyncio.create_task(
                    generation.factory.close(handle)
                )
                generation.close_task.add_done_callback(
                    self._consume_background_exception
                )
            try:
                completed = await self._wait_until_cleanup_deadline(
                    asyncio.shield(generation.close_task),
                    generation,
                )
            except asyncio.CancelledError:
                raise
            except WeComClientSetupError as error:
                generation.cleanup_failure_stage = "client_close_failed"
                if generation.internal_error is None:
                    generation.internal_error = error
                return False
            except Exception as error:
                generation.cleanup_failure_stage = "client_close_failed"
                if generation.internal_error is None:
                    generation.internal_error = error
                return False
            else:
                if not completed:
                    generation.cleanup_failure_stage = "client_close_timeout"
                    return False
            try:
                if not handle.closed or self._client_connected(handle):
                    generation.cleanup_failure_stage = (
                        "client_still_connected"
                    )
                    return False
            except Exception:
                generation.cleanup_failure_stage = "client_close_unverified"
                return False
        return cleanup_ok

    async def _backoff(self, delay: float) -> None:
        if self._backoff_sleep is not None:
            await self._backoff_sleep(delay)
            return
        self._wakeup.clear()
        if self._stop_requested:
            return
        try:
            await asyncio.wait_for(self._wakeup.wait(), timeout=delay)
        except TimeoutError:
            pass

    def _finish_cancelled_stop(self) -> None:
        if self._state in _TERMINAL_STATES:
            return
        if self._state is not ConnectorState.STOPPING:
            self._transition(ConnectorState.STOPPING)
        self._transition(ConnectorState.STOPPED)

    def _fail_uncertain_cancel_cleanup(
        self,
        generation: _ConnectionGeneration | None,
    ) -> None:
        if generation is not None and generation.cleanup_failure_stage is None:
            generation.cleanup_failure_stage = "cleanup_cancelled"
        if self._state not in _TERMINAL_STATES:
            self._transition(ConnectorState.FAILED)

    async def _cleanup_after_external_cancel(self) -> None:
        self._stop_requested = True
        current = self._current_generation
        if current is None:
            if self._inbox_runner is not None:
                try:
                    await asyncio.wait_for(
                        self._inbox_runner.wait_until_idle(),
                        timeout=self._shutdown_timeout_seconds,
                    )
                except asyncio.CancelledError:
                    self._fail_uncertain_cancel_cleanup(None)
                    raise
                except Exception:
                    self._fail_uncertain_cancel_cleanup(None)
                    return
            self._finish_cancelled_stop()
            return
        cleaned = await self._drain_generation(current)
        if cleaned:
            self._current_generation = None
            self._finish_cancelled_stop()
            return
        if self._state not in _TERMINAL_STATES:
            self._transition(ConnectorState.FAILED)

    async def run(self) -> ConnectorState:
        if self._started:
            raise RuntimeError("ConnectorRuntime can only run once")
        self._started = True
        self._loop = asyncio.get_running_loop()
        self._transition(ConnectorState.INITIALIZING)
        try:
            return await self._run_loop()
        except asyncio.CancelledError:
            try:
                await self._cleanup_after_external_cancel()
            except asyncio.CancelledError:
                self._fail_uncertain_cancel_cleanup(
                    self._current_generation
                )
                raise
            raise

    async def _run_loop(self) -> ConnectorState:
        if self._inbox_runner is not None:
            for _ in range(_STARTUP_RECOVERY_BATCH_LIMIT):
                if self._stop_requested:
                    break
                recovered = await self._inbox_runner.recover_persisted_once()
                if recovered.outcome not in {
                    "completed",
                    "rejected",
                    "failed",
                    "not_claimed",
                }:
                    break
        retry_attempt = 0

        while True:
            if self._stop_requested:
                self._transition(ConnectorState.STOPPING)
                current = self._current_generation
                if current is not None:
                    cleaned = await self._drain_generation(current)
                    if not cleaned:
                        self._transition(ConnectorState.FAILED)
                        return ConnectorState.FAILED
                    self._current_generation = None
                self._transition(ConnectorState.STOPPED)
                return ConnectorState.STOPPED

            self._generation_counter += 1
            generation_number = self._generation_counter
            staging = self._staging_factory(self._notify_inbound)
            callbacks = GenerationCallbacks(
                generation=generation_number,
                staging=staging,
                _request_reset=lambda fault_code, number=generation_number: (
                    self.request_reset(number, fault_code)
                ),
            )
            generation = _ConnectionGeneration(
                generation=generation_number,
                staging=staging,
                callbacks=callbacks,
            )
            self._current_generation = generation
            try:
                generation.factory = self._factory_builder(callbacks)
            except Exception:
                remaining = staging.close()
                self._staging_dropped_count += len(remaining)
                self._transition(ConnectorState.FAILED)
                raise
            self._transition(ConnectorState.CONNECTING)

            disposition = await self._wait_for_factory_disposition(generation)
            if disposition in {"error", "cancelled"}:
                cleaned = await self._drain_generation(generation)
                self._transition(ConnectorState.FAILED)
                if not cleaned:
                    return ConnectorState.FAILED
                error = generation.internal_error
                if isinstance(error, BaseException):
                    raise error
                return ConnectorState.FAILED

            if disposition in {"retryable", "permanent", "cleanup_timeout"}:
                if disposition == "permanent":
                    await self._drain_generation(generation)
                    self._transition(ConnectorState.FAILED)
                    return ConnectorState.FAILED
                if disposition == "cleanup_timeout":
                    await self._drain_generation(generation)
                    self._transition(ConnectorState.FAILED)
                    return ConnectorState.FAILED
                self._transition(ConnectorState.RESET_REQUIRED)
                if not await self._drain_generation(generation):
                    self._transition(ConnectorState.FAILED)
                    return ConnectorState.FAILED
                self._current_generation = None
                retry_attempt += 1
                delay = min(
                    self._reset_backoff_initial * (2 ** (retry_attempt - 1)),
                    self._reset_backoff_max,
                )
                self._log_reconnect_scheduled(
                    generation_number,
                    retry_attempt,
                    delay,
                )
                await self._backoff(delay)
                if self._stop_requested:
                    self._transition(ConnectorState.STOPPING)
                    self._transition(ConnectorState.STOPPED)
                    return ConnectorState.STOPPED
                self._transition(ConnectorState.INITIALIZING)
                continue

            if disposition == "stopped":
                self._transition(ConnectorState.STOPPING)
                if not await self._drain_generation(generation):
                    self._transition(ConnectorState.FAILED)
                    return ConnectorState.FAILED
                self._current_generation = None
                self._transition(ConnectorState.STOPPED)
                return ConnectorState.STOPPED

            if disposition == "fault":
                self._record_reset_fault(generation)
                self._transition(ConnectorState.RESET_REQUIRED)
                if not await self._drain_generation(generation):
                    self._transition(ConnectorState.FAILED)
                    return ConnectorState.FAILED
                self._current_generation = None
                retry_attempt += 1
                delay = min(
                    self._reset_backoff_initial * (2 ** (retry_attempt - 1)),
                    self._reset_backoff_max,
                )
                self._log_reconnect_scheduled(
                    generation_number,
                    retry_attempt,
                    delay,
                )
                await self._backoff(delay)
                if self._stop_requested:
                    self._transition(ConnectorState.STOPPING)
                    self._transition(ConnectorState.STOPPED)
                    return ConnectorState.STOPPED
                self._transition(ConnectorState.INITIALIZING)
                continue

            if disposition != "connected":
                self._transition(ConnectorState.FAILED)
                return ConnectorState.FAILED

            try:
                self._activate_inbox_generation(generation)
                await self._run_runner(generation)
            except Exception:
                cleaned = await self._drain_generation(generation)
                self._transition(ConnectorState.FAILED)
                if not cleaned:
                    return ConnectorState.FAILED
                raise

            retry_attempt = 0
            self._transition(ConnectorState.RUNNING)
            await self._wait_while_running(generation)

            if self._stop_requested:
                self._transition(ConnectorState.STOPPING)
                if not await self._drain_generation(generation):
                    self._transition(ConnectorState.FAILED)
                    return ConnectorState.FAILED
                self._current_generation = None
                self._transition(ConnectorState.STOPPED)
                return ConnectorState.STOPPED

            if generation.internal_error is not None:
                error = generation.internal_error
                if not await self._drain_generation(generation):
                    self._transition(ConnectorState.FAILED)
                    return ConnectorState.FAILED
                self._transition(ConnectorState.FAILED)
                raise error

            self._transition(ConnectorState.RESET_REQUIRED)
            self._record_reset_fault(generation)
            if not await self._drain_generation(generation):
                self._transition(ConnectorState.FAILED)
                return ConnectorState.FAILED
            self._current_generation = None
            retry_attempt += 1
            delay = min(
                self._reset_backoff_initial * (2 ** (retry_attempt - 1)),
                self._reset_backoff_max,
            )
            self._log_reconnect_scheduled(
                generation_number,
                retry_attempt,
                delay,
            )
            await self._backoff(delay)
            if self._stop_requested:
                self._transition(ConnectorState.STOPPING)
                self._transition(ConnectorState.STOPPED)
                return ConnectorState.STOPPED
            self._transition(ConnectorState.INITIALIZING)
