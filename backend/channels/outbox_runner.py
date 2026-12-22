"""Bounded asynchronous Outbox scheduling for one authenticated Client."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, replace
import math
import sqlite3
import time
from typing import Any

from backend.channels.outbox_consumer import ChannelOutboxConsumer, ConsumerResult
from backend.channels.task_event_scanner import ChannelTaskEventScanner


_BUSY_CODES = frozenset({sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED})


@dataclass(frozen=True, slots=True)
class OutboxRunSummary:
    outcome: str
    scanned_count: int = 0
    created_count: int = 0
    consumed_count: int = 0
    sent_count: int = 0
    retry_scheduled_count: int = 0
    delivery_unknown_count: int = 0
    failed_count: int = 0
    stale_count: int = 0
    retryable: bool = False
    delay_seconds: float = 0.0


class OutboxRunner:
    def __init__(
        self,
        consumer: ChannelOutboxConsumer,
        scanner: ChannelTaskEventScanner,
        *,
        max_messages_per_cycle: int = 20,
        idle_interval: float = 0.5,
        scanner_interval: float = 2.0,
        busy_base: float = 1.0,
        busy_max: float = 10.0,
        clock=time.monotonic,
    ) -> None:
        if (
            isinstance(max_messages_per_cycle, bool)
            or not isinstance(max_messages_per_cycle, int)
            or not 1 <= max_messages_per_cycle <= 100
        ):
            raise ValueError("max_messages_per_cycle must be between 1 and 100")
        for name, value in (
            ("idle_interval", idle_interval),
            ("scanner_interval", scanner_interval),
            ("busy_base", busy_base),
            ("busy_max", busy_max),
        ):
            if (
                isinstance(value, bool)
                or not isinstance(value, (int, float))
                or not math.isfinite(float(value))
                or float(value) <= 0
            ):
                raise ValueError(f"{name} must be positive")
        if float(busy_max) < float(busy_base):
            raise ValueError("busy_max must be greater than or equal to busy_base")

        self._consumer = consumer
        self._scanner = scanner
        self._max_messages_per_cycle = max_messages_per_cycle
        self._idle_interval = float(idle_interval)
        self._scanner_interval = float(scanner_interval)
        self._busy_base = float(busy_base)
        self._busy_max = float(busy_max)
        self._busy_delay = self._busy_base
        self._clock = clock
        self._next_scan_at = 0.0
        self._wakeup = asyncio.Event()
        self._control_lock = asyncio.Lock()
        self._revision = 0
        self._scheduling_enabled = True
        self._stop_requested = False
        self._running = False
        self._cycle_task: asyncio.Task[OutboxRunSummary] | None = None

    @staticmethod
    def _consume_task_exception(task: asyncio.Task[OutboxRunSummary]) -> None:
        if not task.cancelled():
            task.exception()

    @staticmethod
    def _is_sqlite_busy(error: BaseException) -> bool:
        seen: set[int] = set()
        pending = [error]
        while pending:
            current = pending.pop()
            if id(current) in seen:
                continue
            seen.add(id(current))
            candidates = [current]
            original = getattr(current, "orig", None)
            if isinstance(original, BaseException):
                candidates.append(original)
            for candidate in candidates:
                code = getattr(candidate, "sqlite_errorcode", None)
                if isinstance(code, int) and (code & 0xFF) in _BUSY_CODES:
                    return True
            for linked in (current.__cause__, current.__context__):
                if isinstance(linked, BaseException) and id(linked) not in seen:
                    pending.append(linked)
        return False

    def _scheduling_allowed(self) -> bool:
        return (
            not self._stop_requested
            and self._scheduling_enabled
        )

    @staticmethod
    def _paused_summary(
        summary: OutboxRunSummary,
    ) -> OutboxRunSummary:
        if summary.consumed_count > 0:
            return summary
        return replace(summary, outcome="paused")

    @staticmethod
    def _count_consumer_result(
        result: ConsumerResult,
        summary: OutboxRunSummary,
    ) -> OutboxRunSummary:
        if result.outcome == "transport_unavailable":
            return replace(summary, outcome="transport_unavailable")
        consumed = summary.consumed_count + 1
        if result.outcome == "sent":
            return replace(
                summary,
                outcome="processed",
                consumed_count=consumed,
                sent_count=summary.sent_count + 1,
            )
        if result.outcome == "retry_scheduled":
            return replace(
                summary,
                outcome="processed",
                consumed_count=consumed,
                retry_scheduled_count=summary.retry_scheduled_count + 1,
            )
        if result.outcome == "delivery_unknown":
            return replace(
                summary,
                outcome="processed",
                consumed_count=consumed,
                delivery_unknown_count=summary.delivery_unknown_count + 1,
            )
        if result.outcome == "failed":
            return replace(
                summary,
                outcome="processed",
                consumed_count=consumed,
                failed_count=summary.failed_count + 1,
            )
        if result.outcome == "stale_claim":
            return replace(
                summary,
                outcome="processed",
                consumed_count=consumed,
                stale_count=summary.stale_count + 1,
            )
        raise RuntimeError("Unknown outbox consumer outcome")

    async def _execute_cycle(self) -> OutboxRunSummary:
        if not self._scheduling_allowed():
            return OutboxRunSummary(outcome="paused")

        scanned_count = 0
        created_count = 0
        now = self._clock()
        if now >= self._next_scan_at:
            try:
                scan = await asyncio.to_thread(self._scanner.scan_once)
            except Exception as error:
                if self._is_sqlite_busy(error):
                    return OutboxRunSummary(
                        outcome="busy",
                        retryable=True,
                    )
                raise
            scanned_count = int(scan.scanned_count)
            created_count = int(scan.created_count)
            self._next_scan_at = self._clock() + self._scanner_interval
            if not self._scheduling_allowed():
                return self._paused_summary(
                    OutboxRunSummary(
                        outcome="paused",
                        scanned_count=scanned_count,
                        created_count=created_count,
                    )
                )

        summary = OutboxRunSummary(
            outcome="idle",
            scanned_count=scanned_count,
            created_count=created_count,
        )
        for _index in range(self._max_messages_per_cycle):
            if not self._scheduling_allowed():
                return self._paused_summary(summary)
            try:
                result = await self._consumer.run_once()
            except Exception as error:
                if self._is_sqlite_busy(error):
                    return replace(
                        summary,
                        outcome="busy",
                        retryable=True,
                    )
                raise
            if result.outcome == "idle":
                break
            summary = self._count_consumer_result(result, summary)
            if result.outcome == "transport_unavailable":
                break
        return summary

    async def run_once(self) -> OutboxRunSummary:
        task = self._cycle_task
        if task is None:
            if self._stop_requested or not self._scheduling_enabled:
                return OutboxRunSummary(outcome="paused")
            task = asyncio.create_task(self._execute_cycle())
            self._cycle_task = task
            task.add_done_callback(self._consume_task_exception)

        try:
            summary = await asyncio.shield(task)
        except asyncio.CancelledError:
            raise
        except BaseException:
            if self._cycle_task is task and task.done():
                self._cycle_task = None
            raise
        if self._cycle_task is task and task.done():
            self._cycle_task = None

        if summary.retryable:
            delay = self._busy_delay
            self._busy_delay = min(self._busy_delay * 2, self._busy_max)
            return replace(summary, delay_seconds=delay)

        self._busy_delay = self._busy_base
        if summary.consumed_count >= self._max_messages_per_cycle:
            delay = 0.0
        elif summary.consumed_count == 0 and summary.created_count == 0:
            delay = self._idle_interval
        else:
            delay = self._idle_interval
        return replace(summary, delay_seconds=delay)

    def _signal_change(self) -> None:
        self._revision += 1
        self._wakeup.set()

    async def _wait_for_change(self, revision: int, delay: float) -> None:
        if delay <= 0:
            return
        self._wakeup.clear()
        if self._revision != revision or self._stop_requested:
            return
        try:
            await asyncio.wait_for(self._wakeup.wait(), timeout=delay)
        except TimeoutError:
            pass

    async def _wait_cycle_and_database(
        self,
        *,
        propagate_errors: bool = True,
    ) -> None:
        task = self._cycle_task
        if task is not None:
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError:
                raise
            except Exception:
                if self._cycle_task is task and task.done():
                    self._cycle_task = None
                if propagate_errors:
                    raise
            else:
                if self._cycle_task is task and task.done():
                    self._cycle_task = None
        try:
            await self._consumer.wait_for_database_idle()
        except asyncio.CancelledError:
            raise
        except Exception:
            if propagate_errors:
                raise

    async def wait_until_idle(self) -> None:
        await self._wait_cycle_and_database(propagate_errors=True)

    async def pause(self) -> None:
        async with self._control_lock:
            self._scheduling_enabled = False
            self._signal_change()
            await self._wait_cycle_and_database(propagate_errors=True)

    async def resume(self) -> None:
        async with self._control_lock:
            if self._stop_requested:
                return
            self._scheduling_enabled = True
            self._signal_change()

    def request_stop(self) -> None:
        """Revoke future scheduling on the runner event loop without awaiting."""
        self._stop_requested = True
        self._scheduling_enabled = False
        self._signal_change()

    async def shutdown(self) -> None:
        """Drain the current cycle and Consumer DB task without replaying errors.

        This does not own or await the outer ``run_forever()`` task; its owner
        must await that task separately after shutdown completes.
        """
        self.request_stop()
        async with self._control_lock:
            await self._wait_cycle_and_database(propagate_errors=False)

    async def stop(self) -> None:
        await self.shutdown()

    async def run_forever(self) -> None:
        if self._running:
            raise RuntimeError("OutboxRunner is already running")
        self._running = True
        try:
            while True:
                while (
                    not self._stop_requested
                    and not self._scheduling_enabled
                ):
                    self._wakeup.clear()
                    if (
                        self._stop_requested
                        or self._scheduling_enabled
                    ):
                        break
                    await self._wakeup.wait()
                if self._stop_requested:
                    return
                revision = self._revision

                summary = await self.run_once()
                if self._stop_requested:
                    return
                await self._wait_for_change(revision, summary.delay_seconds)
        finally:
            self._scheduling_enabled = False
            self._running = False
