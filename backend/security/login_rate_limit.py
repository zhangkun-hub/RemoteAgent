"""Bounded in-process login failure rate limiter.

This deployment is a single FastAPI process on one Windows host.  Failure
counters live in memory and are reset on process restart; this is documented
in the authentication architecture notes.  Callers key entries by
(username, client IP).
"""

from __future__ import annotations

import threading
import time
from collections import deque


class LoginRateLimiter:
    def __init__(self, *, max_entries: int = 10_000):
        if max_entries < 1:
            raise ValueError("max_entries must be positive")
        self.max_entries = max_entries
        self._lock = threading.Lock()
        self._entries: dict[tuple[str, str], deque[float]] = {}

    def _prune_locked(
        self, key: tuple[str, str], now: float, window_seconds: float
    ) -> deque[float] | None:
        queue = self._entries.get(key)
        if queue is None:
            return None
        cutoff = now - window_seconds
        while queue and queue[0] <= cutoff:
            queue.popleft()
        if not queue:
            self._entries.pop(key, None)
            return None
        return queue

    def _evict_locked(self, now: float, window_seconds: float) -> None:
        cutoff = now - window_seconds
        stale = [key for key, queue in self._entries.items() if not queue or queue[-1] <= cutoff]
        for key in stale:
            self._entries.pop(key, None)
        if len(self._entries) >= self.max_entries:
            oldest_key = min(self._entries, key=lambda item: self._entries[item][-1])
            self._entries.pop(oldest_key, None)

    def is_limited(
        self,
        key: tuple[str, str],
        *,
        max_failures: int,
        window_seconds: float,
        now: float | None = None,
    ) -> bool:
        current = time.monotonic() if now is None else now
        with self._lock:
            queue = self._prune_locked(key, current, window_seconds)
            return queue is not None and len(queue) >= max_failures

    def record_failure(
        self,
        key: tuple[str, str],
        *,
        window_seconds: float,
        now: float | None = None,
    ) -> None:
        current = time.monotonic() if now is None else now
        with self._lock:
            queue = self._prune_locked(key, current, window_seconds)
            if queue is None:
                if len(self._entries) >= self.max_entries:
                    self._evict_locked(current, window_seconds)
                queue = deque()
                self._entries[key] = queue
            queue.append(current)

    def reset(self, key: tuple[str, str]) -> None:
        with self._lock:
            self._entries.pop(key, None)

    def clear(self) -> None:
        with self._lock:
            self._entries.clear()

    @property
    def entry_count(self) -> int:
        with self._lock:
            return len(self._entries)


login_rate_limiter = LoginRateLimiter()
