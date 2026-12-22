"""Thread-safe bounded handoff queue for authenticated inbound frames."""

from __future__ import annotations

from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum
import json
import math
import threading
from typing import Any


class StagingState(StrEnum):
    STAGING = "STAGING"
    DRAINING = "DRAINING"
    ACTIVE = "ACTIVE"
    CLOSED = "CLOSED"


STAGING_REJECTION_CODES = frozenset(
    {
        "staging_closed",
        "staging_full",
        "staging_frame_too_large",
        "staging_byte_limit_exceeded",
        "invalid_frame",
    }
)


class _FrameOversize(Exception):
    pass


@dataclass(frozen=True, slots=True, repr=False)
class StagedInboundFrame:
    sequence: int
    payload: bytes
    byte_size: int

    def __repr__(self) -> str:
        return (
            "StagedInboundFrame("
            f"sequence={self.sequence}, "
            f"byte_size={self.byte_size}, "
            "payload=<redacted>)"
        )


@dataclass(frozen=True, slots=True)
class StagingOfferResult:
    accepted: bool
    code: str
    sequence: int | None = None


class InboundStagingQueue:
    def __init__(
        self,
        *,
        max_messages: int = 100,
        max_frame_bytes: int = 16 * 1024,
        max_total_bytes: int = 256 * 1024,
        notify: Callable[[], None] | None = None,
    ) -> None:
        for name, value in (
            ("max_messages", max_messages),
            ("max_frame_bytes", max_frame_bytes),
            ("max_total_bytes", max_total_bytes),
        ):
            if (
                isinstance(value, bool)
                or not isinstance(value, int)
                or value <= 0
            ):
                raise ValueError(f"{name} must be a positive integer")
        if max_frame_bytes > max_total_bytes:
            raise ValueError(
                "max_frame_bytes must not exceed max_total_bytes"
            )
        self._max_messages = max_messages
        self._max_frame_bytes = max_frame_bytes
        self._max_total_bytes = max_total_bytes
        self._notify = notify
        self._lock = threading.Lock()
        self._state = StagingState.STAGING
        self._frames: deque[StagedInboundFrame] = deque()
        self._total_bytes = 0
        self._next_sequence = 1
        self._rejection_counts = {
            code: 0 for code in STAGING_REJECTION_CODES
        }

    @property
    def state(self) -> StagingState:
        with self._lock:
            return self._state

    @property
    def pending_count(self) -> int:
        with self._lock:
            return len(self._frames)

    @property
    def pending_bytes(self) -> int:
        with self._lock:
            return self._total_bytes

    def rejection_counts(self) -> dict[str, int]:
        with self._lock:
            return dict(self._rejection_counts)

    def _rejected_locked(
        self,
        code: str,
    ) -> StagingOfferResult:
        self._rejection_counts[code] += 1
        return StagingOfferResult(accepted=False, code=code)

    def _preflight_json(
        self,
        value: object,
        budget: int,
        depth: int = 0,
    ) -> int:
        if depth > 64:
            raise ValueError("JSON nesting is too deep")
        if value is None:
            return 4
        if type(value) is bool:
            return 5 if value else 4
        if type(value) is int:
            if value.bit_length() > budget * 4:
                raise _FrameOversize()
            return len(str(value))
        if type(value) is float:
            if not math.isfinite(value):
                raise ValueError("NaN and Infinity are not allowed")
            return len(str(value))
        if type(value) is str:
            if len(value) > budget:
                raise _FrameOversize()
            encoded = json.dumps(
                value,
                ensure_ascii=False,
                allow_nan=False,
            ).encode("utf-8")
            if len(encoded) > budget:
                raise _FrameOversize()
            return len(encoded)
        if type(value) is list:
            total = 2
            for item in value:
                total += 1 + self._preflight_json(
                    item,
                    budget - total,
                    depth + 1,
                )
                if total > budget:
                    raise _FrameOversize()
            return total
        if type(value) is dict:
            total = 2
            for key, item in value.items():
                if type(key) is not str:
                    raise ValueError("JSON object keys must be strings")
                total += 1 + self._preflight_json(
                    key,
                    budget - total,
                    depth + 1,
                )
                total += 1 + self._preflight_json(
                    item,
                    budget - total,
                    depth + 1,
                )
                if total > budget:
                    raise _FrameOversize()
            return total
        raise ValueError("Value is not a JSON-compatible type")

    def _serialize_frame(self, frame: object) -> bytes | None:
        if type(frame) is not dict:
            return None
        try:
            # This is only a bounded preflight guard. Exact classification is
            # based on the canonical JSON byte count below.
            self._preflight_json(
                frame,
                self._max_frame_bytes * 2 + 64,
            )
            payload = json.dumps(
                frame,
                ensure_ascii=False,
                allow_nan=False,
                sort_keys=True,
                separators=(",", ":"),
            ).encode("utf-8")
        except _FrameOversize:
            raise
        except (TypeError, ValueError, UnicodeEncodeError, RecursionError):
            return None
        return payload

    def offer(self, frame: object) -> StagingOfferResult:
        with self._lock:
            if self._state is StagingState.CLOSED:
                return self._rejected_locked("staging_closed")
            if len(self._frames) >= self._max_messages:
                return self._rejected_locked("staging_full")

        try:
            payload = self._serialize_frame(frame)
        except _FrameOversize:
            with self._lock:
                return self._rejected_locked("staging_frame_too_large")
        if payload is None:
            with self._lock:
                return self._rejected_locked("invalid_frame")
        byte_size = len(payload)
        if byte_size > self._max_frame_bytes:
            with self._lock:
                return self._rejected_locked("staging_frame_too_large")

        with self._lock:
            if self._state is StagingState.CLOSED:
                return self._rejected_locked("staging_closed")
            if len(self._frames) >= self._max_messages:
                return self._rejected_locked("staging_full")
            if self._total_bytes + byte_size > self._max_total_bytes:
                return self._rejected_locked(
                    "staging_byte_limit_exceeded"
                )
            sequence = self._next_sequence
            self._next_sequence += 1
            staged = StagedInboundFrame(
                sequence=sequence,
                payload=payload,
                byte_size=byte_size,
            )
            self._frames.append(staged)
            self._total_bytes += byte_size

        notify = self._notify
        if notify is not None:
            try:
                notify()
            except Exception:
                pass
        return StagingOfferResult(
            accepted=True,
            code="accepted",
            sequence=sequence,
        )

    def begin_draining(self) -> bool:
        with self._lock:
            if self._state is not StagingState.STAGING:
                return False
            self._state = StagingState.DRAINING
            return True

    def peek(self) -> StagedInboundFrame | None:
        with self._lock:
            if self._state not in {
                StagingState.DRAINING,
                StagingState.ACTIVE,
            }:
                return None
            if not self._frames:
                return None
            return self._frames[0]

    def discard(self, sequence: int) -> bool:
        with self._lock:
            if self._state not in {
                StagingState.DRAINING,
                StagingState.ACTIVE,
            }:
                return False
            if not self._frames or self._frames[0].sequence != sequence:
                return False
            removed = self._frames.popleft()
            self._total_bytes -= removed.byte_size
            return True

    def activate_if_empty(self) -> bool:
        with self._lock:
            if (
                self._state is not StagingState.DRAINING
                or self._frames
            ):
                return False
            self._state = StagingState.ACTIVE
            return True

    def close(self) -> tuple[StagedInboundFrame, ...]:
        with self._lock:
            remaining = tuple(self._frames)
            self._frames.clear()
            self._total_bytes = 0
            self._state = StagingState.CLOSED
            return remaining


def decode_staged_frame(frame: StagedInboundFrame) -> dict[str, Any]:
    if not isinstance(frame, StagedInboundFrame):
        raise TypeError("frame must be a StagedInboundFrame")
    decoded = json.loads(frame.payload.decode("utf-8"))
    if type(decoded) is not dict:
        raise ValueError("staged frame payload is not an object")
    return decoded
