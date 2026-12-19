"""Bounded standard-stream buffering and pipe I/O for supervised processes.

The Supervisor drains child stdout/stderr into per-stream :class:`StreamBuffer`
objects.  Each stream keeps a bounded in-memory window and spills older bytes to
a per-execution spool file.  Global and per-execution spool quotas prevent
unbounded disk growth.  Output is never silently dropped: exceeding a quota
raises :class:`OutputOverflow` so the caller can terminate the Job.

stdin is written through a bounded queue drained by a dedicated writer thread so
the Supervisor control path can never block on :func:`WriteFile`.

This module performs no Windows process management by itself; it only consumes
handles handed to it by :mod:`backend.process.supervisor`.
"""

from __future__ import annotations

import ctypes
import logging
import os
import stat
import threading
import time
from collections.abc import Iterable
from collections import deque
from ctypes import wintypes
from pathlib import Path
from typing import Callable

from backend.security.redaction import SecretRedactor

logger = logging.getLogger(__name__)


class OutputOverflow(RuntimeError):
    """Output exceeded the configured memory/disk quota and must fail closed."""


class StdinBackpressure(RuntimeError):
    """stdin input queue is full; the caller should retry or stop the task."""


def _kernel32():
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.ReadFile.argtypes = [
        ctypes.c_void_p,
        ctypes.c_void_p,
        wintypes.DWORD,
        ctypes.POINTER(wintypes.DWORD),
        ctypes.c_void_p,
    ]
    kernel32.ReadFile.restype = wintypes.BOOL
    kernel32.WriteFile.argtypes = [
        ctypes.c_void_p,
        ctypes.c_void_p,
        wintypes.DWORD,
        ctypes.POINTER(wintypes.DWORD),
        ctypes.c_void_p,
    ]
    kernel32.WriteFile.restype = wintypes.BOOL
    kernel32.CancelSynchronousIo.argtypes = [ctypes.c_void_p]
    kernel32.CancelSynchronousIo.restype = wintypes.BOOL
    kernel32.CloseHandle.argtypes = [ctypes.c_void_p]
    kernel32.CloseHandle.restype = wintypes.BOOL
    return kernel32


class SpoolStore:
    """Owns the Supervisor-wide spool directory and global byte quota."""

    def __init__(self, base_dir: str | Path, global_limit: int):
        self.base_dir = Path(base_dir)
        self.global_limit = max(0, global_limit)
        self._total = 0
        self._lock = threading.Lock()
        self.base_dir.mkdir(parents=True, exist_ok=True)

    def create_execution_dir(self, execution_id: str) -> Path:
        # The directory name embeds the execution_id so a Supervisor restart
        # can map a leftover spool directory back to the durable event ledger.
        path = self.base_dir / f"exec-{execution_id}"
        path.mkdir(parents=True)
        return path

    @staticmethod
    def _is_reparse_point(path: Path) -> bool:
        try:
            info = os.lstat(path)
        except OSError:
            return True
        return bool(info.st_file_attributes & stat.FILE_ATTRIBUTE_REPARSE_POINT)

    def scan_existing(self) -> int:
        """Re-count existing spool bytes into the global budget after restart.

        Directories whose resolved path escapes the spool root are skipped and
        logged; nothing is deleted.  This inventory is not evidence about
        whether a Job is still alive.
        """
        total = 0
        unknown = 0
        with self._lock:
            for entry in self.base_dir.iterdir():
                if not entry.is_dir():
                    continue
                if self._is_reparse_point(entry):
                    logger.warning("Refusing spool reparse-point entry %s", entry)
                    unknown += 1
                    continue
                try:
                    resolved = entry.resolve(strict=True)
                    if os.path.commonpath(
                        [os.path.normcase(str(resolved)), os.path.normcase(str(self.base_dir.resolve()))]
                    ) != os.path.normcase(str(self.base_dir.resolve())):
                        logger.warning("Refusing spool entry outside root %s", entry)
                        unknown += 1
                        continue
                except (OSError, ValueError):
                    logger.warning("Could not resolve spool entry %s", entry)
                    unknown += 1
                    continue
                size = 0
                for child in entry.rglob("*"):
                    try:
                        if child.is_file() and not self._is_reparse_point(child):
                            size += child.stat().st_size
                    except OSError:
                        logger.warning("Could not stat spool file %s", child)
                total += size
            self._total = total
        if unknown:
            logger.warning("Spool inventory found %d unknown/rejected entries", unknown)
        logger.info("Spool inventory accounted %d bytes across existing executions", total)
        return total

    @staticmethod
    def remove_execution_dir(path: Path | None) -> None:
        if path is None or not path.exists():
            return
        for child in path.iterdir():
            try:
                child.unlink()
            except OSError:
                logger.warning("Could not remove spool file %s", child)
        try:
            path.rmdir()
        except OSError:
            logger.warning("Could not remove spool directory %s", path)

    def add(self, count: int) -> None:
        if count <= 0:
            return
        with self._lock:
            self._total += count
            if self._total > self.global_limit:
                self._total -= count
                raise OutputOverflow("global spool quota exceeded")

    def remove(self, count: int) -> None:
        if count <= 0:
            return
        with self._lock:
            self._total = max(0, self._total - count)

    @property
    def total(self) -> int:
        with self._lock:
            return self._total


class ExecutionSpool:
    """Per-execution spool quota layered on top of the global :class:`SpoolStore`."""

    def __init__(self, execution_limit: int, store: SpoolStore):
        self.execution_limit = max(0, execution_limit)
        self.store = store
        self._used = 0
        self._lock = threading.Lock()

    def add(self, count: int) -> None:
        if count <= 0:
            return
        with self._lock:
            if self._used + count > self.execution_limit:
                raise OutputOverflow("execution spool quota exceeded")
            self.store.add(count)
            self._used += count

    def remove_all(self) -> None:
        with self._lock:
            used, self._used = self._used, 0
        self.store.remove(used)


class MemoryBudget:
    """Supervisor-wide in-memory byte budget shared by every :class:`StreamBuffer`."""

    def __init__(self, limit: int):
        self.limit = max(0, limit)
        self._used = 0
        self._lock = threading.Lock()

    def reserve(self, count: int) -> None:
        if count <= 0 or self.limit == 0:
            return
        with self._lock:
            if self._used + count > self.limit:
                raise OutputOverflow("global in-memory buffer quota exceeded")
            self._used += count

    def release(self, count: int) -> None:
        if count <= 0 or self.limit == 0:
            return
        with self._lock:
            self._used = max(0, self._used - count)

    def available(self) -> int:
        if self.limit == 0:
            return 1 << 62
        with self._lock:
            return max(0, self.limit - self._used)

    @property
    def used(self) -> int:
        with self._lock:
            return self._used


class StreamBuffer:
    """Append-only byte stream with bounded memory and a disk spool fallback."""

    def __init__(
        self,
        name: str,
        spool_path: Path,
        memory_limit: int,
        quota: ExecutionSpool,
        memory_budget: MemoryBudget | None = None,
    ):
        self.name = name
        self.memory_limit = max(4096, memory_limit)
        self.quota = quota
        self.memory_budget = memory_budget or MemoryBudget(0)
        self._lock = threading.Lock()
        self._memory: deque[bytes] = deque()
        self._mem_bytes = 0
        self._spool_bytes = 0
        self._spool_file = open(spool_path, "w+b")
        self._eof = False
        self._overflowed = False
        self._closed = False

    def append(self, data: bytes) -> None:
        if not data:
            return
        with self._lock:
            if self._overflowed or self._closed or self._eof:
                return
            # Stay under the Supervisor-wide in-memory budget by spilling this
            # stream's oldest bytes before accepting new data.
            while self._mem_bytes > 0 and self.memory_budget.available() < len(data):
                self._spill_oldest()
            try:
                self.memory_budget.reserve(len(data))
            except OutputOverflow:
                self._overflowed = True
                raise
            self._memory.append(data)
            self._mem_bytes += len(data)
            while self._mem_bytes > self.memory_limit:
                self._spill_oldest()

    def _spill_oldest(self) -> None:
        chunk = self._memory.popleft()
        self._spool_file.write(chunk)
        self._spool_file.flush()
        self._spool_bytes += len(chunk)
        self._mem_bytes -= len(chunk)
        self.memory_budget.release(len(chunk))
        try:
            self.quota.add(len(chunk))
        except OutputOverflow:
            self._overflowed = True
            raise

    def read(self, after_seq: int, max_bytes: int) -> tuple[int, bytes, bool]:
        after_seq = max(0, after_seq)
        max_bytes = max(0, max_bytes)
        with self._lock:
            if self._overflowed:
                raise OutputOverflow(f"{self.name} output overflowed")
            total = self._spool_bytes + self._mem_bytes
            if after_seq >= total:
                return after_seq, b"", self._eof
            end = min(total, after_seq + max_bytes)
            out = bytearray()
            if after_seq < self._spool_bytes:
                take_end = min(end, self._spool_bytes)
                self._spool_file.flush()
                self._spool_file.seek(after_seq)
                out += self._spool_file.read(take_end - after_seq)
                after_seq = take_end
            if after_seq < end:
                out += self._read_memory(after_seq, end)
            return end, bytes(out), self._eof and end >= total

    def _read_memory(self, start: int, end: int) -> bytes:
        out = bytearray()
        offset = start - self._spool_bytes
        for chunk in self._memory:
            if offset >= len(chunk):
                offset -= len(chunk)
                continue
            take = min(end - start - len(out), len(chunk) - offset)
            out += chunk[offset : offset + take]
            offset = 0
            if len(out) >= end - start:
                break
        return bytes(out)

    def mark_eof(self) -> None:
        with self._lock:
            self._eof = True
            self._spool_file.flush()

    @property
    def overflowed(self) -> bool:
        with self._lock:
            return self._overflowed

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self.memory_budget.release(self._mem_bytes)
            self._memory.clear()
            self._mem_bytes = 0
            self._spool_file.close()


class StdinController:
    """Bounded stdin queue with a dedicated writer thread."""

    WRITE_BLOCK = 64 * 1024

    def __init__(self, max_pending: int):
        self.max_pending = max(1, max_pending)
        self._queue: deque[bytes] = deque()
        self._lock = threading.Lock()
        self._not_empty = threading.Condition(self._lock)
        self._flushed = threading.Condition(self._lock)
        self._closed = False
        self._handle: int | None = None
        self._writer: threading.Thread | None = None
        self._queued_bytes = 0
        self._in_flight_bytes = 0
        self._written_bytes = 0
        self._writer_error: str | None = None

    def attach(self, handle: int) -> None:
        self._handle = handle
        self._writer = threading.Thread(
            target=self._run,
            name="remote-agent-stdin-writer",
            daemon=True,
        )
        self._writer.start()

    def write(self, data: bytes) -> bool:
        """Enqueue bytes; return False when the bounded queue is full."""
        with self._lock:
            if self._closed:
                raise RuntimeError("stdin is closed")
            if len(self._queue) >= self.max_pending:
                return False
            self._queue.append(data)
            self._queued_bytes += len(data)
            self._not_empty.notify()
            return True

    def close(self) -> None:
        """Idempotently request EOF; the writer flushes then closes the pipe."""
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._not_empty.notify_all()

    @property
    def pending(self) -> int:
        """Number of chunks still queued for the writer thread."""
        with self._lock:
            return len(self._queue)

    @property
    def closed(self) -> bool:
        with self._lock:
            return self._closed

    @property
    def pending_bytes(self) -> int:
        with self._lock:
            return self._queued_bytes + self._in_flight_bytes

    @property
    def written_bytes(self) -> int:
        with self._lock:
            return self._written_bytes

    @property
    def in_flight_bytes(self) -> int:
        with self._lock:
            return self._in_flight_bytes

    @property
    def writer_error(self) -> str | None:
        with self._lock:
            return self._writer_error

    @property
    def writer_alive(self) -> bool:
        return self._writer is not None and self._writer.is_alive()

    def flush(self, timeout: float | None = None) -> dict:
        """Block until all queued and in-flight bytes are written (or failed)."""
        deadline = None if timeout is None else time.monotonic() + timeout
        with self._flushed:
            while True:
                if self._writer_error is not None:
                    break
                if self._queued_bytes == 0 and self._in_flight_bytes == 0:
                    break
                if deadline is None:
                    remaining = None
                else:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        break
                self._flushed.wait(remaining)
        return {
            "flushed": (
                self._queued_bytes == 0
                and self._in_flight_bytes == 0
                and self._writer_error is None
            ),
            "written_bytes": self._written_bytes,
            "pending_bytes": self._queued_bytes + self._in_flight_bytes,
            "closed": self._closed,
            "error": self._writer_error,
        }

    def join(self, timeout: float) -> None:
        if self._writer is not None and self._writer.is_alive():
            self._writer.join(timeout)

    def _run(self) -> None:
        kernel32 = _kernel32()
        handle = self._handle
        if handle is None:
            return
        try:
            while True:
                with self._lock:
                    while not self._queue and not self._closed:
                        self._not_empty.wait(timeout=0.2)
                    if self._queue:
                        data = self._queue.popleft()
                        self._queued_bytes -= len(data)
                        self._in_flight_bytes = len(data)
                    elif self._closed:
                        break
                    else:
                        continue
                offset = 0
                while offset < len(data):
                    block = data[offset : offset + self.WRITE_BLOCK]
                    buffer = ctypes.create_string_buffer(block)
                    written = wintypes.DWORD()
                    ok = kernel32.WriteFile(
                        handle, buffer, len(block), ctypes.byref(written), None
                    )
                    if not ok:
                        # Broken pipe or cancelled I/O: stop without error.
                        error = ctypes.get_last_error()
                        with self._lock:
                            self._writer_error = f"WriteFile failed with WinError {error}"
                            self._in_flight_bytes = 0
                            self._flushed.notify_all()
                        return
                    if written.value == 0:
                        with self._lock:
                            self._writer_error = "WriteFile wrote zero bytes"
                            self._in_flight_bytes = 0
                            self._flushed.notify_all()
                        return
                    offset += written.value
                    with self._lock:
                        self._written_bytes += written.value
                        self._in_flight_bytes -= written.value
                        self._flushed.notify_all()
        finally:
            with self._lock:
                self._in_flight_bytes = 0
                self._flushed.notify_all()
            kernel32.CloseHandle(handle)


class StdioEndpoint:
    """Ties the stdin writer and the stdout/stderr drain threads together."""

    READ_BLOCK = 64 * 1024
    ERROR_BROKEN_PIPE = 109
    ERROR_OPERATION_ABORTED = 995

    def __init__(
        self,
        stdout: StreamBuffer,
        stderr: StreamBuffer,
        stdin: StdinController,
        overflow_callback: Callable[[str], None] | None = None,
        redaction_secrets: Iterable[str | bytes] | None = None,
    ):
        self.stdout = stdout
        self.stderr = stderr
        self.stdin = stdin
        self._overflow_callback = overflow_callback
        self._handles: dict[str, int] = {}
        self._threads: list[threading.Thread] = []
        self._finalized = False
        secrets = tuple(redaction_secrets or ())
        self._stdout_redactor = SecretRedactor(secrets)
        self._stderr_redactor = SecretRedactor(secrets)

    def start(self, stdin_write: int, stdout_read: int, stderr_read: int) -> None:
        self._handles = {
            "stdin_write": stdin_write,
            "stdout_read": stdout_read,
            "stderr_read": stderr_read,
        }
        self.stdin.attach(stdin_write)
        self._threads = [
            threading.Thread(
                target=self._drain,
                args=("stdout", stdout_read, self.stdout, self._stdout_redactor),
                name="remote-agent-stdout-reader",
                daemon=True,
            ),
            threading.Thread(
                target=self._drain,
                args=("stderr", stderr_read, self.stderr, self._stderr_redactor),
                name="remote-agent-stderr-reader",
                daemon=True,
            ),
        ]
        for thread in self._threads:
            thread.start()

    def _drain(
        self,
        name: str,
        handle: int,
        buffer: StreamBuffer,
        redactor: SecretRedactor,
    ) -> None:
        kernel32 = _kernel32()
        overflowed = False

        def append_safe(data: bytes) -> None:
            nonlocal overflowed
            if not data or overflowed:
                return
            try:
                buffer.append(data)
            except OutputOverflow:
                overflowed = True
                self._on_overflow(name)

        try:
            while True:
                read_buffer = ctypes.create_string_buffer(self.READ_BLOCK)
                read = wintypes.DWORD()
                ok = kernel32.ReadFile(
                    handle, read_buffer, self.READ_BLOCK, ctypes.byref(read), None
                )
                if not ok:
                    error = ctypes.get_last_error()
                    if error in (self.ERROR_BROKEN_PIPE, self.ERROR_OPERATION_ABORTED):
                        break
                    raise ctypes.WinError(error)
                if read.value == 0:
                    break
                append_safe(redactor.feed(read_buffer.raw[: read.value]))
                if overflowed:
                    break
            if not overflowed:
                append_safe(redactor.finalize())
            buffer.mark_eof()
        except Exception:
            logger.exception("Could not drain child %s", name)
            try:
                append_safe(redactor.finalize())
                buffer.mark_eof()
            except Exception:
                pass
        finally:
            redactor.release()
            kernel32.CloseHandle(handle)

    def _on_overflow(self, stream: str) -> None:
        if self._overflow_callback is not None:
            self._overflow_callback(stream)

    def read_stream(self, stream: str, after_seq: int, max_bytes: int) -> tuple[int, bytes, bool]:
        if stream not in ("stdout", "stderr"):
            raise ValueError("stream must be 'stdout' or 'stderr'")
        buffer = self.stdout if stream == "stdout" else self.stderr
        return buffer.read(after_seq, max_bytes)

    def write_stdin(self, data: bytes) -> bool:
        return self.stdin.write(data)

    def close_stdin(self) -> None:
        self.stdin.close()

    def flush_stdin(self, timeout: float | None = None) -> dict:
        return self.stdin.flush(timeout)

    def stdin_status(self) -> dict:
        return {
            "pending_bytes": self.stdin.pending_bytes,
            "written_bytes": self.stdin.written_bytes,
            "in_flight_bytes": self.stdin.in_flight_bytes,
            "closed": self.stdin.closed,
            "writer_alive": self.stdin.writer_alive,
            "error": self.stdin.writer_error,
        }

    @property
    def overflowed(self) -> bool:
        return self.stdout.overflowed or self.stderr.overflowed

    def finalize(self) -> None:
        if self._finalized:
            return
        self._finalized = True
        kernel32 = _kernel32()
        for handle in self._handles.values():
            try:
                kernel32.CancelSynchronousIo(handle)
            except Exception:
                pass
        self.stdin.close()
        self.stdin.join(timeout=2)
        self.stdout.mark_eof()
        self.stderr.mark_eof()
        for thread in self._threads:
            if thread.is_alive():
                thread.join(timeout=2)
        self._stdout_redactor.release()
        self._stderr_redactor.release()
        self.stdout.close()
        self.stderr.close()
        self._handles.clear()
