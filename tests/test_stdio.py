"""Cross-platform unit tests for bounded output buffers and spool quotas."""

import pytest

from backend.process.stdio import (
    ExecutionSpool,
    MemoryBudget,
    OutputOverflow,
    SpoolStore,
    StdinController,
    StreamBuffer,
)


def make_buffer(tmp_path, *, memory_limit, execution_limit=1024 * 1024, global_limit=1024 * 1024 * 1024):
    store = SpoolStore(tmp_path, global_limit)
    quota = ExecutionSpool(execution_limit, store)
    buffer = StreamBuffer("stdout", tmp_path / "stdout.bin", memory_limit, quota)
    return buffer, store, quota


def test_stream_buffer_spills_to_spool_and_reads_with_sequence(tmp_path):
    buffer, _store, _quota = make_buffer(tmp_path, memory_limit=4096)
    payload = b"A" * 4096 + b"B" * 4096 + b"C" * 4096
    buffer.append(payload)
    buffer.mark_eof()

    sequence, first, eof = buffer.read(0, 5000)
    assert first == payload[:5000]
    assert sequence == 5000
    assert eof is False

    sequence, second, eof = buffer.read(sequence, 5000)
    assert second == payload[5000:10000]
    assert sequence == 10000
    assert eof is False

    sequence, third, eof = buffer.read(sequence, 5000)
    assert third == payload[10000:]
    assert eof is True

    sequence, empty, eof = buffer.read(sequence, 100)
    assert empty == b""
    assert eof is True


def test_stream_buffer_read_returns_full_stream_across_spool_boundary(tmp_path):
    buffer, _store, _quota = make_buffer(tmp_path, memory_limit=2048)
    payload = bytes(range(256)) * 40  # 10240 bytes spanning several spool spills
    buffer.append(payload)
    buffer.mark_eof()
    chunks = []
    sequence = 0
    while True:
        sequence, data, eof = buffer.read(sequence, 3000)
        chunks.append(data)
        if eof:
            break
    assert b"".join(chunks) == payload


def test_stream_buffer_raises_after_overflow(tmp_path):
    buffer, _store, _quota = make_buffer(tmp_path, memory_limit=4096, execution_limit=2048)
    with pytest.raises(OutputOverflow):
        buffer.append(b"X" * 8192)
    with pytest.raises(OutputOverflow):
        buffer.read(0, 100)


def test_spool_store_enforces_global_quota(tmp_path):
    store = SpoolStore(tmp_path, global_limit=4096)
    quota_a = ExecutionSpool(1024 * 1024, store)
    quota_b = ExecutionSpool(1024 * 1024, store)
    quota_a.add(3000)
    quota_b.add(1000)
    with pytest.raises(OutputOverflow):
        quota_b.add(200)
    quota_a.remove_all()
    quota_b.add(1000)
    assert store.total == 2000


def test_spool_store_scans_existing_usage_after_restart(tmp_path):
    base = tmp_path / "spool"
    first = SpoolStore(base, global_limit=100)
    (first.create_execution_dir("exec-a") / "stdout.bin").write_bytes(b"x" * 30)
    (first.create_execution_dir("exec-b") / "stdout.bin").write_bytes(b"y" * 20)

    restarted = SpoolStore(base, global_limit=100)
    assert restarted.scan_existing() == 50
    assert restarted.total == 50
    with pytest.raises(OutputOverflow):
        restarted.add(60)


def test_stdin_controller_returns_backpressure_when_queue_full():
    controller = StdinController(max_pending=2)
    assert controller.write(b"a") is True
    assert controller.write(b"b") is True
    assert controller.write(b"c") is False
    assert controller.pending == 2
    controller.close()
    with pytest.raises(RuntimeError, match="closed"):
        controller.write(b"d")


def test_memory_budget_single_stream_spills_under_global_limit(tmp_path):
    budget = MemoryBudget(4096)
    store = SpoolStore(tmp_path, global_limit=1024 * 1024)
    quota = ExecutionSpool(1024 * 1024, store)
    buffer = StreamBuffer("a", tmp_path / "a.bin", 64 * 1024, quota, memory_budget=budget)
    buffer.append(b"A" * 3000)
    buffer.append(b"B" * 3000)
    # The tight global budget forced the older chunk out of memory into spool.
    assert budget.used == 3000
    sequence, data, eof = buffer.read(0, 8192)
    assert data == b"A" * 3000 + b"B" * 3000


def test_memory_budget_shared_cap_fails_closed(tmp_path):
    budget = MemoryBudget(4096)
    store = SpoolStore(tmp_path, global_limit=1024 * 1024)
    quota = ExecutionSpool(1024 * 1024, store)
    first = StreamBuffer("a", tmp_path / "a.bin", 64 * 1024, quota, memory_budget=budget)
    second = StreamBuffer("b", tmp_path / "b.bin", 64 * 1024, quota, memory_budget=budget)
    first.append(b"A" * 3000)
    with pytest.raises(OutputOverflow):
        second.append(b"B" * 3000)
    assert budget.used == 3000


def test_memory_budget_raises_when_chunk_exceeds_limit(tmp_path):
    budget = MemoryBudget(1024)
    store = SpoolStore(tmp_path, global_limit=1024 * 1024)
    quota = ExecutionSpool(1024 * 1024, store)
    buffer = StreamBuffer("stdout", tmp_path / "s.bin", 64 * 1024, quota, memory_budget=budget)
    with pytest.raises(OutputOverflow):
        buffer.append(b"Z" * 2048)
