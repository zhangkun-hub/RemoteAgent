from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import json
import threading

import pytest

from backend.channels.inbound_staging import (
    InboundStagingQueue,
    StagedInboundFrame,
    StagingState,
    decode_staged_frame,
)


def _frame(msgid="message-1", content="safe"):
    return {
        "cmd": "aibot_msg_callback",
        "headers": {"req_id": "req-1"},
        "body": {
            "msgid": msgid,
            "msgtype": "text",
            "text": {"content": content},
        },
    }


def test_staging_state_machine_cas_and_closed_snapshot():
    notifications = []
    staging = InboundStagingQueue(notify=lambda: notifications.append(True))
    assert staging.state is StagingState.STAGING
    assert staging.peek() is None
    first = staging.offer(_frame("first"))
    second = staging.offer(_frame("second"))
    assert first.accepted and second.accepted
    assert staging.pending_count == 2
    assert notifications == [True, True]
    assert staging.activate_if_empty() is False

    assert staging.begin_draining() is True
    assert staging.begin_draining() is False
    head = staging.peek()
    assert head is not None and head.sequence == first.sequence
    assert staging.discard((head.sequence or 0) + 1) is False
    assert staging.discard(head.sequence) is True
    assert staging.activate_if_empty() is False

    head = staging.peek()
    assert head is not None and head.sequence == second.sequence
    assert staging.discard(head.sequence) is True
    assert staging.activate_if_empty() is True
    assert staging.state is StagingState.ACTIVE

    active = staging.offer(_frame("active"))
    assert active.accepted
    remaining = staging.close()
    assert [frame.sequence for frame in remaining] == [active.sequence]
    assert staging.state is StagingState.CLOSED
    assert staging.pending_count == 0
    assert staging.pending_bytes == 0
    closed = staging.offer(_frame("closed"))
    assert closed.accepted is False
    assert closed.code == "staging_closed"
    assert staging.begin_draining() is False
    assert staging.activate_if_empty() is False
    assert staging.discard(active.sequence or 0) is False
    assert staging.close() == ()


def test_staging_can_close_from_every_nonterminal_state():
    for target in (
        StagingState.STAGING,
        StagingState.DRAINING,
        StagingState.ACTIVE,
    ):
        staging = InboundStagingQueue()
        staging.offer(_frame())
        if target in {StagingState.DRAINING, StagingState.ACTIVE}:
            assert staging.begin_draining()
        if target is StagingState.ACTIVE:
            staging.discard(staging.peek().sequence)
            assert staging.activate_if_empty()
            assert staging.offer(_frame("active-again")).accepted
        remaining = staging.close()
        assert staging.state is StagingState.CLOSED
        assert len(remaining) == 1


def test_staging_limits_messages_single_frame_and_total_bytes():
    full = InboundStagingQueue(max_messages=1)
    assert full.offer(_frame("one")).accepted
    rejected = full.offer(_frame("two"))
    assert rejected.accepted is False
    assert rejected.code == "staging_full"
    assert full.pending_count == 1

    frame = _frame(content="x" * 200)
    serialized = json.dumps(
        frame,
        ensure_ascii=False,
        allow_nan=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    too_large = InboundStagingQueue(
        max_frame_bytes=len(serialized) - 1,
        max_total_bytes=len(serialized) - 1,
    )
    result = too_large.offer(frame)
    assert result.accepted is False
    assert result.code == "staging_frame_too_large"

    no_room = InboundStagingQueue(
        max_frame_bytes=len(serialized),
        max_total_bytes=len(serialized),
    )
    tiny = _frame(content="a")
    tiny_size = len(
        json.dumps(
            tiny,
            ensure_ascii=False,
            allow_nan=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
    )
    assert no_room.offer(tiny).accepted
    over_total = no_room.offer(frame)
    assert over_total.accepted is False
    assert over_total.code == "staging_byte_limit_exceeded"
    assert no_room.pending_bytes == tiny_size
    assert no_room.pending_count == 1


def test_staging_rejects_exact_oversize_frame_after_preflight():
    staging = InboundStagingQueue(
        max_frame_bytes=32,
        max_total_bytes=64,
    )
    result = staging.offer(_frame(content="x" * 1000))
    assert result.code == "staging_frame_too_large"
    assert staging.pending_count == 0


def _deep_json_value():
    value: object = None
    for _ in range(70):
        value = [value]
    return {"too_deep": value}


@pytest.mark.parametrize(
    "invalid",
    [
        [],
        {"bad": {1: "key"}},
        {"bad": float("nan")},
        {"bad": float("inf")},
        {"bad": b"bytes"},
        {"bad": {1, 2}},
        {"bad": ("tuple",)},
        {"bad": "\ud800"},
        {"\ud800": "value"},
        _deep_json_value(),
    ],
)
def test_staging_rejects_non_json_or_unsafe_frames(invalid):
    staging = InboundStagingQueue()
    result = staging.offer(invalid)
    assert result.accepted is False
    assert result.code == "invalid_frame"
    assert staging.pending_count == 0


def test_staging_serializes_immutable_canonical_payload_without_repr_leak():
    staging = InboundStagingQueue()
    staging.begin_draining()
    marker = "SENSITIVE_CHAT_CONTENT"
    frame = {"z": 1, "a": {"content": marker}}
    result = staging.offer(frame)
    frame["a"]["content"] = "mutated"

    staged = staging.peek()
    assert staged is not None
    assert staged.sequence == result.sequence
    assert staged.byte_size == len(staged.payload)
    assert json.loads(staged.payload)["a"]["content"] == marker
    assert marker not in repr(staged)
    decoded = decode_staged_frame(staged)
    assert decoded["a"]["content"] == marker
    assert decoded["z"] == 1
    assert issubclass(StagedInboundFrame, object)


def test_staging_multithread_offer_preserves_count_and_total_bytes():
    staging = InboundStagingQueue(
        max_messages=32,
        max_frame_bytes=4096,
        max_total_bytes=64 * 1024,
    )
    assert staging.begin_draining()
    barrier = threading.Barrier(8)

    def offer(index):
        barrier.wait(timeout=2.0)
        return staging.offer(_frame(f"thread-{index}"))

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(offer, range(32)))

    assert all(result.accepted for result in results)
    assert staging.pending_count == 32
    assert staging.pending_bytes == sum(
        len(
            json.dumps(
                _frame(f"thread-{index}"),
                ensure_ascii=False,
                allow_nan=False,
                sort_keys=True,
                separators=(",", ":"),
            ).encode("utf-8")
        )
        for index in range(32)
    )
    sequences = []
    while staging.peek() is not None:
        staged = staging.peek()
        sequences.append(staged.sequence)
        staging.discard(staged.sequence)
    assert sequences == list(range(1, 33))
    assert staging.pending_bytes == 0


def test_draining_to_active_transition_is_atomic_with_offer():
    for _ in range(32):
        staging = InboundStagingQueue()
        assert staging.begin_draining()
        barrier = threading.Barrier(2)

        def offer():
            barrier.wait(timeout=2.0)
            return staging.offer(_frame("boundary"))

        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(offer)
            barrier.wait(timeout=2.0)
            activated = staging.activate_if_empty()
            result = future.result(timeout=2.0)

        assert result.accepted is True
        assert staging.pending_count == 1
        assert staging.pending_bytes == len(staging.peek().payload)
        if activated:
            assert staging.state is StagingState.ACTIVE
        else:
            assert staging.state is StagingState.DRAINING


@pytest.mark.parametrize(
    "kwargs",
    [
        {"max_messages": 0},
        {"max_messages": True},
        {"max_frame_bytes": 0},
        {"max_total_bytes": 0},
        {"max_frame_bytes": 100, "max_total_bytes": 50},
    ],
)
def test_staging_rejects_invalid_limits(kwargs):
    with pytest.raises(ValueError):
        InboundStagingQueue(**kwargs)
