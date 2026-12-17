import pytest

from backend.adapters.codex_jsonl import (
    CodexJsonlError,
    CodexJsonlParser,
    extract_thread_id,
    extract_usage,
)


def test_parser_handles_multiple_records_in_one_chunk():
    parser = CodexJsonlParser()
    events = parser.feed(
        b'{"type":"thread.started","thread_id":"t1"}\n{"type":"turn.started"}\n'
    )
    assert [e.type for e in events] == ["thread.started", "turn.started"]


def test_parser_reassembles_record_across_chunks():
    parser = CodexJsonlParser()
    payload = '{"type":"item.completed","item":{"type":"agent_message","text":"hello"}}'
    encoded = payload.encode("utf-8")
    split = len(encoded) // 2
    assert parser.feed(encoded[:split]) == []
    events = parser.feed(encoded[split:] + b"\n")
    assert events[0].type == "item.completed"


def test_parser_reassembles_utf8_across_chunk_boundary():
    parser = CodexJsonlParser()
    record = '{"type":"item.completed","text":"你好"}\n'.encode("utf-8")
    cut = record.index("你".encode("utf-8")) + 1  # split inside the multi-byte char
    parser.feed(record[:cut])
    events = parser.feed(record[cut:])
    assert events[0].type == "item.completed"


def test_parser_skips_empty_lines():
    parser = CodexJsonlParser()
    events = parser.feed(b"\n\n{\"type\":\"turn.completed\"}\n\n")
    assert [e.type for e in events] == ["turn.completed"]


def test_parser_raises_on_malformed_json():
    parser = CodexJsonlParser()
    with pytest.raises(CodexJsonlError):
        parser.feed(b'{"type":"error"}\n{not json}\n')


def test_parser_finalize_fails_on_trailing_garbage():
    parser = CodexJsonlParser()
    parser.feed(b'{"type":"turn.started"}\n{bad')
    with pytest.raises(CodexJsonlError):
        parser.finalize()


def test_parser_accepts_unknown_event_type():
    parser = CodexJsonlParser()
    events = parser.feed(b'{"foo":"bar"}\n')
    assert events[0].type == "unknown"


def test_extract_thread_id_and_usage():
    parser = CodexJsonlParser()
    events = parser.feed(
        b'{"type":"thread.started","thread_id":"0199"}\n'
        b'{"type":"turn.completed","usage":{"input_tokens":10}}\n'
    )
    assert extract_thread_id(events[0]) == "0199"
    assert extract_usage(events[1]) == {"input_tokens": 10}


def test_parser_enforces_max_record_size():
    parser = CodexJsonlParser(max_record_bytes=32)
    with pytest.raises(CodexJsonlError, match="size limit"):
        parser.feed(b"{" + b"x" * 100 + b"}\n")
