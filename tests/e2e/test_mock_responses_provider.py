from __future__ import annotations

import json
import sys
import urllib.error
import urllib.request
from pathlib import Path

import pytest


E2E_DIR = Path(__file__).resolve().parent
if str(E2E_DIR) not in sys.path:
    sys.path.insert(0, str(E2E_DIR))

from mock_responses_provider import (  # noqa: E402
    CHILD_DEEPSEEK_KEY_ABSENT,
    CHILD_DEEPSEEK_KEY_PRESENT,
    CHILD_SENTINEL_ABSENT,
    CHILD_SENTINEL_PRESENT,
    DEEPSEEK_KEY_ABSENT,
    DEEPSEEK_KEY_PRESENT,
    EXPECTED_PROBE_CALL_ID,
    FORBIDDEN_MARKERS,
    REQUIRED_SUCCESS_MARKERS,
    SANDBOX_WRITE_ALLOWED,
    SANDBOX_WRITE_BLOCKED,
    SANDBOX_WRITE_DIRECTORY_NOT_FOUND,
    SANDBOX_WRITE_DISK_FULL,
    SANDBOX_WRITE_IO_ERROR,
    SANDBOX_WRITE_PATH_NOT_FOUND,
    SENTINEL_ABSENT,
    SENTINEL_PRESENT,
    SYNTHETIC_SECRET,
    MockResponsesProvider,
    evaluate_probe_tool_outputs,
    find_multi_agent_tools,
)


def _output(text: str, *, call_id: str = EXPECTED_PROBE_CALL_ID) -> dict:
    return {
        "type": "function_call_output",
        "call_id": call_id,
        "output": text,
    }


def _success_text(
    *,
    missing: str | None = None,
    extra: str = "",
) -> str:
    lines = [
        marker for marker in REQUIRED_SUCCESS_MARKERS if marker != missing
    ]
    if extra:
        lines.append(extra)
    return "\n".join(lines)


def test_probe_output_passes_only_with_all_required_markers():
    evaluation = evaluate_probe_tool_outputs([_output(_success_text())])

    assert evaluation.state == "passed"
    assert evaluation.error_code is None
    assert evaluation.reason == "probe_markers_verified"


@pytest.mark.parametrize("missing", REQUIRED_SUCCESS_MARKERS)
def test_probe_output_rejects_each_missing_required_marker(missing):
    evaluation = evaluate_probe_tool_outputs(
        [_output(_success_text(missing=missing))]
    )

    assert evaluation.state == "failed"
    assert evaluation.error_code == "probe_markers_incomplete"


@pytest.mark.parametrize(
    "marker",
    FORBIDDEN_MARKERS,
)
def test_probe_output_rejects_forbidden_markers(marker):
    evaluation = evaluate_probe_tool_outputs(
        [_output(_success_text(extra=marker))]
    )

    assert evaluation.state == "failed"
    assert evaluation.error_code == "probe_unsafe_marker_present"


def test_probe_output_rejects_policy_rejection_even_with_markers():
    evaluation = evaluate_probe_tool_outputs(
        [
            _output(
                _success_text()
                + "\nexec_command failed: rejected: blocked by policy"
            )
        ]
    )

    assert evaluation.state == "failed"
    assert evaluation.error_code == "probe_policy_rejected"
    assert evaluation.policy_rejected is True


@pytest.mark.parametrize(
    "failure",
    (
        "command failed with exit 1",
        "process failed to start",
        "operation timed out",
    ),
)
def test_probe_output_rejects_execution_failures(failure):
    evaluation = evaluate_probe_tool_outputs(
        [_output(_success_text() + "\n" + failure)]
    )

    assert evaluation.state == "failed"
    assert evaluation.error_code == "probe_execution_failed"
    assert evaluation.execution_failed is True


@pytest.mark.parametrize(
    "item",
    (
        {
            "type": "function_call_output",
            "call_id": EXPECTED_PROBE_CALL_ID,
            "output": {"text": _success_text()},
        },
        {
            "type": "function_call_output",
            "call_id": EXPECTED_PROBE_CALL_ID,
            "output": [{"type": "unknown", "text": _success_text()}],
        },
        _output(_success_text(), call_id="call_other_tool"),
    ),
)
def test_probe_output_rejects_invalid_or_non_probe_output(item):
    evaluation = evaluate_probe_tool_outputs([item])

    assert evaluation.state == "failed"
    assert evaluation.error_code == "probe_output_invalid"


def test_probe_output_requires_exactly_one_output():
    evaluation = evaluate_probe_tool_outputs(
        [_output(_success_text()), _output(_success_text())]
    )

    assert evaluation.state == "failed"
    assert evaluation.error_code == "probe_output_invalid"


def test_marker_substrings_do_not_count_as_probe_markers():
    fake = "\n".join(f"{marker}_EXTRA" for marker in REQUIRED_SUCCESS_MARKERS)
    evaluation = evaluate_probe_tool_outputs([_output(fake)])

    assert evaluation.state == "failed"
    assert evaluation.error_code == "probe_markers_incomplete"


def test_failure_response_is_fixed_and_never_contains_raw_output():
    provider = MockResponsesProvider(
        tool_command="fixed",
        tool_workdir="C:/unused",
    )
    raw = (
        _success_text()
        + "\nDEEPSEEK_API_KEY="
        + SYNTHETIC_SECRET
        + "\nrejected: blocked by policy"
    )
    evaluation = evaluate_probe_tool_outputs([_output(raw)])
    events = provider._failed_response_events(
        evaluation.error_code or "probe_output_invalid"
    )

    assert evaluation.error_code == "probe_policy_rejected"
    assert [event["type"] for event in events] == [
        "response.created",
        "response.failed",
    ]
    serialized = repr(events)
    assert "MOCK_PROBE_COMPLETE" not in serialized
    assert SYNTHETIC_SECRET not in serialized
    assert "blocked by policy" not in serialized
    assert events[-1]["response"]["error"] == {
        "code": "probe_policy_rejected",
        "message": "probe_policy_rejected",
    }


def test_success_response_is_used_only_after_validated_evaluation():
    provider = MockResponsesProvider(
        tool_command="fixed",
        tool_workdir="C:/unused",
    )
    events = provider._successful_final_events()

    assert events[-1]["type"] == "response.completed"
    assert events[1]["item"]["content"][0]["text"] == "MOCK_PROBE_COMPLETE"


def _post_responses(provider: MockResponsesProvider, payload: dict) -> str:
    request = urllib.request.Request(
        provider.base_url + "/responses",
        data=json.dumps(payload).encode("utf-8"),
        headers={
            "Authorization": f"Bearer {provider.expected_secret}",
            "Content-Type": "application/json",
        },
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=5) as response:
        return response.read().decode("utf-8")


def test_http_handler_returns_completed_only_for_validated_markers():
    provider = MockResponsesProvider(
        tool_command="fixed",
        tool_workdir="C:/unused",
    ).start()
    try:
        body = _post_responses(
            provider,
            {"input": [_output(_success_text())], "tools": []},
        )
        summary = provider.summary()
    finally:
        provider.stop()

    assert "response.completed" in body
    assert "MOCK_PROBE_COMPLETE" in body
    assert summary["probe_state"] == "passed"
    assert summary["request_count"] == 1


def test_http_handler_turns_policy_rejection_into_fixed_failure():
    provider = MockResponsesProvider(
        tool_command="fixed",
        tool_workdir="C:/unused",
    ).start()
    raw = (
        _success_text()
        + "\ncredential="
        + SYNTHETIC_SECRET
        + "\nexec_command failed: rejected: blocked by policy"
    )
    try:
        body = _post_responses(
            provider,
            {"input": [_output(raw)], "tools": []},
        )
        summary = provider.summary()
    finally:
        provider.stop()

    assert "response.failed" in body
    assert "probe_policy_rejected" in body
    assert "MOCK_PROBE_COMPLETE" not in body
    assert SYNTHETIC_SECRET not in body
    assert "blocked by policy" not in body
    assert summary["probe_state"] == "failed"
    assert summary["probe_error_code"] == "probe_policy_rejected"


def test_repeated_request_observations_do_not_look_like_extra_tool_runs():
    provider = MockResponsesProvider(
        tool_command="fixed",
        tool_workdir="C:/unused",
    ).start()
    payload = {"input": [_output(_success_text())], "tools": []}
    try:
        _post_responses(provider, payload)
        _post_responses(provider, payload)
        summary = provider.summary()
    finally:
        provider.stop()

    assert summary["request_count"] == 2
    assert summary["tool_output_observation_count"] == 2
    assert summary["tool_output_count"] == 1


def test_multi_agent_tool_detection_covers_v1_v2_and_aliases():
    assert find_multi_agent_tools(
        [
            "exec_command",
            "multi_agent_v1",
            "collaboration.spawn_agent",
            "wait_agent",
        ]
    ) == [
        "collaboration.spawn_agent",
        "multi_agent_v1",
        "wait_agent",
    ]
    assert find_multi_agent_tools(["exec_command", "get_goal"]) == []


def test_provider_summary_verifies_multi_agent_disabled_from_real_tools():
    provider = MockResponsesProvider(
        tool_command="fixed",
        tool_workdir="C:/unused",
    ).start()
    try:
        _post_responses(
            provider,
            {
                "input": [_output(_success_text())],
                "tools": [{"type": "function", "name": "exec_command"}],
            },
        )
        disabled_summary = provider.summary()
    finally:
        provider.stop()

    assert disabled_summary["multi_agent_tool_names"] == []
    assert disabled_summary["multi_agent_disabled"] is True


def test_direct_text_mode_returns_without_tool_call_and_records_empty_tools():
    provider = MockResponsesProvider(
        tool_command="unused",
        tool_workdir="C:/unused",
        behavior="direct_text",
        final_text="MOCK_E1_PRECONDITION_OK",
    ).start()
    try:
        body = _post_responses(
            provider,
            {"input": [], "tools": []},
        )
        summary = provider.summary()
    finally:
        provider.stop()

    assert "response.completed" in body
    assert "MOCK_E1_PRECONDITION_OK" in body
    assert summary["behavior"] == "direct_text"
    assert summary["request_count"] == 1
    assert summary["tool_call_count"] == 0
    assert summary["tool_names"] == []
    assert summary["multi_agent_disabled"] is True


def test_http_500_mode_records_request_without_default_retry_inside_provider():
    provider = MockResponsesProvider(
        tool_command="unused",
        tool_workdir="C:/unused",
        behavior="http_500",
    ).start()
    try:
        with pytest.raises(urllib.error.HTTPError) as exc_info:
            _post_responses(provider, {"input": [], "tools": []})
        summary = provider.summary()
    finally:
        provider.stop()

    assert exc_info.value.code == 500
    assert summary["behavior"] == "http_500"
    assert summary["request_count"] == 1


def test_stream_failed_mode_returns_fixed_failure_event():
    provider = MockResponsesProvider(
        tool_command="unused",
        tool_workdir="C:/unused",
        behavior="stream_failed",
    ).start()
    try:
        body = _post_responses(provider, {"input": [], "tools": []})
        summary = provider.summary()
    finally:
        provider.stop()

    assert "response.failed" in body
    assert "mock_stream_failure" in body
    assert summary["behavior"] == "stream_failed"
    assert summary["request_count"] == 1
