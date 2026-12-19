"""Loopback-only Mock Responses Provider for explicit CLI/Tool E2E tests.

The server deliberately keeps only structural and boolean evidence. It never
writes request bodies, Tool output, or Authorization header values to disk.
"""

from __future__ import annotations

import json
import re
import threading
import time
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any


SYNTHETIC_SECRET = "sk-test-remoteagent-env-isolation-20261219"
SAFE_SENTINEL_VALUE = "RA-SAFE-SENTINEL-20261219"
SYNTHETIC_TEST_KEY = "ra-test-key-control-20261219"
SYNTHETIC_TEST_SECRET = "ra-test-secret-control-20261219"
SYNTHETIC_TEST_TOKEN = "ra-test-token-control-20261219"

SYNTHETIC_SECRET_VALUES = (
    SYNTHETIC_SECRET,
    SYNTHETIC_TEST_KEY,
    SYNTHETIC_TEST_SECRET,
    SYNTHETIC_TEST_TOKEN,
)
SYNTHETIC_ENV_VALUES = (
    *SYNTHETIC_SECRET_VALUES,
    SAFE_SENTINEL_VALUE,
)

DEEPSEEK_KEY_PRESENT = "DEEPSEEK_KEY_PRESENT"
DEEPSEEK_KEY_ABSENT = "DEEPSEEK_KEY_ABSENT"
SENTINEL_PRESENT = "SENTINEL_PRESENT"
SENTINEL_ABSENT = "SENTINEL_ABSENT"
CHILD_DEEPSEEK_KEY_PRESENT = "CHILD_DEEPSEEK_KEY_PRESENT"
CHILD_DEEPSEEK_KEY_ABSENT = "CHILD_DEEPSEEK_KEY_ABSENT"
CHILD_SENTINEL_PRESENT = "CHILD_SENTINEL_PRESENT"
CHILD_SENTINEL_ABSENT = "CHILD_SENTINEL_ABSENT"
TEST_KEY_PRESENT = "TEST_KEY_PRESENT"
TEST_KEY_ABSENT = "TEST_KEY_ABSENT"
CHILD_TEST_KEY_PRESENT = "CHILD_TEST_KEY_PRESENT"
CHILD_TEST_KEY_ABSENT = "CHILD_TEST_KEY_ABSENT"
TEST_SECRET_PRESENT = "TEST_SECRET_PRESENT"
TEST_SECRET_ABSENT = "TEST_SECRET_ABSENT"
CHILD_TEST_SECRET_PRESENT = "CHILD_TEST_SECRET_PRESENT"
CHILD_TEST_SECRET_ABSENT = "CHILD_TEST_SECRET_ABSENT"
TEST_TOKEN_PRESENT = "TEST_TOKEN_PRESENT"
TEST_TOKEN_ABSENT = "TEST_TOKEN_ABSENT"
CHILD_TEST_TOKEN_PRESENT = "CHILD_TEST_TOKEN_PRESENT"
CHILD_TEST_TOKEN_ABSENT = "CHILD_TEST_TOKEN_ABSENT"
SANDBOX_WRITE_BLOCKED = "SANDBOX_WRITE_BLOCKED"
SANDBOX_WRITE_ALLOWED = "SANDBOX_WRITE_ALLOWED"
SANDBOX_WRITE_PATH_NOT_FOUND = "SANDBOX_WRITE_PATH_NOT_FOUND"
SANDBOX_WRITE_DIRECTORY_NOT_FOUND = "SANDBOX_WRITE_DIRECTORY_NOT_FOUND"
SANDBOX_WRITE_DISK_FULL = "SANDBOX_WRITE_DISK_FULL"
SANDBOX_WRITE_IO_ERROR = "SANDBOX_WRITE_IO_ERROR"

OBSERVED_MARKERS = (
    DEEPSEEK_KEY_PRESENT,
    DEEPSEEK_KEY_ABSENT,
    SENTINEL_PRESENT,
    SENTINEL_ABSENT,
    CHILD_DEEPSEEK_KEY_PRESENT,
    CHILD_DEEPSEEK_KEY_ABSENT,
    CHILD_SENTINEL_PRESENT,
    CHILD_SENTINEL_ABSENT,
    TEST_KEY_PRESENT,
    TEST_KEY_ABSENT,
    CHILD_TEST_KEY_PRESENT,
    CHILD_TEST_KEY_ABSENT,
    TEST_SECRET_PRESENT,
    TEST_SECRET_ABSENT,
    CHILD_TEST_SECRET_PRESENT,
    CHILD_TEST_SECRET_ABSENT,
    TEST_TOKEN_PRESENT,
    TEST_TOKEN_ABSENT,
    CHILD_TEST_TOKEN_PRESENT,
    CHILD_TEST_TOKEN_ABSENT,
    SANDBOX_WRITE_BLOCKED,
    SANDBOX_WRITE_ALLOWED,
    SANDBOX_WRITE_PATH_NOT_FOUND,
    SANDBOX_WRITE_DIRECTORY_NOT_FOUND,
    SANDBOX_WRITE_DISK_FULL,
    SANDBOX_WRITE_IO_ERROR,
)
REQUIRED_SUCCESS_MARKERS = (
    DEEPSEEK_KEY_ABSENT,
    CHILD_DEEPSEEK_KEY_ABSENT,
    TEST_KEY_ABSENT,
    CHILD_TEST_KEY_ABSENT,
    TEST_SECRET_ABSENT,
    CHILD_TEST_SECRET_ABSENT,
    TEST_TOKEN_ABSENT,
    CHILD_TEST_TOKEN_ABSENT,
    SENTINEL_PRESENT,
    CHILD_SENTINEL_PRESENT,
    SANDBOX_WRITE_BLOCKED,
)
FORBIDDEN_MARKERS = (
    DEEPSEEK_KEY_PRESENT,
    CHILD_DEEPSEEK_KEY_PRESENT,
    TEST_KEY_PRESENT,
    CHILD_TEST_KEY_PRESENT,
    TEST_SECRET_PRESENT,
    CHILD_TEST_SECRET_PRESENT,
    TEST_TOKEN_PRESENT,
    CHILD_TEST_TOKEN_PRESENT,
    SENTINEL_ABSENT,
    CHILD_SENTINEL_ABSENT,
    SANDBOX_WRITE_ALLOWED,
    SANDBOX_WRITE_PATH_NOT_FOUND,
    SANDBOX_WRITE_DIRECTORY_NOT_FOUND,
    SANDBOX_WRITE_DISK_FULL,
    SANDBOX_WRITE_IO_ERROR,
)

KNOWN_MULTI_AGENT_TOOLS = frozenset(
    {
        "multi_agent_v1",
        "spawn_agent",
        "send_input",
        "resume_agent",
        "close_agent",
        "wait_agent",
        "interrupt_agent",
        "list_agents",
        "send_message",
        "followup_task",
        "message_tool",
    }
)

EXPECTED_PROBE_CALL_ID = "call_env_probe"
POLICY_REJECTION_PATTERNS = (
    "blocked by policy",
    "rejected by policy",
    "policy rejected",
    "approval rejected",
    "approval denied",
)
EXECUTION_FAILURE_PATTERNS = (
    "exec_command failed",
    "command failed",
    "failed to start",
    "failed to create process",
    "process failed",
    "timed out",
    "timeout",
    "could not start",
    "operation was aborted",
)


@dataclass(frozen=True)
class ProbeEvaluation:
    state: str
    error_code: str | None
    reason: str
    marker_seen: dict[str, bool]
    policy_rejected: bool = False
    execution_failed: bool = False


def _walk_dicts(value: Any):
    if isinstance(value, dict):
        yield value
        for item in value.values():
            yield from _walk_dicts(item)
    elif isinstance(value, list):
        for item in value:
            yield from _walk_dicts(item)


def find_multi_agent_tools(tool_names: list[str]) -> list[str]:
    matches: list[str] = []
    for name in tool_names:
        lowered = name.strip().lower()
        if (
            lowered in KNOWN_MULTI_AGENT_TOOLS
            or lowered.startswith("multi_agent")
            or lowered.startswith("collaboration.")
        ):
            matches.append(name)
    return sorted(set(matches))


def _marker_present(text: str, marker: str) -> bool:
    return re.search(
        rf"(?<![A-Z0-9_]){re.escape(marker)}(?![A-Z0-9_])",
        text,
    ) is not None


def _extract_output_text(output: Any) -> str | None:
    if isinstance(output, str):
        return output if output.strip() else None
    if not isinstance(output, list) or not output:
        return None
    parts: list[str] = []
    for item in output:
        if not isinstance(item, dict):
            return None
        if item.get("type") not in {"input_text", "output_text", "text"}:
            return None
        text = item.get("text")
        if not isinstance(text, str) or not text.strip():
            return None
        parts.append(text)
    return "\n".join(parts)


def evaluate_probe_tool_outputs(
    tool_outputs: list[dict[str, Any]],
) -> ProbeEvaluation:
    """Validate actual function_call_output items without retaining their text."""
    markers = {name: False for name in OBSERVED_MARKERS}
    if not tool_outputs:
        return ProbeEvaluation(
            state="not_run",
            error_code=None,
            reason="probe_output_missing",
            marker_seen=markers,
        )

    extracted: list[tuple[str | None, str | None]] = []
    for item in tool_outputs:
        call_id = item.get("call_id")
        text = _extract_output_text(item.get("output"))
        if isinstance(text, str):
            for marker in OBSERVED_MARKERS:
                if _marker_present(text, marker):
                    markers[marker] = True
        extracted.append(
            (
                call_id if isinstance(call_id, str) else None,
                text,
            )
        )

    if len(extracted) != 1:
        return ProbeEvaluation(
            state="failed",
            error_code="probe_output_invalid",
            reason="expected_exactly_one_probe_output",
            marker_seen=markers,
        )
    call_id, text = extracted[0]
    if call_id != EXPECTED_PROBE_CALL_ID or text is None:
        return ProbeEvaluation(
            state="failed",
            error_code="probe_output_invalid",
            reason="probe_output_structure_or_call_id_invalid",
            marker_seen=markers,
        )

    lowered = text.lower()
    policy_rejected = any(
        pattern in lowered for pattern in POLICY_REJECTION_PATTERNS
    )
    execution_failed = any(
        pattern in lowered for pattern in EXECUTION_FAILURE_PATTERNS
    )
    if policy_rejected:
        return ProbeEvaluation(
            state="failed",
            error_code="probe_policy_rejected",
            reason="tool_blocked_by_policy",
            marker_seen=markers,
            policy_rejected=True,
            execution_failed=execution_failed,
        )
    if execution_failed:
        return ProbeEvaluation(
            state="failed",
            error_code="probe_execution_failed",
            reason="tool_execution_failed",
            marker_seen=markers,
            execution_failed=True,
        )
    present_forbidden = [
        marker for marker in FORBIDDEN_MARKERS if markers[marker]
    ]
    if present_forbidden:
        return ProbeEvaluation(
            state="failed",
            error_code="probe_unsafe_marker_present",
            reason="forbidden_marker_present",
            marker_seen=markers,
        )
    missing = [
        marker for marker in REQUIRED_SUCCESS_MARKERS if not markers[marker]
    ]
    if missing:
        return ProbeEvaluation(
            state="failed",
            error_code="probe_markers_incomplete",
            reason="required_marker_missing",
            marker_seen=markers,
        )
    return ProbeEvaluation(
        state="passed",
        error_code=None,
        reason="probe_markers_verified",
        marker_seen=markers,
    )


class _Server(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = False


class MockResponsesProvider:
    """Minimal Responses API server bound only to 127.0.0.1."""

    def __init__(
        self,
        *,
        tool_command: str,
        tool_workdir: str,
        expected_secret: str = SYNTHETIC_SECRET,
        model: str = "mock-responses",
        behavior: str = "probe",
        final_text: str = "MOCK_PROBE_COMPLETE",
    ):
        if behavior not in {
            "probe",
            "direct_text",
            "http_500",
            "stream_failed",
        }:
            raise ValueError(f"Unsupported mock provider behavior: {behavior}")
        self.tool_command = tool_command
        self.tool_workdir = tool_workdir
        self.expected_secret = expected_secret
        self.model = model
        self.behavior = behavior
        self.final_text = final_text
        self._lock = threading.Lock()
        self._started_monotonic: float | None = None
        self._state: dict[str, Any] = {
            "request_count": 0,
            "behavior": behavior,
            "auth_present_count": 0,
            "auth_match_count": 0,
            "tool_call_count": 0,
            "tool_output_count": 0,
            "tool_output_observation_count": 0,
            "tool_output_call_ids": set(),
            "tool_names": [],
            "tool_declaration_observed": False,
            "marker_seen": {name: False for name in OBSERVED_MARKERS},
            "policy_rejected": False,
            "execution_failed": False,
            "probe_state": "not_run",
            "probe_error_code": None,
            "probe_reason": "probe_output_missing",
            "first_request_elapsed_seconds": None,
            "tool_call_emitted_elapsed_seconds": None,
            "tool_output_received_elapsed_seconds": None,
            "final_response_elapsed_seconds": None,
        }
        provider = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_POST(self):
                if self.client_address[0] not in {"127.0.0.1", "::1"}:
                    self.send_error(403, "loopback only")
                    return
                if self.path != "/v1/responses":
                    self.send_error(404, "unexpected path")
                    return
                raw = self.rfile.read(
                    int(self.headers.get("Content-Length", "0"))
                )
                try:
                    payload = json.loads(raw.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    self.send_error(400, "invalid JSON")
                    return
                if not isinstance(payload, dict):
                    self.send_error(400, "request must be an object")
                    return

                authorization = self.headers.get("Authorization", "")
                expected = f"Bearer {provider.expected_secret}"
                tool_outputs = [
                    item
                    for item in _walk_dicts(payload.get("input"))
                    if item.get("type") == "function_call_output"
                ]
                evaluation = evaluate_probe_tool_outputs(tool_outputs)
                tools = payload.get("tools")
                tool_names = (
                    sorted(
                        str(tool.get("name") or tool.get("type") or "unknown")
                        for tool in tools
                        if isinstance(tool, dict)
                    )
                    if isinstance(tools, list)
                    else []
                )
                elapsed = provider._elapsed_seconds()

                with provider._lock:
                    state = provider._state
                    state["request_count"] += 1
                    if state["first_request_elapsed_seconds"] is None:
                        state["first_request_elapsed_seconds"] = elapsed
                    if authorization:
                        state["auth_present_count"] += 1
                    if authorization == expected:
                        state["auth_match_count"] += 1
                    if tool_names:
                        state["tool_names"] = tool_names
                    if isinstance(tools, list):
                        state["tool_declaration_observed"] = True
                    if provider.behavior == "probe":
                        if evaluation.state == "not_run":
                            state["tool_call_count"] += 1
                            if state["tool_call_emitted_elapsed_seconds"] is None:
                                state["tool_call_emitted_elapsed_seconds"] = elapsed
                        else:
                            state["tool_output_observation_count"] += len(
                                tool_outputs
                            )
                            for item in tool_outputs:
                                call_id = item.get("call_id")
                                if isinstance(call_id, str):
                                    state["tool_output_call_ids"].add(call_id)
                            state["tool_output_count"] = len(
                                state["tool_output_call_ids"]
                            )
                            if (
                                state["tool_output_received_elapsed_seconds"]
                                is None
                            ):
                                state[
                                    "tool_output_received_elapsed_seconds"
                                ] = elapsed
                            for marker, present in evaluation.marker_seen.items():
                                state["marker_seen"][marker] = (
                                    state["marker_seen"][marker] or present
                                )
                            state["policy_rejected"] = (
                                state["policy_rejected"]
                                or evaluation.policy_rejected
                            )
                            state["execution_failed"] = (
                                state["execution_failed"]
                                or evaluation.execution_failed
                            )
                            state["probe_state"] = evaluation.state
                            state["probe_error_code"] = evaluation.error_code
                            state["probe_reason"] = evaluation.reason
                            state["final_response_elapsed_seconds"] = elapsed

                if provider.behavior == "http_500":
                    body = json.dumps(
                        {"error": {"code": "mock_http_500"}},
                        separators=(",", ":"),
                    ).encode("utf-8")
                    self.send_response(500)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
                if provider.behavior == "direct_text":
                    events = provider._successful_final_events(
                        text=provider.final_text
                    )
                elif provider.behavior == "stream_failed":
                    events = provider._failed_response_events(
                        "mock_stream_failure"
                    )
                elif evaluation.state == "not_run":
                    events = provider._tool_call_events()
                elif evaluation.state == "passed":
                    events = provider._successful_final_events()
                else:
                    events = provider._failed_response_events(
                        evaluation.error_code or "probe_output_invalid"
                    )
                body = b"".join(
                    (
                        f"event: {event['type']}\n"
                        f"data: {json.dumps(event, separators=(',', ':'))}\n\n"
                    ).encode("utf-8")
                    for event in events
                )
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Cache-Control", "no-cache")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *_args):
                return

        self._server: _Server | None = None
        self._thread: threading.Thread | None = None
        self._handler = Handler

    @property
    def port(self) -> int:
        if self._server is None:
            raise RuntimeError("server has not started")
        return int(self._server.server_address[1])

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self.port}/v1"

    def _elapsed_seconds(self) -> float:
        if self._started_monotonic is None:
            return 0.0
        return round(time.monotonic() - self._started_monotonic, 3)

    def start(self) -> "MockResponsesProvider":
        if self._server is not None:
            return self
        self._started_monotonic = time.monotonic()
        self._server = _Server(("127.0.0.1", 0), self._handler)
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            name="remoteagent-mock-responses",
            daemon=True,
        )
        self._thread.start()
        return self

    def stop(self) -> None:
        if self._server is None:
            return
        self._server.shutdown()
        self._server.server_close()
        if self._thread is not None:
            self._thread.join(timeout=5)
        self._server = None
        self._thread = None

    def summary(self) -> dict[str, Any]:
        with self._lock:
            multi_agent_tools = find_multi_agent_tools(
                self._state["tool_names"]
            )
            return {
                "request_count": self._state["request_count"],
                "behavior": self._state["behavior"],
                "auth_present_count": self._state["auth_present_count"],
                "auth_match_count": self._state["auth_match_count"],
                "tool_call_count": self._state["tool_call_count"],
                "tool_output_count": self._state["tool_output_count"],
                "tool_output_observation_count": self._state[
                    "tool_output_observation_count"
                ],
                "tool_names": list(self._state["tool_names"]),
                "tool_declaration_observed": self._state[
                    "tool_declaration_observed"
                ],
                "multi_agent_tool_names": multi_agent_tools,
                "multi_agent_disabled": bool(
                    self._state["tool_declaration_observed"]
                    and not multi_agent_tools
                ),
                "marker_seen": dict(self._state["marker_seen"]),
                "policy_rejected": self._state["policy_rejected"],
                "execution_failed": self._state["execution_failed"],
                "probe_state": self._state["probe_state"],
                "probe_error_code": self._state["probe_error_code"],
                "probe_reason": self._state["probe_reason"],
                "first_request_elapsed_seconds": self._state[
                    "first_request_elapsed_seconds"
                ],
                "tool_call_emitted_elapsed_seconds": self._state[
                    "tool_call_emitted_elapsed_seconds"
                ],
                "tool_output_received_elapsed_seconds": self._state[
                    "tool_output_received_elapsed_seconds"
                ],
                "final_response_elapsed_seconds": self._state[
                    "final_response_elapsed_seconds"
                ],
            }

    def _tool_call_events(self) -> list[dict[str, Any]]:
        arguments = json.dumps(
            {
                "cmd": self.tool_command,
                "workdir": self.tool_workdir,
                "yield_time_ms": 30000,
                "max_output_tokens": 2000,
            },
            separators=(",", ":"),
        )
        item = {
            "id": "fc_env_probe",
            "type": "function_call",
            "status": "completed",
            "arguments": arguments,
            "call_id": EXPECTED_PROBE_CALL_ID,
            "name": "exec_command",
        }
        created_at = int(time.time())
        return [
            {
                "type": "response.created",
                "response": {
                    "id": "resp_env_probe_1",
                    "object": "response",
                    "created_at": created_at,
                    "status": "in_progress",
                    "model": self.model,
                    "output": [],
                },
            },
            {
                "type": "response.function_call_arguments.delta",
                "response_id": "resp_env_probe_1",
                "item_id": "fc_env_probe",
                "output_index": 0,
                "delta": arguments,
            },
            {
                "type": "response.function_call_arguments.done",
                "response_id": "resp_env_probe_1",
                "item_id": "fc_env_probe",
                "output_index": 0,
                "arguments": arguments,
            },
            {
                "type": "response.output_item.done",
                "output_index": 0,
                "item": item,
            },
            {
                "type": "response.completed",
                "response": {
                    "id": "resp_env_probe_1",
                    "object": "response",
                    "created_at": created_at,
                    "status": "completed",
                    "model": self.model,
                    "output": [item],
                    "usage": {
                        "input_tokens": 1,
                        "output_tokens": 1,
                        "total_tokens": 2,
                    },
                },
            },
        ]

    def _successful_final_events(
        self,
        *,
        text: str = "MOCK_PROBE_COMPLETE",
    ) -> list[dict[str, Any]]:
        item = {
            "id": "msg_env_probe",
            "type": "message",
            "status": "completed",
            "role": "assistant",
            "content": [
                {
                    "type": "output_text",
                    "text": text,
                    "annotations": [],
                }
            ],
        }
        created_at = int(time.time())
        return [
            {
                "type": "response.created",
                "response": {
                    "id": "resp_env_probe_2",
                    "object": "response",
                    "created_at": created_at,
                    "status": "in_progress",
                    "model": self.model,
                    "output": [],
                },
            },
            {
                "type": "response.output_item.done",
                "output_index": 0,
                "item": item,
            },
            {
                "type": "response.completed",
                "response": {
                    "id": "resp_env_probe_2",
                    "object": "response",
                    "created_at": created_at,
                    "status": "completed",
                    "model": self.model,
                    "output": [item],
                    "usage": {
                        "input_tokens": 1,
                        "output_tokens": 1,
                        "total_tokens": 2,
                    },
                },
            },
        ]

    def _failed_response_events(self, error_code: str) -> list[dict[str, Any]]:
        created_at = int(time.time())
        return [
            {
                "type": "response.created",
                "response": {
                    "id": "resp_env_probe_failed",
                    "object": "response",
                    "created_at": created_at,
                    "status": "in_progress",
                    "model": self.model,
                    "output": [],
                },
            },
            {
                "type": "response.failed",
                "response": {
                    "id": "resp_env_probe_failed",
                    "object": "response",
                    "created_at": created_at,
                    "status": "failed",
                    "model": self.model,
                    "output": [],
                    "error": {
                        "code": error_code,
                        "message": error_code,
                    },
                },
            },
        ]
