"""Loopback-only Mock Responses Provider for explicit CLI/Tool E2E tests.

The server deliberately keeps only structural and boolean evidence. It never
writes request bodies or Authorization header values to disk.
"""

from __future__ import annotations

import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any


SYNTHETIC_SECRET = "sk-test-remoteagent-env-isolation-20261219"
SAFE_SENTINEL_VALUE = "RA-SAFE-SENTINEL-20261219"

DEEPSEEK_KEY_PRESENT = "DEEPSEEK_KEY_PRESENT"
DEEPSEEK_KEY_ABSENT = "DEEPSEEK_KEY_ABSENT"
SENTINEL_PRESENT = "SENTINEL_PRESENT"
SENTINEL_ABSENT = "SENTINEL_ABSENT"
CHILD_DEEPSEEK_KEY_PRESENT = "CHILD_DEEPSEEK_KEY_PRESENT"
CHILD_DEEPSEEK_KEY_ABSENT = "CHILD_DEEPSEEK_KEY_ABSENT"
CHILD_SENTINEL_PRESENT = "CHILD_SENTINEL_PRESENT"
CHILD_SENTINEL_ABSENT = "CHILD_SENTINEL_ABSENT"

OBSERVED_MARKERS = (
    DEEPSEEK_KEY_PRESENT,
    DEEPSEEK_KEY_ABSENT,
    SENTINEL_PRESENT,
    SENTINEL_ABSENT,
    CHILD_DEEPSEEK_KEY_PRESENT,
    CHILD_DEEPSEEK_KEY_ABSENT,
    CHILD_SENTINEL_PRESENT,
    CHILD_SENTINEL_ABSENT,
)


def _walk_dicts(value: Any):
    if isinstance(value, dict):
        yield value
        for item in value.values():
            yield from _walk_dicts(item)
    elif isinstance(value, list):
        for item in value:
            yield from _walk_dicts(item)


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
    ):
        self.tool_command = tool_command
        self.tool_workdir = tool_workdir
        self.expected_secret = expected_secret
        self.model = model
        self._lock = threading.Lock()
        self._state: dict[str, Any] = {
            "request_count": 0,
            "auth_present_count": 0,
            "auth_match_count": 0,
            "tool_call_count": 0,
            "tool_output_count": 0,
            "tool_names": [],
            "marker_seen": {name: False for name in OBSERVED_MARKERS},
            "policy_rejected": False,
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
                tool_outputs = []
                for item in _walk_dicts(payload.get("input")):
                    if item.get("type") == "function_call_output":
                        tool_outputs.append(str(item.get("output", "")))
                tools = payload.get("tools")
                tool_names = sorted(
                    str(tool.get("name") or tool.get("type") or "unknown")
                    for tool in tools
                    if isinstance(tool, dict)
                ) if isinstance(tools, list) else []

                with provider._lock:
                    provider._state["request_count"] += 1
                    if authorization:
                        provider._state["auth_present_count"] += 1
                    if authorization == expected:
                        provider._state["auth_match_count"] += 1
                    if tool_names:
                        provider._state["tool_names"] = tool_names
                    provider._state["tool_output_count"] += len(tool_outputs)
                    for output in tool_outputs:
                        for marker in OBSERVED_MARKERS:
                            if marker in output:
                                provider._state["marker_seen"][marker] = True
                        lowered = output.lower()
                        if "blocked by policy" in lowered or "rejected" in lowered:
                            provider._state["policy_rejected"] = True
                    saw_tool_output = provider._state["tool_output_count"] > 0
                    if not saw_tool_output:
                        provider._state["tool_call_count"] += 1

                events = (
                    provider._tool_call_events()
                    if not saw_tool_output
                    else provider._final_text_events()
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

    def start(self) -> "MockResponsesProvider":
        if self._server is not None:
            return self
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
            return {
                "request_count": self._state["request_count"],
                "auth_present_count": self._state["auth_present_count"],
                "auth_match_count": self._state["auth_match_count"],
                "tool_call_count": self._state["tool_call_count"],
                "tool_output_count": self._state["tool_output_count"],
                "tool_names": list(self._state["tool_names"]),
                "marker_seen": dict(self._state["marker_seen"]),
                "policy_rejected": self._state["policy_rejected"],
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
            "call_id": "call_env_probe",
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

    def _final_text_events(self) -> list[dict[str, Any]]:
        item = {
            "id": "msg_env_probe",
            "type": "message",
            "status": "completed",
            "role": "assistant",
            "content": [
                {
                    "type": "output_text",
                    "text": "MOCK_PROBE_COMPLETE",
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
