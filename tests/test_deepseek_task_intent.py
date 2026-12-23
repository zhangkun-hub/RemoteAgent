from __future__ import annotations

import json
import logging

import httpx
import pytest

import backend.channels.deepseek_task_intent as deepseek_task_intent
from backend.channels.deepseek_task_intent import (
    DEEPSEEK_API_BASE_URL,
    DEEPSEEK_RESPONSES_PATH,
    DEEPSEEK_TASK_INTENT_CREDENTIAL_TARGET,
    DeepSeekTaskIntentInterpreter,
    _effective_proxy_url,
)
from backend.channels.task_intent import (
    MAX_TASK_INTENT_PROMPT_CHARACTERS,
    TaskIntentErrorCode,
    TaskIntentInterpreterError,
    TaskIntentValidationError,
)
from backend.security.credential_store import InMemoryCredentialStore


SYNTHETIC_API_KEY = "sk-synthetic-deepseek-review-secret"
SYNTHETIC_PROMPT = "PRIVATE_SYNTHETIC_USER_PROMPT_DO_NOT_LOG"


class CountingCredentialStore(InMemoryCredentialStore):
    def __init__(self, values=None):
        super().__init__(values)
        self.get_calls = 0
        self.targets = []

    def get(self, target: str) -> str:
        self.get_calls += 1
        self.targets.append(target)
        return super().get(target)


def _intent_payload(**overrides):
    payload = {
        "intent": "submit_task",
        "prompt": "Inspect the selected project for potential problems.",
        "project_hint": r"D:\DMRG-data-processing",
        "session_hint": "main",
    }
    payload.update(overrides)
    return payload


def _response_envelope(
    *,
    model_text: str | None = None,
    top_status: str = "completed",
    message_status: str = "completed",
    output=None,
):
    if model_text is None:
        model_text = json.dumps(
            _intent_payload(),
            ensure_ascii=False,
        )
    if output is None:
        output = [
            {
                "type": "message",
                "role": "assistant",
                "status": message_status,
                "content": [
                    {
                        "type": "output_text",
                        "text": model_text,
                    }
                ],
            }
        ]
    return {
        "status": top_status,
        "output": output,
    }


def _http_response(body, *, status_code: int = 200):
    if isinstance(body, (bytes, bytearray)):
        content = bytes(body)
    elif isinstance(body, str):
        content = body.encode("utf-8")
    else:
        content = json.dumps(body, ensure_ascii=False).encode("utf-8")
    return httpx.Response(
        status_code,
        content=content,
        headers={"Content-Type": "application/json"},
    )


def _interpreter(
    handler,
    *,
    store=None,
    **overrides,
):
    requests = []

    def capture(request):
        requests.append(request)
        return handler(request)

    interpreter = DeepSeekTaskIntentInterpreter(
        credential_store=store,
        transport=httpx.MockTransport(capture),
        **overrides,
    )
    return interpreter, requests


def test_valid_response_returns_validated_intent_and_sends_strict_request():
    store = CountingCredentialStore(
        {DEEPSEEK_TASK_INTENT_CREDENTIAL_TARGET: SYNTHETIC_API_KEY}
    )
    response_text = json.dumps(_intent_payload(), ensure_ascii=False)
    interpreter, requests = _interpreter(
        lambda _request: _http_response(
            _response_envelope(model_text=response_text)
        ),
        store=store,
    )

    intent = interpreter.interpret(SYNTHETIC_PROMPT)

    assert intent.intent == "submit_task"
    assert intent.prompt == _intent_payload()["prompt"]
    assert intent.project_hint == r"D:\DMRG-data-processing"
    assert intent.session_hint == "main"
    assert store.get_calls == 1
    assert store.targets == [DEEPSEEK_TASK_INTENT_CREDENTIAL_TARGET]
    assert len(requests) == 1
    request = requests[0]
    assert request.method == "POST"
    assert request.url == httpx.URL(
        DEEPSEEK_API_BASE_URL + DEEPSEEK_RESPONSES_PATH
    )
    assert request.headers["authorization"] == f"Bearer {SYNTHETIC_API_KEY}"
    assert request.headers["content-type"] == "application/json"
    body = json.loads(request.content)
    assert body["model"] == "deepseek-flash"
    assert isinstance(body["instructions"], str)
    assert "submit_task" in body["instructions"]
    assert body["input"] == SYNTHETIC_PROMPT
    assert body["reasoning"] == {"effort": "none"}
    assert body["temperature"] == 0
    assert body["max_output_tokens"] == 1024
    assert body["stream"] is False
    assert "tools" not in body
    output_format = body["text"]["format"]
    assert output_format["type"] == "json_schema"
    assert output_format["name"] == "task_intent"
    assert "strict" not in output_format
    assert output_format["schema"] == {
        "type": "object",
        "additionalProperties": False,
        "required": ["intent", "prompt"],
        "properties": {
            "intent": {
                "type": "string",
                "enum": ["submit_task"],
            },
            "prompt": {
                "type": "string",
                "minLength": 1,
                "maxLength": MAX_TASK_INTENT_PROMPT_CHARACTERS,
            },
            "project_hint": {
                "type": ["string", "null"],
                "minLength": 1,
                "maxLength": 1024,
            },
            "session_hint": {
                "type": ["string", "null"],
                "minLength": 1,
                "maxLength": 200,
            },
        },
    }


def test_constructor_does_not_read_credential_and_each_call_does():
    store = CountingCredentialStore(
        {DEEPSEEK_TASK_INTENT_CREDENTIAL_TARGET: SYNTHETIC_API_KEY}
    )
    response_text = json.dumps(_intent_payload())
    interpreter, requests = _interpreter(
        lambda _request: _http_response(
            _response_envelope(model_text=response_text)
        ),
        store=store,
    )
    assert store.get_calls == 0
    assert requests == []

    interpreter.interpret("first request")
    assert store.get_calls == 1
    interpreter.interpret("second request")
    assert store.get_calls == 2
    assert len(requests) == 2


@pytest.mark.parametrize(
    ("payload", "expected_code"),
    [
        (
            _intent_payload(user_id="forged-user"),
            TaskIntentErrorCode.UNKNOWN_FIELD,
        ),
        (
            _intent_payload(policy={"risk": "low"}),
            TaskIntentErrorCode.UNKNOWN_FIELD,
        ),
        (
            _intent_payload(intent="delete_task"),
            TaskIntentErrorCode.UNSUPPORTED_INTENT,
        ),
        (
            _intent_payload(prompt=""),
            TaskIntentErrorCode.EMPTY_PROMPT,
        ),
        (
            _intent_payload(
                prompt="x" * (MAX_TASK_INTENT_PROMPT_CHARACTERS + 1)
            ),
            TaskIntentErrorCode.PROMPT_TOO_LONG,
        ),
    ],
)
def test_model_json_is_revalidated_with_shared_schema(
    payload,
    expected_code,
):
    interpreter, _requests = _interpreter(
        lambda _request: _http_response(
            _response_envelope(model_text=json.dumps(payload))
        ),
        store=InMemoryCredentialStore(
            {DEEPSEEK_TASK_INTENT_CREDENTIAL_TARGET: SYNTHETIC_API_KEY}
        ),
    )

    with pytest.raises(TaskIntentValidationError) as raised:
        interpreter.interpret(SYNTHETIC_PROMPT)

    assert raised.value.code is expected_code


@pytest.mark.parametrize(
    "model_text",
    [
        "not-json",
        '```json\n{"intent":"submit_task","prompt":"Inspect."}\n```',
        '{"intent":"submit_task","intent":"cancel_task","prompt":"x"}',
        '{"intent":"submit_task","prompt":NaN}',
    ],
)
def test_invalid_or_fenced_model_json_is_rejected(model_text):
    interpreter, _requests = _interpreter(
        lambda _request: _http_response(
            _response_envelope(model_text=model_text)
        ),
        store=InMemoryCredentialStore(
            {DEEPSEEK_TASK_INTENT_CREDENTIAL_TARGET: SYNTHETIC_API_KEY}
        ),
    )

    with pytest.raises(TaskIntentValidationError) as raised:
        interpreter.interpret(SYNTHETIC_PROMPT)

    assert raised.value.code is TaskIntentErrorCode.INVALID_OUTPUT_STRUCTURE


def test_empty_model_content_is_rejected():
    interpreter, _requests = _interpreter(
        lambda _request: _http_response(
            _response_envelope(model_text=" \n\t")
        ),
        store=InMemoryCredentialStore(
            {DEEPSEEK_TASK_INTENT_CREDENTIAL_TARGET: SYNTHETIC_API_KEY}
        ),
    )

    with pytest.raises(TaskIntentValidationError) as raised:
        interpreter.interpret(SYNTHETIC_PROMPT)

    assert raised.value.code is TaskIntentErrorCode.INVALID_OUTPUT_STRUCTURE


@pytest.mark.parametrize("status_code", [401, 403, 429, 500])
def test_non_success_http_status_is_fixed_unavailable_without_leaking(
    status_code,
    caplog,
):
    interpreter, requests = _interpreter(
        lambda _request: _http_response(
            {
                "error": SYNTHETIC_API_KEY,
                "detail": SYNTHETIC_PROMPT,
            },
            status_code=status_code,
        ),
        store=InMemoryCredentialStore(
            {DEEPSEEK_TASK_INTENT_CREDENTIAL_TARGET: SYNTHETIC_API_KEY}
        ),
    )

    with caplog.at_level(logging.DEBUG):
        with pytest.raises(TaskIntentInterpreterError) as raised:
            interpreter.interpret(SYNTHETIC_PROMPT)

    assert raised.value.code is TaskIntentErrorCode.INTERPRETER_UNAVAILABLE
    assert str(raised.value) == "interpreter_unavailable"
    assert len(requests) == 1
    assert SYNTHETIC_API_KEY not in str(raised.value)
    assert SYNTHETIC_PROMPT not in str(raised.value)
    assert SYNTHETIC_API_KEY not in caplog.text
    assert SYNTHETIC_PROMPT not in caplog.text


def test_read_timeout_is_fixed_timeout():
    def timeout(request):
        raise httpx.ReadTimeout("synthetic timeout", request=request)

    interpreter, requests = _interpreter(
        timeout,
        store=InMemoryCredentialStore(
            {DEEPSEEK_TASK_INTENT_CREDENTIAL_TARGET: SYNTHETIC_API_KEY}
        ),
    )

    with pytest.raises(TaskIntentInterpreterError) as raised:
        interpreter.interpret(SYNTHETIC_PROMPT)

    assert raised.value.code is TaskIntentErrorCode.INTERPRETER_TIMEOUT
    assert len(requests) == 1


def test_connect_error_is_fixed_unavailable_without_leaking(caplog):
    def connect_error(request):
        raise httpx.ConnectError(
            f"Bearer {SYNTHETIC_API_KEY} input={SYNTHETIC_PROMPT}",
            request=request,
        )

    interpreter, requests = _interpreter(
        connect_error,
        store=InMemoryCredentialStore(
            {DEEPSEEK_TASK_INTENT_CREDENTIAL_TARGET: SYNTHETIC_API_KEY}
        ),
    )

    with caplog.at_level(logging.DEBUG):
        with pytest.raises(TaskIntentInterpreterError) as raised:
            interpreter.interpret(SYNTHETIC_PROMPT)

    assert raised.value.code is TaskIntentErrorCode.INTERPRETER_UNAVAILABLE
    assert str(raised.value) == "interpreter_unavailable"
    assert len(requests) == 1
    assert SYNTHETIC_API_KEY not in str(raised.value)
    assert SYNTHETIC_PROMPT not in str(raised.value)
    assert SYNTHETIC_API_KEY not in caplog.text
    assert SYNTHETIC_PROMPT not in caplog.text


@pytest.mark.parametrize("stored_value", [None, "", "   "])
def test_missing_or_empty_credential_is_fixed_unavailable(stored_value):
    values = {}
    if stored_value is not None:
        values[DEEPSEEK_TASK_INTENT_CREDENTIAL_TARGET] = stored_value
    store = CountingCredentialStore(values)
    interpreter, requests = _interpreter(
        lambda _request: (_ for _ in ()).throw(
            AssertionError("HTTP request must not be sent")
        ),
        store=store,
    )

    with pytest.raises(TaskIntentInterpreterError) as raised:
        interpreter.interpret(SYNTHETIC_PROMPT)

    assert raised.value.code is TaskIntentErrorCode.INTERPRETER_UNAVAILABLE
    assert store.get_calls == 1
    assert requests == []


@pytest.mark.parametrize(
    "envelope",
    [
        [],
        {"status": "in_progress", "output": []},
        {"status": "failed", "output": []},
        _response_envelope(top_status="in_progress"),
        _response_envelope(message_status="in_progress"),
        {"status": "completed", "output": []},
        _response_envelope(output=["not-a-message"]),
        {
            "status": "completed",
            "output": [
                {
                    "type": "function_call",
                    "name": "dangerous_tool",
                    "arguments": "{}",
                }
            ],
        },
        {
            "status": "completed",
            "output": [
                _response_envelope()["output"][0],
                {
                    "type": "message",
                    "role": "assistant",
                    "status": "completed",
                    "content": [
                        {
                            "type": "output_text",
                            "text": json.dumps(_intent_payload()),
                        }
                    ],
                },
            ],
        },
        {
            "status": "completed",
            "output": [
                {
                    "type": "message",
                    "role": "assistant",
                    "status": "completed",
                    "content": [],
                }
            ],
        },
        {
            "status": "completed",
            "output": [
                {
                    "type": "message",
                    "role": "assistant",
                    "status": "completed",
                    "content": [
                        {
                            "type": "reasoning_text",
                            "text": "not output_text",
                        }
                    ],
                }
            ],
        },
    ],
)
def test_invalid_or_tool_response_structure_is_fixed_unavailable(envelope):
    interpreter, requests = _interpreter(
        lambda _request: _http_response(envelope),
        store=InMemoryCredentialStore(
            {DEEPSEEK_TASK_INTENT_CREDENTIAL_TARGET: SYNTHETIC_API_KEY}
        ),
    )

    with pytest.raises(TaskIntentInterpreterError) as raised:
        interpreter.interpret(SYNTHETIC_PROMPT)

    assert raised.value.code is TaskIntentErrorCode.INTERPRETER_UNAVAILABLE
    assert len(requests) == 1


@pytest.mark.parametrize("content", [b"", b"not-json", b"[]"])
def test_invalid_outer_response_json_is_fixed_unavailable(content):
    interpreter, requests = _interpreter(
        lambda _request: _http_response(content),
        store=InMemoryCredentialStore(
            {DEEPSEEK_TASK_INTENT_CREDENTIAL_TARGET: SYNTHETIC_API_KEY}
        ),
    )

    with pytest.raises(TaskIntentInterpreterError) as raised:
        interpreter.interpret(SYNTHETIC_PROMPT)

    assert raised.value.code is TaskIntentErrorCode.INTERPRETER_UNAVAILABLE
    assert len(requests) == 1


@pytest.mark.parametrize(
    ("proxy_url", "no_proxy", "target_host", "expected"),
    [
        (None, "127.0.0.1,localhost,::1", "api.deepseek.com", None),
        ("", "127.0.0.1,localhost,::1", "api.deepseek.com", None),
        (
            "http://127.0.0.1:7897",
            "127.0.0.1,localhost,::1",
            "api.deepseek.com",
            "http://127.0.0.1:7897",
        ),
        ("http://127.0.0.1:7897", "*", "api.deepseek.com", None),
        (
            "http://127.0.0.1:7897",
            "api.deepseek.com",
            "api.deepseek.com",
            None,
        ),
        (
            "http://127.0.0.1:7897",
            "api.deepseek.com:443",
            "api.deepseek.com",
            None,
        ),
        (
            "http://127.0.0.1:7897",
            "api.deepseek.com:",
            "api.deepseek.com",
            "http://127.0.0.1:7897",
        ),
        (
            "http://127.0.0.1:7897",
            "api.deepseek.com:8080",
            "api.deepseek.com",
            "http://127.0.0.1:7897",
        ),
        (
            "http://127.0.0.1:7897",
            "https://api.deepseek.com:",
            "api.deepseek.com",
            "http://127.0.0.1:7897",
        ),
        (
            "http://127.0.0.1:7897",
            "https://api.deepseek.com:443",
            "api.deepseek.com",
            None,
        ),
        (
            "http://127.0.0.1:7897",
            "https://api.deepseek.com:8443",
            "api.deepseek.com",
            "http://127.0.0.1:7897",
        ),
        (
            "http://127.0.0.1:7897",
            ".deepseek.com",
            "api.deepseek.com",
            None,
        ),
        (
            "http://127.0.0.1:7897",
            ".deepseek.com:",
            "api.deepseek.com",
            "http://127.0.0.1:7897",
        ),
        (
            "http://127.0.0.1:7897",
            ".deepseek.com",
            "deepseek.com",
            None,
        ),
        (
            "http://127.0.0.1:7897",
            "*.deepseek.com",
            "api.deepseek.com",
            None,
        ),
        (
            "http://127.0.0.1:7897",
            "*.deepseek.com:",
            "api.deepseek.com",
            "http://127.0.0.1:7897",
        ),
        (
            "http://127.0.0.1:7897",
            "*.deepseek.com",
            "sub.deepseek.com",
            None,
        ),
        (
            "http://127.0.0.1:7897",
            "*.deepseek.com",
            "deepseek.com",
            "http://127.0.0.1:7897",
        ),
        (
            "http://127.0.0.1:7897",
            "notapi.deepseek.com",
            "api.deepseek.com",
            "http://127.0.0.1:7897",
        ),
        (
            "http://127.0.0.1:7897",
            "api.deepseek.com.evil.example",
            "api.deepseek.com",
            "http://127.0.0.1:7897",
        ),
        (
            "http://127.0.0.1:7897",
            "deepseek.com.evil.example",
            "api.deepseek.com",
            "http://127.0.0.1:7897",
        ),
        (
            "http://127.0.0.1:7897",
            "api.deepseek.com",
            "notapi.deepseek.com",
            "http://127.0.0.1:7897",
        ),
        (
            "http://127.0.0.1:7897",
            ".deepseek.com",
            "deepseek.com.evil.example",
            "http://127.0.0.1:7897",
        ),
        (
            "http://127.0.0.1:7897",
            "*.deepseek.com",
            "deepseek.com.evil.example",
            "http://127.0.0.1:7897",
        ),
        (
            "http://127.0.0.1:7897",
            "https://user@api.deepseek.com",
            "api.deepseek.com",
            "http://127.0.0.1:7897",
        ),
        (
            "http://127.0.0.1:7897",
            "https://user:password@api.deepseek.com",
            "api.deepseek.com",
            "http://127.0.0.1:7897",
        ),
        (
            "http://127.0.0.1:7897",
            "https://api.deepseek.com/path",
            "api.deepseek.com",
            "http://127.0.0.1:7897",
        ),
        (
            "http://127.0.0.1:7897",
            "https://api.deepseek.com?query=1",
            "api.deepseek.com",
            "http://127.0.0.1:7897",
        ),
        (
            "http://127.0.0.1:7897",
            "https://api.deepseek.com#fragment",
            "api.deepseek.com",
            "http://127.0.0.1:7897",
        ),
        (
            "http://127.0.0.1:7897",
            "https://[2001:db8::1",
            "api.deepseek.com",
            "http://127.0.0.1:7897",
        ),
        (
            "http://127.0.0.1:7897",
            "[2001:db8::1]:",
            "api.deepseek.com",
            "http://127.0.0.1:7897",
        ),
        (
            "http://127.0.0.1:7897",
            "[2001:db8::1]:443",
            "api.deepseek.com",
            "http://127.0.0.1:7897",
        ),
        (
            "http://127.0.0.1:7897",
            "api.deepseek.com:-1",
            "api.deepseek.com",
            "http://127.0.0.1:7897",
        ),
        (
            "http://127.0.0.1:7897",
            "api.deepseek.com:65536",
            "api.deepseek.com",
            "http://127.0.0.1:7897",
        ),
        (
            "http://127.0.0.1:7897",
            "api.deepseek.com:44x",
            "api.deepseek.com",
            "http://127.0.0.1:7897",
        ),
        (
            "http://127.0.0.1:7897",
            "HTTPS://API.DEEPSEEK.COM:443",
            "API.DEEPSEEK.COM",
            None,
        ),
        (
            "http://127.0.0.1:7897",
            ".DEEPSEEK.COM",
            "Api.DeepSeek.Com",
            None,
        ),
        (
            "http://127.0.0.1:7897",
            "api.deepseek.com:8080,notapi.deepseek.com,*.deepseek.com:443",
            "api.deepseek.com",
            None,
        ),
        (
            "http://127.0.0.1:7897",
            "api.deepseek.com:, https://api.deepseek.com:8443, [2001:db8::1]:",
            "api.deepseek.com",
            "http://127.0.0.1:7897",
        ),
        (
            "http://127.0.0.1:7897",
            " , , ",
            "api.deepseek.com",
            "http://127.0.0.1:7897",
        ),
        (
            "http://127.0.0.1:7897",
            "api.deepseek.com:not-a-port",
            "api.deepseek.com",
            "http://127.0.0.1:7897",
        ),
        (
            "http://127.0.0.1:7897",
            "http://api.deepseek.com",
            "api.deepseek.com",
            "http://127.0.0.1:7897",
        ),
    ],
)
def test_effective_proxy_honors_fixed_target_no_proxy_rules(
    proxy_url,
    no_proxy,
    target_host,
    expected,
):
    assert (
        _effective_proxy_url(
            proxy_url,
            no_proxy,
            target_host=target_host,
        )
        == expected
    )


@pytest.mark.parametrize(
    ("proxy_url", "no_proxy", "expected_proxy"),
    [
        (None, "localhost", None),
        ("http://127.0.0.1:7897", "localhost", "http://127.0.0.1:7897"),
        ("http://127.0.0.1:7897", "api.deepseek.com", None),
    ],
)
def test_client_receives_only_the_effective_proxy(
    monkeypatch,
    proxy_url,
    no_proxy,
    expected_proxy,
):
    captured = {}
    response_text = json.dumps(_intent_payload())

    class RecordingClient:
        def __init__(self, **kwargs):
            captured.update(kwargs)

        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, traceback):
            captured["closed"] = captured.get("closed", 0) + 1
            return False

        def post(self, _path, *, json):
            captured["posted"] = json
            return _http_response(
                _response_envelope(model_text=response_text)
            )

    monkeypatch.setattr(
        deepseek_task_intent.httpx,
        "Client",
        RecordingClient,
    )
    interpreter = DeepSeekTaskIntentInterpreter(
        credential_store=InMemoryCredentialStore(
            {DEEPSEEK_TASK_INTENT_CREDENTIAL_TARGET: SYNTHETIC_API_KEY}
        ),
        timeout_seconds=12.5,
        proxy_url=proxy_url,
        no_proxy=no_proxy,
    )

    interpreter.interpret(SYNTHETIC_PROMPT)

    assert captured["trust_env"] is False
    if expected_proxy is None:
        assert "proxy" not in captured
    else:
        assert captured["proxy"] == expected_proxy
    timeout = captured["timeout"]
    assert isinstance(timeout, httpx.Timeout)
    assert timeout.connect == 12.5
    assert timeout.read == 12.5
    assert timeout.write == 12.5
    assert timeout.pool == 12.5
    assert captured["closed"] == 1


@pytest.mark.parametrize(
    ("failure", "expected_code"),
    [
        (
            httpx.ConnectError("synthetic connection failure"),
            TaskIntentErrorCode.INTERPRETER_UNAVAILABLE,
        ),
        (
            httpx.ReadTimeout("synthetic read timeout"),
            TaskIntentErrorCode.INTERPRETER_TIMEOUT,
        ),
    ],
)
def test_client_timeout_is_configured_and_closed_on_request_failure(
    monkeypatch,
    failure,
    expected_code,
):
    captured = {}

    class RecordingClient:
        def __init__(self, **kwargs):
            captured.update(kwargs)

        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, traceback):
            captured["closed"] = captured.get("closed", 0) + 1
            return False

        def post(self, _path, *, json):
            captured["posted"] = json
            raise failure

    monkeypatch.setattr(
        deepseek_task_intent.httpx,
        "Client",
        RecordingClient,
    )
    interpreter = DeepSeekTaskIntentInterpreter(
        credential_store=InMemoryCredentialStore(
            {DEEPSEEK_TASK_INTENT_CREDENTIAL_TARGET: SYNTHETIC_API_KEY}
        ),
        timeout_seconds=9.5,
    )

    with pytest.raises(TaskIntentInterpreterError) as raised:
        interpreter.interpret(SYNTHETIC_PROMPT)

    assert raised.value.code is expected_code
    timeout = captured["timeout"]
    assert isinstance(timeout, httpx.Timeout)
    assert timeout.connect == 9.5
    assert timeout.read == 9.5
    assert timeout.write == 9.5
    assert timeout.pool == 9.5
    assert captured["closed"] == 1
