from __future__ import annotations

import json
import logging
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from backend.channels.connector_worker import build_connector_runtime
from backend.channels.chat import (
    CHAT_RESPONSE_CHARACTER_LIMIT,
    ChatAdapterError,
    ChatAdapterErrorCode,
    ChatRoute,
)
from backend.channels.deepseek_chat import (
    DEEPSEEK_CHAT_CREDENTIAL_TARGET,
    DeepSeekChatAdapter,
)
from backend.security.channel_credentials import get_channel_secret_target
from backend.security.credential_store import InMemoryCredentialStore
from backend.settings import Settings
from backend.storage.models import Base, ChannelConnector


SYNTHETIC_API_KEY = "sk-synthetic-deepseek-chat-secret"
SYNTHETIC_PROMPT = "PRIVATE_SYNTHETIC_CHAT_PROMPT"


class _CountingCredentialStore(InMemoryCredentialStore):
    def __init__(self, values=None):
        super().__init__(values)
        self.get_calls = 0

    def get(self, target: str) -> str:
        self.get_calls += 1
        return super().get(target)


def _response_envelope(text: str):
    return {
        "status": "completed",
        "output": [
            {
                "type": "message",
                "role": "assistant",
                "status": "completed",
                "content": [
                    {"type": "output_text", "text": text},
                ],
            }
        ],
    }


def _response(body) -> httpx.Response:
    content = json.dumps(body, ensure_ascii=False).encode("utf-8")
    return httpx.Response(
        200,
        content=content,
        headers={"Content-Type": "application/json"},
    )


def _adapter(handler, *, store=None, **overrides):
    requests = []

    def capture(request):
        requests.append(request)
        return handler(request)

    adapter = DeepSeekChatAdapter(
        credential_store=store,
        transport=httpx.MockTransport(capture),
        **overrides,
    )
    return adapter, requests


def test_route_classification_uses_strict_schema_and_no_tools():
    store = _CountingCredentialStore(
        {DEEPSEEK_CHAT_CREDENTIAL_TARGET: SYNTHETIC_API_KEY}
    )
    adapter, requests = _adapter(
        lambda _request: _response(
            _response_envelope('{"route":"chat"}')
        ),
        store=store,
        timeout_seconds=12.5,
        max_output_tokens=768,
    )

    route = adapter.classify(
        text=SYNTHETIC_PROMPT,
        history_text="[CONVERSATION HISTORY]\nUser:\nprevious",
    )

    assert DEEPSEEK_CHAT_CREDENTIAL_TARGET == (
        "RemoteAgent/Codex/deepseek"
    )
    assert route is ChatRoute.CHAT
    assert store.get_calls == 1
    assert len(requests) == 1
    request = requests[0]
    assert request.url == httpx.URL(
        "https://api.deepseek.com/responses"
    )
    assert request.headers["authorization"] == (
        f"Bearer {SYNTHETIC_API_KEY}"
    )
    payload = json.loads(request.content)
    assert payload["model"] == "deepseek-flash"
    assert payload["reasoning"] == {"effort": "none"}
    assert payload["temperature"] == 0
    assert payload["max_output_tokens"] == 128
    assert payload["stream"] is False
    assert "tools" not in payload
    assert SYNTHETIC_PROMPT in payload["input"]
    assert "[CONVERSATION HISTORY]" in payload["input"]
    assert payload["text"]["format"]["type"] == "json_schema"
    assert payload["text"]["format"]["schema"]["properties"]["route"][
        "enum"
    ] == ["chat", "execute_read", "execute_write", "clarify"]


def test_legacy_execute_route_is_normalized_to_read_only():
    adapter, _requests = _adapter(
        lambda _request: _response(
            _response_envelope('{"route":"execute"}')
        ),
        store=InMemoryCredentialStore(
            {DEEPSEEK_CHAT_CREDENTIAL_TARGET: SYNTHETIC_API_KEY}
        ),
    )

    assert adapter.classify(text="检查项目") is ChatRoute.EXECUTE_READ


def test_chat_reply_uses_separate_text_only_request():
    store = _CountingCredentialStore(
        {DEEPSEEK_CHAT_CREDENTIAL_TARGET: SYNTHETIC_API_KEY}
    )
    adapter, requests = _adapter(
        lambda _request: _response(
            _response_envelope("普通聊天的回答。")
        ),
        store=store,
    )

    answer = adapter.respond(
        text=SYNTHETIC_PROMPT,
        history_text="[CONVERSATION HISTORY]\nUser:\nprevious",
    )

    assert answer == "普通聊天的回答。"
    payload = json.loads(requests[0].content)
    assert payload["instructions"] != ""
    assert "tools" not in payload
    assert "text" not in payload
    assert payload["max_output_tokens"] == 1024


@pytest.mark.parametrize(
    "model_text",
    [
        "",
        "not-json",
        '{"route":"chat","extra":"field"}',
        '{"route":"unsupported"}',
        '{"route":"chat","route":"execute"}',
    ],
)
def test_classification_rejects_invalid_or_unknown_output(model_text):
    adapter, _requests = _adapter(
        lambda _request: _response(_response_envelope(model_text)),
        store=InMemoryCredentialStore(
            {DEEPSEEK_CHAT_CREDENTIAL_TARGET: SYNTHETIC_API_KEY}
        ),
    )

    with pytest.raises(ChatAdapterError) as error:
        adapter.classify(text=SYNTHETIC_PROMPT)

    assert error.value.code is ChatAdapterErrorCode.INVALID_OUTPUT


def test_chat_output_rejects_empty_and_too_long_text():
    empty_adapter, _requests = _adapter(
        lambda _request: _response(_response_envelope("   ")),
        store=InMemoryCredentialStore(
            {DEEPSEEK_CHAT_CREDENTIAL_TARGET: SYNTHETIC_API_KEY}
        ),
    )
    with pytest.raises(ChatAdapterError) as empty:
        empty_adapter.respond(text=SYNTHETIC_PROMPT)
    assert empty.value.code is ChatAdapterErrorCode.INVALID_OUTPUT

    long_adapter, _requests = _adapter(
        lambda _request: _response(
            _response_envelope(
                "x" * (CHAT_RESPONSE_CHARACTER_LIMIT + 1)
            )
        ),
        store=InMemoryCredentialStore(
            {DEEPSEEK_CHAT_CREDENTIAL_TARGET: SYNTHETIC_API_KEY}
        ),
    )
    with pytest.raises(ChatAdapterError) as too_long:
        long_adapter.respond(text=SYNTHETIC_PROMPT)
    assert too_long.value.code is ChatAdapterErrorCode.OUTPUT_TOO_LONG


def test_provider_timeouts_and_unavailability_are_fixed_errors():
    def timeout(_request):
        raise httpx.ReadTimeout("synthetic")

    adapter, _requests = _adapter(
        timeout,
        store=InMemoryCredentialStore(
            {DEEPSEEK_CHAT_CREDENTIAL_TARGET: SYNTHETIC_API_KEY}
        ),
    )
    with pytest.raises(ChatAdapterError) as error:
        adapter.respond(text=SYNTHETIC_PROMPT)
    assert error.value.code is ChatAdapterErrorCode.TIMEOUT

    missing, _requests = _adapter(
        lambda _request: _response(_response_envelope("unused")),
        store=InMemoryCredentialStore(),
    )
    with pytest.raises(ChatAdapterError) as unavailable:
        missing.classify(text=SYNTHETIC_PROMPT)
    assert unavailable.value.code is ChatAdapterErrorCode.UNAVAILABLE


def test_chat_adapter_never_logs_prompt_response_or_credential(caplog):
    marker = "PRIVATE_MARKER_MUST_NOT_BE_LOGGED"
    store = InMemoryCredentialStore(
        {DEEPSEEK_CHAT_CREDENTIAL_TARGET: SYNTHETIC_API_KEY}
    )
    adapter, _requests = _adapter(
        lambda _request: _response(_response_envelope(marker)),
        store=store,
    )

    with caplog.at_level(logging.DEBUG):
        assert adapter.respond(text=marker) == marker

    assert marker not in caplog.text
    assert SYNTHETIC_API_KEY not in caplog.text


def test_connector_runtime_injects_chat_adapter_without_reading_secret():
    engine = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    connector_id = uuid4()
    with factory() as db:
        db.add(
            ChannelConnector(
                id=connector_id,
                channel_type="wecom",
                enabled=True,
                bot_id="chat-worker-bot",
                secret_target=get_channel_secret_target(connector_id),
            )
        )
        db.commit()
    store = _CountingCredentialStore()
    runtime = build_connector_runtime(
        connector_id,
        worker_generation=uuid4(),
        session_factory=factory,
        settings=Settings(
            deepseek_chat_enabled=True,
            deepseek_chat_timeout_seconds=17.5,
            deepseek_chat_max_output_tokens=768,
            codex_deepseek_model="deepseek-flash",
        ),
        credential_store=store,
        sdk_loader=lambda: (object, object),
    )

    assert isinstance(
        runtime._inbox_runner._chat_adapter,
        DeepSeekChatAdapter,
    )
    assert runtime._inbox_runner._natural_language_routing_enabled is True
    assert store.get_calls == 0

    disabled_runtime = build_connector_runtime(
        connector_id,
        worker_generation=uuid4(),
        session_factory=factory,
        settings=Settings(deepseek_chat_enabled=False),
        credential_store=store,
        sdk_loader=lambda: (object, object),
    )
    assert disabled_runtime._inbox_runner._chat_adapter is None
    assert (
        disabled_runtime._inbox_runner
        ._natural_language_routing_enabled
        is True
    )
    assert store.get_calls == 0
    engine.dispose()


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("deepseek_chat_timeout_seconds", True),
        ("deepseek_chat_timeout_seconds", 0),
        ("deepseek_chat_timeout_seconds", 61),
        ("deepseek_chat_max_output_tokens", True),
        ("deepseek_chat_max_output_tokens", 127),
        ("deepseek_chat_max_output_tokens", 2049),
    ],
)
def test_chat_settings_reject_invalid_values(field, value):
    with pytest.raises(ValueError):
        Settings(**{field: value})


def test_chat_settings_defaults_are_disabled_and_bounded():
    settings = Settings(_env_file=None)
    assert settings.deepseek_chat_enabled is False
    assert settings.deepseek_chat_timeout_seconds == 30.0
    assert settings.deepseek_chat_max_output_tokens == 1024
