from pathlib import Path

import pytest

from backend.adapters.codex_cli import CodexCliError, _ENV_WHITELIST, build_env
from backend.adapters.codex_provider import build_provider_env, resolve_provider
from backend.security.credential_store import InMemoryCredentialStore
from backend.settings import Settings


def test_default_provider_is_openai():
    spec = resolve_provider(Settings())
    assert spec.name == "openai"
    assert spec.home == "D:/RemoteAgent/data/codex_home"
    assert spec.config_template == "D:/RemoteAgent/config/codex/config.toml"
    assert spec.model is None
    assert spec.env_key_name is None
    assert spec.credential_target is None
    assert spec.stateless_responses is False


def test_deepseek_provider_spec():
    settings = Settings(codex_provider="deepseek")
    spec = resolve_provider(settings)
    assert spec.name == "deepseek"
    assert spec.home == "D:/RemoteAgent/data/codex_home_deepseek"
    assert spec.config_template == "D:/RemoteAgent/config/codex/deepseek_config.toml"
    assert spec.model == "deepseek-flash"
    assert spec.node_exe == "D:/nodejs/node.exe"
    assert spec.js_entry == "D:/RemoteAgent/tools/codex-0.164.0/node_modules/@openai/codex/bin/codex.js"
    assert spec.expected_version == "0.164.0"
    assert spec.model_catalog == "D:/RemoteAgent/config/codex/deepseek_models.json"
    assert spec.env_key_name == "DEEPSEEK_API_KEY"
    assert spec.credential_target == "RemoteAgent/Codex/deepseek"
    assert spec.stateless_responses is True


def test_provider_homes_are_isolated():
    openai = resolve_provider(Settings())
    deepseek = resolve_provider(Settings(codex_provider="deepseek"))
    assert openai.home != deepseek.home
    assert openai.config_template != deepseek.config_template
    assert openai.js_entry != deepseek.js_entry
    assert openai.expected_version != deepseek.expected_version


def test_unsupported_provider_is_rejected():
    with pytest.raises(CodexCliError, match="Unsupported"):
        resolve_provider(Settings(codex_provider="anthropic"))


def test_deepseek_template_uses_env_key_and_never_embeds_a_key():
    text = Path("D:/RemoteAgent/config/codex/deepseek_config.toml").read_text(encoding="utf-8")
    assert 'model = "deepseek-flash"' in text
    assert 'env_key = "DEEPSEEK_API_KEY"' in text
    assert 'base_url = "https://api.deepseek.com/"' in text
    assert 'wire_api = "responses"' in text
    assert "requires_openai_auth = false" in text
    assert "deepseek_models.json" in text
    assert "experimental_bearer_token" not in text
    # No plausible secret value is baked into the template.
    assert "sk-" not in text


def test_deepseek_model_catalog_declares_flash_image_modality():
    import json

    catalog = json.loads(
        Path("D:/RemoteAgent/config/codex/deepseek_models.json").read_text(encoding="utf-8")
    )
    models = {m.get("slug") or m.get("id"): m for m in catalog.get("models", [])}
    assert "deepseek-flash" in models
    assert models["deepseek-flash"]["input_modalities"] == ["text", "image"]


def test_build_provider_env_injects_key_only_for_deepseek():
    store = InMemoryCredentialStore({"RemoteAgent/Codex/deepseek": "fake-deepseek-key"})
    deepseek = resolve_provider(Settings(codex_provider="deepseek"))
    extra = build_provider_env(Settings(codex_provider="deepseek"), deepseek, store=store)
    assert extra == {"DEEPSEEK_API_KEY": "fake-deepseek-key"}

    openai = resolve_provider(Settings())
    assert build_provider_env(Settings(), openai, store=store) == {}


def test_missing_credential_fails_closed():
    deepseek = resolve_provider(Settings(codex_provider="deepseek"))
    with pytest.raises(CodexCliError, match="Missing credential"):
        build_provider_env(
            Settings(codex_provider="deepseek"), deepseek, store=InMemoryCredentialStore()
        )


def test_proxy_env_is_added_only_when_configured():
    openai = resolve_provider(Settings())
    proxied = build_provider_env(
        Settings(codex_proxy_url="http://127.0.0.1:7897"), openai, store=InMemoryCredentialStore()
    )
    assert proxied["HTTP_PROXY"] == "http://127.0.0.1:7897"
    assert proxied["HTTPS_PROXY"] == "http://127.0.0.1:7897"
    assert proxied["ALL_PROXY"] == "http://127.0.0.1:7897"
    assert proxied["NO_PROXY"] == "127.0.0.1,localhost,::1"

    unproxied = build_provider_env(Settings(), openai, store=InMemoryCredentialStore())
    assert "HTTP_PROXY" not in unproxied
    assert "DEEPSEEK_API_KEY" not in unproxied


def test_env_whitelist_never_contains_auth_variables():
    for name in ("DEEPSEEK_API_KEY", "CODEX_API_KEY", "CODEX_ACCESS_TOKEN", "OPENAI_API_KEY"):
        assert name not in _ENV_WHITELIST


def test_build_env_forwards_provider_extra_without_whitelisting_secrets():
    from backend.adapters.codex_cli import CodexCliPaths

    paths = CodexCliPaths(
        node_exe="D:/nodejs/node.exe",
        js_entry="D:/x/codex.js",
        codex_home="D:/RemoteAgent/data/codex_home_deepseek",
        expected_version="0.148.0",
        config_template="D:/RemoteAgent/config/codex/deepseek_config.toml",
    )
    env = build_env(paths, extra={"DEEPSEEK_API_KEY": "fake-key"})
    assert env["CODEX_HOME"] == "D:/RemoteAgent/data/codex_home_deepseek"
    assert env["DEEPSEEK_API_KEY"] == "fake-key"
    # The key is passed via `extra`, not because it is whitelisted.
    assert "DEEPSEEK_API_KEY" not in _ENV_WHITELIST
