"""Provider selection and per-provider runtime environment for Codex.

Provider configuration is intentionally decoupled from TaskService, Worker, and
the Supervisor.  A ProviderSpec maps a provider name to its isolated CODEX_HOME,
config template, model, and credential source.  Credential values are injected
only into the child-process environment for the selected provider and are never
logged or persisted to config files.
"""

from __future__ import annotations

from dataclasses import dataclass

from backend.adapters.codex_cli import CodexCliError
from backend.security.credential_store import CredentialNotFoundError, get_credential_store
from backend.settings import Settings

SUPPORTED_PROVIDERS = {"openai", "deepseek"}


@dataclass(frozen=True)
class ProviderSpec:
    name: str
    home: str
    config_template: str
    model: str | None
    node_exe: str
    js_entry: str
    expected_version: str
    model_catalog: str | None
    env_key_name: str | None
    credential_target: str | None
    # True when the upstream Responses API is stateless (no previous_response_id),
    # which means native-session resume cannot be assumed to work.
    stateless_responses: bool


def resolve_provider(settings: Settings) -> ProviderSpec:
    name = (settings.codex_provider or "openai").strip().lower()
    if name not in SUPPORTED_PROVIDERS:
        raise CodexCliError(
            f"Unsupported Codex provider {name!r}; expected one of {sorted(SUPPORTED_PROVIDERS)}"
        )
    if name == "openai":
        return ProviderSpec(
            name="openai",
            home=settings.codex_home,
            config_template=settings.codex_config_template,
            model=settings.codex_model,
            node_exe=settings.codex_node_exe,
            js_entry=settings.codex_js_entry,
            expected_version=settings.codex_expected_version,
            model_catalog=None,
            env_key_name=None,
            credential_target=None,
            stateless_responses=False,
        )
    return ProviderSpec(
        name="deepseek",
        home=settings.codex_deepseek_home,
        config_template=settings.codex_deepseek_config_template,
        model=settings.codex_deepseek_model,
        node_exe=settings.codex_deepseek_node_exe,
        js_entry=settings.codex_deepseek_js_entry,
        expected_version=settings.codex_deepseek_expected_version,
        model_catalog=settings.codex_deepseek_model_catalog,
        env_key_name="DEEPSEEK_API_KEY",
        credential_target="RemoteAgent/Codex/deepseek",
        stateless_responses=True,
    )


def build_provider_env(settings: Settings, spec: ProviderSpec, *, store=None) -> dict[str, str]:
    """Return extra child-environment entries for the selected provider.

    The returned dict contains only the provider credential variable (if any)
    and the optional proxy variables.  Callers must pass it through
    ``codex_cli.build_env(..., extra=...)`` so the normal whitelist still applies.
    """
    store = store or get_credential_store()
    extra: dict[str, str] = {}
    if spec.env_key_name and spec.credential_target:
        try:
            value = store.get(spec.credential_target)
        except CredentialNotFoundError as exc:
            raise CodexCliError(
                f"Missing credential for provider {spec.name!r}; configure it with "
                f"'python -m backend.security.credential_store set --provider {spec.name}'"
            ) from exc
        extra[spec.env_key_name] = value
    if settings.codex_proxy_url:
        for key in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"):
            extra[key] = settings.codex_proxy_url
        extra["NO_PROXY"] = settings.codex_no_proxy
    return extra
