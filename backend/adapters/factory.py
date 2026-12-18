"""Worker adapter selection with explicit, fail-fast configuration."""

from __future__ import annotations

from backend.adapters.base import AgentAdapter
from backend.adapters.codex_adapter import CodexAdapter
from backend.adapters.codex_provider import resolve_provider
from backend.adapters.mock_adapter import MockAdapter
from backend.settings import Settings

ADAPTER_TYPES = {"codex", "mock"}
MOCK_ALLOWED_ENVIRONMENTS = {"development", "test"}


class AdapterConfigurationError(RuntimeError):
    """The configured Worker adapter cannot be created safely."""


def create_worker_adapter(*, session_factory, settings: Settings) -> AgentAdapter:
    """Create the Worker adapter selected by ``settings.worker_adapter``.

    ``worker_adapter`` selects the adapter implementation (codex/mock) while
    ``codex_provider`` selects the Codex model provider (openai/deepseek).
    Unknown or invalid configurations raise immediately instead of falling
    back to a mock adapter.
    """
    adapter_type = (settings.worker_adapter or "").strip().lower()
    if not adapter_type:
        raise AdapterConfigurationError(
            "REMOTE_AGENT_WORKER_ADAPTER must not be empty"
        )
    if adapter_type == "codex":
        try:
            resolve_provider(settings)
        except Exception as exc:
            raise AdapterConfigurationError(
                f"Invalid Codex provider configuration: {exc}"
            ) from exc
        try:
            return CodexAdapter(session_factory, settings)
        except Exception as exc:
            raise AdapterConfigurationError(
                f"Could not construct CodexAdapter: {exc}"
            ) from exc
    if adapter_type == "mock":
        environment = (settings.app_env or "").strip().lower()
        if environment not in MOCK_ALLOWED_ENVIRONMENTS:
            raise AdapterConfigurationError(
                "The mock Worker adapter is only allowed when app_env is "
                f"one of {sorted(MOCK_ALLOWED_ENVIRONMENTS)}; got {environment!r}"
            )
        return MockAdapter(progress_interval=settings.worker_progress_interval)
    raise AdapterConfigurationError(
        f"Unsupported Worker adapter {adapter_type!r}; expected one of "
        f"{sorted(ADAPTER_TYPES)}"
    )
