"""Application settings loaded from environment variables."""

from enum import StrEnum
from functools import lru_cache
import re

from pydantic import Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class HpcRuntimeMode(StrEnum):
    DISABLED = "disabled"
    STAGING_ONLY = "staging_only"
    SUBMIT = "submit"


class Settings(BaseSettings):
    app_name: str = "RemoteAgent"
    log_level: str = "INFO"
    log_file: str | None = None
    database_url: str = "sqlite:///D:/RemoteAgent/data/remote_agent.db"
    app_env: str = "development"
    development_auth_enabled: bool = False
    development_user_id: str | None = None
    auth_session_ttl_hours: float = Field(default=12.0, gt=0, le=24 * 30)
    auth_session_idle_timeout_minutes: float = Field(default=60.0, gt=0, le=60 * 24 * 30)
    auth_cookie_secure: bool = False
    auth_cookie_samesite: str = "lax"
    auth_cookie_name: str = "remoteagent_session"
    auth_production_cookie_name: str = "__Host-remoteagent_session"
    auth_allowed_origins: list[str] = Field(default_factory=list)
    auth_login_max_failures: int = Field(default=5, ge=1, le=100)
    auth_login_window_seconds: float = Field(default=900.0, gt=0, le=86400)
    auth_last_seen_update_seconds: float = Field(default=300.0, ge=0, le=3600)
    allowed_project_roots: list[str] = Field(default_factory=list)
    managed_projects_root: str = "D:/RemoteAgent/projects"
    conversation_workspace_root: str = "D:/RemoteAgentData/Workspace"
    conversation_history_max_chars: int = Field(
        default=32_000,
        ge=512,
        le=1_000_000,
    )
    conversation_history_max_message_chars: int = Field(
        default=8_000,
        ge=256,
        le=100_000,
    )
    connector_runtime_enabled: bool = False
    connector_runtime_poll_interval_seconds: float = Field(
        default=1.0,
        gt=0,
        le=60,
    )
    hpc_runtime_mode: HpcRuntimeMode = HpcRuntimeMode.DISABLED
    hpc_remote_root: str | None = None
    hpc_ssh_path: str = r"C:\Windows\System32\OpenSSH\ssh.exe"
    hpc_scp_path: str = r"C:\Windows\System32\OpenSSH\scp.exe"
    hpc_connect_timeout_seconds: int = Field(default=10, gt=0, le=60)
    hpc_command_timeout_seconds: float = Field(
        default=30.0,
        gt=0,
        le=600,
    )
    hpc_max_output_bytes: int = Field(
        default=1024 * 1024,
        ge=1024,
        le=16 * 1024 * 1024,
    )
    hpc_poll_interval_seconds: float = Field(
        default=30.0,
        gt=0,
        le=3600,
    )
    hpc_lease_seconds: float = Field(
        default=120.0,
        ge=5,
        le=3600,
    )
    hpc_runtime_backoff_seconds: float = Field(
        default=5.0,
        gt=0,
        le=300,
    )
    hpc_dmrg_binary_path: str | None = None
    hpc_dmrg_binary_sha256: str | None = None
    hpc_local_file_root: str = "D:/RemoteAgent/downloads/hpc"
    worker_id: str | None = None
    worker_poll_interval: float = Field(default=0.5, gt=0, le=60)
    worker_heartbeat_interval: float = Field(default=5.0, gt=0, le=300)
    worker_stale_after: float = Field(default=30.0, gt=0, le=3600)
    worker_progress_interval: float = Field(default=1.0, gt=0, le=60)
    worker_recovery_max_attempts: int = Field(default=5, ge=1, le=100)
    worker_recovery_backoff_seconds: float = Field(default=1.0, ge=0, le=60)
    worker_adapter: str = "codex"
    supervisor_pipe_name: str = "RemoteAgent.ProcessSupervisor.v1"
    supervisor_recovery_interval: float = Field(default=3.0, gt=0, le=300)
    supervisor_operation_timeout: float = Field(default=15.0, gt=0, le=300)
    supervisor_startup_timeout: float = Field(default=120.0, gt=0, le=900)
    supervisor_spool_dir: str = "D:/RemoteAgent/data/spool"
    supervisor_output_memory_limit: int = Field(default=8 * 1024 * 1024, gt=0)
    supervisor_output_memory_global_limit: int = Field(default=256 * 1024 * 1024, gt=0)
    supervisor_output_execution_limit: int = Field(default=256 * 1024 * 1024, gt=0)
    supervisor_spool_global_limit: int = Field(default=1024 * 1024 * 1024, gt=0)
    supervisor_stdin_max_pending: int = Field(default=32, gt=0, le=1000)
    supervisor_stdin_flush_timeout: float = Field(default=30.0, gt=0, le=300)
    supervisor_ipc_connect_retries: int = Field(default=3, ge=0, le=20)
    supervisor_ipc_connect_backoff: float = Field(default=0.05, ge=0, le=5)
    supervisor_output_chunk_size: int = Field(default=64 * 1024, ge=1024, le=1024 * 1024)
    codex_node_exe: str = "D:/nodejs/node.exe"
    codex_js_entry: str = "C:/Users/ZhangKun/AppData/Roaming/npm/node_modules/@openai/codex/bin/codex.js"
    codex_expected_version: str = "0.148.0"
    codex_home: str = "D:/RemoteAgent/data/codex_home"
    codex_config_template: str = "D:/RemoteAgent/config/codex/config.toml"
    codex_sandbox: str = "read-only"
    codex_model: str | None = None
    codex_skip_git_repo_check: bool = False
    codex_jsonl_max_record_bytes: int = Field(default=1_000_000, gt=0)
    codex_output_poll_interval: float = Field(default=0.05, gt=0, le=10)
    codex_output_eof_timeout: float = Field(default=60.0, gt=0, le=3600)
    codex_provider: str = "openai"
    codex_deepseek_home: str = "D:/RemoteAgent/data/codex_home_deepseek"
    codex_deepseek_config_template: str = "D:/RemoteAgent/config/codex/deepseek_config.toml"
    codex_deepseek_model: str = "deepseek-flash"
    codex_deepseek_node_exe: str = "D:/nodejs/node.exe"
    codex_deepseek_js_entry: str = "D:/RemoteAgent/tools/codex-0.164.0/node_modules/@openai/codex/bin/codex.js"
    codex_deepseek_expected_version: str = "0.164.0"
    codex_deepseek_model_catalog: str = "D:/RemoteAgent/config/codex/deepseek_models.json"
    codex_proxy_url: str | None = None
    codex_no_proxy: str = "127.0.0.1,localhost,::1"
    deepseek_task_intent_enabled: bool = False
    deepseek_task_intent_timeout_seconds: float = Field(
        default=15.0,
        gt=0,
        le=60,
    )
    deepseek_task_intent_max_output_tokens: int = Field(
        default=1024,
        ge=128,
        le=2048,
    )
    deepseek_chat_enabled: bool = False
    deepseek_chat_timeout_seconds: float = Field(
        default=30.0,
        gt=0,
        le=60,
    )
    deepseek_chat_max_output_tokens: int = Field(
        default=1024,
        ge=128,
        le=2048,
    )

    @property
    def codex_workspace_write_capable(self) -> bool:
        return (
            (self.worker_adapter or "").strip().lower() == "codex"
            and (self.codex_sandbox or "").strip().lower()
            == "workspace-write"
        )

    @field_validator(
        "connector_runtime_poll_interval_seconds",
        "conversation_history_max_chars",
        "conversation_history_max_message_chars",
        "deepseek_task_intent_timeout_seconds",
        "deepseek_task_intent_max_output_tokens",
        "deepseek_chat_timeout_seconds",
        "deepseek_chat_max_output_tokens",
        mode="before",
    )
    @classmethod
    def _reject_bool_numeric_setting(cls, value):
        if isinstance(value, bool):
            raise ValueError(
                "numeric settings must not be booleans"
            )
        return value

    @model_validator(mode="after")
    def _validate_conversation_history_budget(self):
        if (
            self.conversation_history_max_message_chars
            > self.conversation_history_max_chars
        ):
            raise ValueError(
                "conversation history message budget cannot exceed "
                "the total history budget"
            )
        return self

    @model_validator(mode="after")
    def _validate_hpc_dmrg_binary_config(self):
        path = self.hpc_dmrg_binary_path
        digest = self.hpc_dmrg_binary_sha256
        if path is None and digest is None:
            return self
        if (
            not isinstance(path, str)
            or not re.fullmatch(
                r"^/[A-Za-z0-9._/@+:=,-]+$",
                path,
            )
            or "//" in path
            or ".." in path.split("/")
        ):
            raise ValueError("hpc_dmrg_binary_path is invalid")
        if (
            not isinstance(digest, str)
            or not re.fullmatch(r"^[0-9a-f]{64}$", digest)
        ):
            raise ValueError("hpc_dmrg_binary_sha256 is invalid")
        return self

    model_config = SettingsConfigDict(
        env_prefix="REMOTE_AGENT_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )


def validate_auth_settings(settings: Settings) -> None:
    """Fail fast on unsafe authentication cookie/development settings."""
    environment = (settings.app_env or "").strip().lower()
    samesite = (settings.auth_cookie_samesite or "").strip().lower()
    if samesite not in {"lax", "strict"}:
        raise ValueError("auth_cookie_samesite must be 'lax' or 'strict'")
    if environment == "production":
        if settings.development_auth_enabled:
            raise ValueError(
                "REMOTE_AGENT_DEVELOPMENT_AUTH_ENABLED must be false when app_env=production"
            )
        if not settings.auth_cookie_secure:
            raise ValueError(
                "REMOTE_AGENT_AUTH_COOKIE_SECURE must be true when app_env=production"
            )
        if not settings.auth_production_cookie_name.startswith("__Host-"):
            raise ValueError(
                "auth_production_cookie_name must use the __Host- prefix in production"
            )


@lru_cache
def get_settings() -> Settings:
    return Settings()
