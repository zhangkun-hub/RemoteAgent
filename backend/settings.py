"""Application settings loaded from environment variables."""

from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    app_name: str = "RemoteAgent"
    log_level: str = "INFO"
    database_url: str = "sqlite:///D:/RemoteAgent/data/remote_agent.db"
    app_env: str = "development"
    development_auth_enabled: bool = False
    development_user_id: str | None = None
    allowed_project_roots: list[str] = Field(default_factory=list)
    managed_projects_root: str = "D:/RemoteAgent/projects"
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

    model_config = SettingsConfigDict(
        env_prefix="REMOTE_AGENT_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )


@lru_cache
def get_settings() -> Settings:
    return Settings()
