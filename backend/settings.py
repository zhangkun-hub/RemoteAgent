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
    supervisor_pipe_name: str = "RemoteAgent.ProcessSupervisor.v1"
    supervisor_recovery_interval: float = Field(default=3.0, gt=0, le=300)
    supervisor_operation_timeout: float = Field(default=15.0, gt=0, le=300)
    supervisor_startup_timeout: float = Field(default=120.0, gt=0, le=900)

    model_config = SettingsConfigDict(
        env_prefix="REMOTE_AGENT_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )


@lru_cache
def get_settings() -> Settings:
    return Settings()
