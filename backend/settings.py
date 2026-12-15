"""Application settings loaded from environment variables."""

from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    app_name: str = "RemoteAgent"
    log_level: str = "INFO"
    database_url: str = "sqlite:///D:/RemoteAgent/data/remote_agent.db"

    model_config = SettingsConfigDict(
        env_prefix="REMOTE_AGENT_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )


@lru_cache
def get_settings() -> Settings:
    return Settings()
