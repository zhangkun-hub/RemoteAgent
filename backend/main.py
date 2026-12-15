"""FastAPI application entry point for the RemoteAgent skeleton."""

from fastapi import FastAPI

from backend.logging_config import configure_logging
from backend.settings import get_settings

settings = get_settings()
configure_logging(settings.log_level)

app = FastAPI(title=settings.app_name, version="0.1.0")


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}
