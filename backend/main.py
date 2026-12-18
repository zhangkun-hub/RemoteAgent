"""FastAPI application entry point for the RemoteAgent skeleton."""

from fastapi import FastAPI
from fastapi.responses import JSONResponse

from backend.logging_config import configure_logging
from backend.settings import get_settings, validate_auth_settings
from backend.api.routes import admin, approvals, auth, projects, sessions, tasks
from backend.services.errors import DomainError

settings = get_settings()
validate_auth_settings(settings)
configure_logging(settings.log_level)

app = FastAPI(title=settings.app_name, version="0.1.0")

app.include_router(auth.router)
app.include_router(admin.router)
app.include_router(projects.router)
app.include_router(sessions.router)
app.include_router(tasks.router)
app.include_router(approvals.router)


@app.exception_handler(DomainError)
def handle_domain_error(_request, exc: DomainError):
    return JSONResponse(status_code=exc.status_code, content={"detail": exc.detail})


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}
