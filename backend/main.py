"""FastAPI application entry point for RemoteAgent."""

from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from backend.logging_config import configure_logging
from backend.settings import get_settings, validate_auth_settings
from backend.api.routes import admin, approvals, auth, projects, sessions, tasks
from backend.services.errors import DomainError

FRONTEND_DIR = Path(__file__).resolve().parents[1] / "frontend"
FRONTEND_INDEX = FRONTEND_DIR / "index.html"
if not FRONTEND_DIR.is_dir():
    raise RuntimeError(f"Frontend directory does not exist: {FRONTEND_DIR}")
if not FRONTEND_INDEX.is_file():
    raise RuntimeError(f"Frontend index does not exist: {FRONTEND_INDEX}")

HOMEPAGE_SECURITY_HEADERS = {
    "Content-Security-Policy": (
        "default-src 'self'; "
        "script-src 'self'; "
        "style-src 'self'; "
        "img-src 'self'; "
        "connect-src 'self'; "
        "object-src 'none'; "
        "base-uri 'none'; "
        "frame-ancestors 'none'; "
        "form-action 'self'"
    ),
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "no-referrer",
    "Cache-Control": "no-store",
}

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


app.mount(
    "/static",
    StaticFiles(directory=FRONTEND_DIR),
    name="frontend-static",
)


@app.get("/", include_in_schema=False)
def frontend_index() -> FileResponse:
    response = FileResponse(FRONTEND_INDEX, media_type="text/html")
    response.headers.update(HOMEPAGE_SECURITY_HEADERS)
    return response
