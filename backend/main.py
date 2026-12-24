"""FastAPI application entry point for RemoteAgent."""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable
from contextlib import AsyncExitStack, asynccontextmanager
import logging
from pathlib import Path
from typing import Any

from fastapi import FastAPI
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from backend.channels.parent_runtime import (
    ConnectorParentRuntime,
    ConnectorParentRuntimeState,
)
from backend.hpc.runtime import create_hpc_runtime_lifespan
from backend.logging_config import configure_logging
from backend.settings import Settings, get_settings, validate_auth_settings
from backend.storage.database import SessionLocal
from backend.api.routes import (
    admin,
    approvals,
    auth,
    conversations,
    projects,
    sessions,
    tasks,
)
from backend.services.errors import DomainError

logger = logging.getLogger(__name__)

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


def _create_connector_parent_runtime(
    runtime_settings: Settings,
) -> ConnectorParentRuntime:
    return ConnectorParentRuntime(
        runtime_settings,
        session_factory=SessionLocal,
    )


def _store_shutdown_error_best_effort(
    application: FastAPI,
    error: BaseException,
) -> None:
    try:
        application.state.connector_parent_runtime_shutdown_error = error
    except BaseException:
        _log_shutdown_error_best_effort(
            "connector_parent_runtime_shutdown_error_store_failed"
        )


def _log_shutdown_error_best_effort(message: str) -> None:
    try:
        logger.error(message)
    except BaseException:
        pass


def create_connector_runtime_lifespan(
    runtime_settings: Settings,
    *,
    runtime_factory: Callable[[Settings], Any] | None = None,
):
    factory = runtime_factory or _create_connector_parent_runtime

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncIterator[None]:
        previous_runtime = getattr(
            application.state,
            "connector_parent_runtime",
            None,
        )
        previous_shutdown_confirmed = getattr(
            application.state,
            "connector_parent_runtime_shutdown_confirmed",
            None,
        )
        if (
            previous_runtime is not None
            and previous_shutdown_confirmed is not True
        ):
            raise RuntimeError(
                "connector_parent_runtime_lifecycle_conflict"
            )

        runtime_enabled = runtime_settings.connector_runtime_enabled
        application.state.connector_runtime_enabled = runtime_enabled
        application.state.connector_parent_runtime = None
        application.state.connector_parent_runtime_snapshot = None
        application.state.connector_parent_runtime_shutdown_confirmed = None
        application.state.connector_parent_runtime_shutdown_error = None

        if runtime_enabled is not True:
            yield
            return

        runtime = factory(runtime_settings)
        application.state.connector_parent_runtime = runtime
        application.state.connector_parent_runtime_shutdown_confirmed = False

        start_snapshot = runtime.start()
        application.state.connector_parent_runtime_snapshot = start_snapshot
        if (
            getattr(start_snapshot, "state", None)
            is not ConnectorParentRuntimeState.RUNNING
            or getattr(start_snapshot, "cleanup_confirmed", None)
            is not False
        ):
            raise RuntimeError("connector_parent_runtime_start_unconfirmed")

        body_error: BaseException | None = None
        try:
            try:
                yield
            except BaseException as error:
                body_error = error
                raise
        finally:
            application.state.connector_parent_runtime_snapshot = None
            try:
                stop_snapshot = runtime.stop()
            except BaseException as stop_error:
                if body_error is None:
                    raise
                # Body exceptions keep priority; shutdown failures are
                # exposed through a separate diagnostic field.
                _store_shutdown_error_best_effort(
                    application,
                    stop_error,
                )
            else:
                application.state.connector_parent_runtime_snapshot = (
                    stop_snapshot
                )
                if (
                    getattr(stop_snapshot, "state", None)
                    is ConnectorParentRuntimeState.STOPPED
                    and getattr(stop_snapshot, "cleanup_confirmed", None)
                    is True
                ):
                    application.state.connector_parent_runtime_shutdown_confirmed = (
                        True
                    )
                else:
                    _log_shutdown_error_best_effort(
                        "connector_parent_runtime_shutdown_unconfirmed"
                    )
                    shutdown_error = RuntimeError(
                        "connector_parent_runtime_shutdown_unconfirmed"
                    )
                    if body_error is None:
                        raise shutdown_error
                    _store_shutdown_error_best_effort(
                        application,
                        shutdown_error,
                    )

    return lifespan


def create_application_lifespan(
    application_settings: Settings,
    *,
    connector_runtime_factory: Callable[[Settings], Any] | None = None,
    hpc_runtime_factory: Callable[[Settings], Any] | None = None,
):
    connector_lifespan = create_connector_runtime_lifespan(
        application_settings,
        runtime_factory=connector_runtime_factory,
    )
    hpc_lifespan = create_hpc_runtime_lifespan(
        application_settings,
        runtime_factory=hpc_runtime_factory,
    )

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncIterator[None]:
        async with AsyncExitStack() as stack:
            await stack.enter_async_context(
                hpc_lifespan(application)
            )
            await stack.enter_async_context(
                connector_lifespan(application)
            )
            yield

    return lifespan


lifespan = create_application_lifespan(settings)

# Enabling Connector Runtime requires a single Uvicorn worker. The Windows
# Parent Lease remains the authoritative conflict guard.
# The app.state lifecycle contract assumes one serialized lifespan per app;
# concurrent cross-thread lifespan entry is not supported.
app = FastAPI(title=settings.app_name, version="0.1.0", lifespan=lifespan)

app.include_router(auth.router)
app.include_router(admin.router)
app.include_router(projects.router)
app.include_router(sessions.router)
app.include_router(tasks.router)
app.include_router(approvals.router)
app.include_router(conversations.router)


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
