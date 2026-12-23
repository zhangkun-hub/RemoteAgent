"""Shared request dependencies and authentication context."""

from __future__ import annotations

import secrets
from dataclasses import dataclass
from uuid import UUID

from fastapi import Depends, Request
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from backend.services.auth_service import AuthService
from backend.services.errors import DomainError
from backend.settings import Settings, get_settings, validate_auth_settings
from backend.storage.database import get_db
from backend.storage.models import AuthSession, User

_LOOPBACK_HOSTS = {"127.0.0.1", "::1", "localhost"}
# Random per-process CSRF token for the explicit development identity.
_DEV_CSRF_TOKEN = secrets.token_urlsafe(32)


@dataclass(frozen=True)
class AuthContext:
    user: User
    auth_session: AuthSession | None
    mode: str  # "session" | "development"
    csrf_token: str


def session_cookie_name(settings: Settings) -> str:
    environment = (settings.app_env or "").strip().lower()
    if environment == "production":
        return settings.auth_production_cookie_name
    return settings.auth_cookie_name


def _is_loopback(request: Request) -> bool:
    client = request.client
    return bool(client) and client.host in _LOOPBACK_HOSTS


def get_current_auth_context(
    request: Request, db: Session = Depends(get_db)
) -> AuthContext:
    settings = get_settings()
    validate_auth_settings(settings)
    environment = (settings.app_env or "").strip().lower()
    production = environment == "production"

    token = request.cookies.get(session_cookie_name(settings))
    if token:
        auth_db = Session(
            bind=db.get_bind(),
            autoflush=False,
            expire_on_commit=False,
        )
        try:
            try:
                resolved = AuthService(
                    auth_db,
                    settings,
                ).resolve_session(token)
                if resolved is None:
                    raise DomainError(401, "Authentication required")
                auth_db.commit()
            except DomainError:
                raise
            except SQLAlchemyError as exc:
                auth_db.rollback()
                raise DomainError(
                    503,
                    "Authentication state unavailable",
                ) from exc
            user, auth_session = resolved
        finally:
            auth_db.close()
        return AuthContext(
            user=user,
            auth_session=auth_session,
            mode="session",
            csrf_token=auth_session.csrf_token,
        )

    if production:
        raise DomainError(401, "Authentication required")
    if environment != "development" or not settings.development_auth_enabled:
        raise DomainError(401, "Authentication is not configured")
    if not _is_loopback(request):
        raise DomainError(403, "Development identity is only available from loopback clients")
    if not settings.development_user_id:
        raise DomainError(503, "Development identity is not configured")
    try:
        user_id = UUID(settings.development_user_id)
    except ValueError as exc:
        raise DomainError(503, "Development identity configuration is invalid") from exc
    user = db.scalar(select(User).where(User.id == user_id))
    if user is None or user.status != "active":
        raise DomainError(401, "Development identity is unavailable")
    return AuthContext(
        user=user,
        auth_session=None,
        mode="development",
        csrf_token=_DEV_CSRF_TOKEN,
    )


def get_current_user(context: AuthContext = Depends(get_current_auth_context)) -> User:
    return context.user
