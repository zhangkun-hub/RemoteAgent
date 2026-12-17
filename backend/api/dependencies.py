"""Shared request dependencies."""

from uuid import UUID

from fastapi import Depends
from sqlalchemy import select
from sqlalchemy.orm import Session

from backend.services.errors import DomainError
from backend.settings import get_settings
from backend.storage.database import get_db
from backend.storage.models import User


def get_current_user(db: Session = Depends(get_db)) -> User:
    settings = get_settings()
    if settings.app_env.lower() == "production" or not settings.development_auth_enabled:
        raise DomainError(401, "Authentication is not configured")
    if not settings.development_user_id:
        raise DomainError(503, "Development identity is not configured")
    try:
        user_id = UUID(settings.development_user_id)
    except ValueError as exc:
        raise DomainError(503, "Development identity configuration is invalid") from exc
    user = db.scalar(select(User).where(User.id == user_id))
    if user is None or user.status != "active":
        raise DomainError(401, "Development identity is unavailable")
    return user
