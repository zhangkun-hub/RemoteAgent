"""Role-based authorization dependencies."""

from __future__ import annotations

from fastapi import Depends

from backend.api.dependencies import AuthContext, get_current_auth_context
from backend.services.errors import DomainError
from backend.storage.models.user import Role


def get_current_admin(
    context: AuthContext = Depends(get_current_auth_context),
) -> AuthContext:
    """Return the authenticated admin context using the latest DB user row."""
    if context.user.status != "active":
        raise DomainError(401, "Authentication required")
    if context.user.role != Role.ADMIN.value:
        raise DomainError(403, "Administrator privileges required")
    return context
