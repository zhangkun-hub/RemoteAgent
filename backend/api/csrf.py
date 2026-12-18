"""Origin validation and CSRF synchronizer-token dependency."""

from __future__ import annotations

import hmac

from fastapi import Depends, Request

from backend.api.dependencies import AuthContext, get_current_auth_context
from backend.services.errors import DomainError
from backend.settings import Settings, get_settings

UNSAFE_METHODS = {"POST", "PUT", "PATCH", "DELETE"}


def origin_is_allowed(request: Request, settings: Settings) -> bool:
    origin = request.headers.get("origin")
    if not origin:
        return True
    allowed = {
        item.rstrip("/")
        for item in (settings.auth_allowed_origins or [])
        if isinstance(item, str) and item
    }
    host = request.headers.get("host")
    if host:
        allowed.add(f"{request.url.scheme}://{host}".rstrip("/"))
    return origin.rstrip("/") in allowed


def require_csrf(
    request: Request,
    context: AuthContext = Depends(get_current_auth_context),
) -> None:
    if request.method.upper() not in UNSAFE_METHODS:
        return
    settings = get_settings()
    if not origin_is_allowed(request, settings):
        raise DomainError(403, "Origin not allowed")
    provided = request.headers.get("x-csrf-token")
    if not provided or not hmac.compare_digest(provided, context.csrf_token):
        raise DomainError(403, "CSRF token missing or invalid")
