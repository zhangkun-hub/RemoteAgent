"""Authentication endpoints: login, logout, current user, password, sessions."""

from __future__ import annotations

import json
from uuid import UUID

from fastapi import APIRouter, Depends, Request, Response
from pydantic import ValidationError as PydanticValidationError
from sqlalchemy.orm import Session

from backend.api.csrf import origin_is_allowed, require_csrf
from backend.api.dependencies import (
    AuthContext,
    get_current_auth_context,
    session_cookie_name,
)
from backend.schemas.auth import (
    AuthSessionRead,
    LoginRequest,
    LoginResponse,
    MeResponse,
    PasswordChangeRequest,
    SessionRevokeResponse,
    StatusResponse,
    UserPublic,
)
from backend.security.login_rate_limit import login_rate_limiter
from backend.services.auth_service import AuthService
from backend.services.errors import DomainError
from backend.settings import Settings, get_settings, validate_auth_settings
from backend.storage.database import get_db
from backend.storage.models import User

router = APIRouter(prefix="/api/auth", tags=["auth"])


def _client_ip(request: Request) -> str | None:
    return request.client.host if request.client else None


def _user_agent(request: Request) -> str | None:
    return request.headers.get("user-agent")


def _cookie_params(settings: Settings) -> dict:
    return {
        "key": session_cookie_name(settings),
        "httponly": True,
        "secure": settings.auth_cookie_secure,
        "samesite": (settings.auth_cookie_samesite or "lax").strip().lower(),
        "path": "/",
    }


def _set_session_cookie(response: Response, settings: Settings, token: str) -> None:
    response.set_cookie(
        value=token,
        max_age=int(settings.auth_session_ttl_hours * 3600),
        **_cookie_params(settings),
    )


def _clear_session_cookie(response: Response, settings: Settings) -> None:
    response.delete_cookie(**_cookie_params(settings))


@router.post("/login", response_model=LoginResponse)
async def login(
    request: Request,
    response: Response,
    db: Session = Depends(get_db),
):
    settings = get_settings()
    validate_auth_settings(settings)
    content_type = request.headers.get("content-type", "").split(";")[0].strip().lower()
    if content_type != "application/json":
        raise DomainError(415, "Login requests must use application/json")
    if not origin_is_allowed(request, settings):
        raise DomainError(403, "Origin not allowed")
    try:
        payload = LoginRequest.model_validate(await request.json())
    except (json.JSONDecodeError, ValueError, PydanticValidationError) as exc:
        raise DomainError(422, "Invalid login request") from exc

    username = payload.username.strip()
    ip_address = _client_ip(request)
    user_agent = _user_agent(request)
    limiter_key = (username.lower(), ip_address or "")
    if login_rate_limiter.is_limited(
        limiter_key,
        max_failures=settings.auth_login_max_failures,
        window_seconds=settings.auth_login_window_seconds,
    ):
        raise DomainError(429, "Too many login attempts; try again later")

    auth = AuthService(db, settings)
    user = auth.authenticate(username, payload.password)
    if user is None:
        login_rate_limiter.record_failure(
            limiter_key, window_seconds=settings.auth_login_window_seconds
        )
        auth.record_event(
            "login_failed",
            ip_address=ip_address,
            user_agent=user_agent,
            detail={"reason": "invalid_credentials"},
        )
        # The route raises below; commit the audit event explicitly so the
        # request-level rollback cannot discard it.
        db.commit()
        raise DomainError(401, "Invalid username or password")

    login_rate_limiter.reset(limiter_key)
    token, session = auth.create_session(
        user, ip_address=ip_address, user_agent=user_agent
    )
    _set_session_cookie(response, settings, token)
    return LoginResponse(user=UserPublic.model_validate(user), csrf_token=session.csrf_token)


@router.post("/logout", response_model=StatusResponse)
def logout(
    request: Request,
    response: Response,
    context: AuthContext = Depends(get_current_auth_context),
    _csrf: None = Depends(require_csrf),
    db: Session = Depends(get_db),
):
    settings = get_settings()
    ip_address = _client_ip(request)
    user_agent = _user_agent(request)
    auth = AuthService(db, settings)
    if context.auth_session is not None:
        auth.revoke_session(
            context.auth_session,
            event_type="logout",
            ip_address=ip_address,
            user_agent=user_agent,
        )
    else:
        auth.record_event(
            "logout",
            user_id=context.user.id,
            ip_address=ip_address,
            user_agent=user_agent,
            detail={"auth_mode": context.mode},
        )
    _clear_session_cookie(response, settings)
    return StatusResponse(status="logged_out")


@router.get("/me", response_model=MeResponse)
def me(context: AuthContext = Depends(get_current_auth_context)):
    return MeResponse(
        user=UserPublic.model_validate(context.user),
        auth_mode=context.mode,
        csrf_token=context.csrf_token,
    )


@router.post("/password", response_model=StatusResponse)
def change_password(
    payload: PasswordChangeRequest,
    request: Request,
    response: Response,
    context: AuthContext = Depends(get_current_auth_context),
    _csrf: None = Depends(require_csrf),
    db: Session = Depends(get_db),
):
    settings = get_settings()
    current_user = db.get(User, context.user.id)
    if current_user is None or current_user.status != "active":
        raise DomainError(401, "Authentication required")
    AuthService(db, settings).change_password(
        current_user,
        payload.current_password,
        payload.new_password,
        ip_address=_client_ip(request),
        user_agent=_user_agent(request),
    )
    _clear_session_cookie(response, settings)
    return StatusResponse(status="password_changed")


@router.get("/sessions", response_model=list[AuthSessionRead])
def list_sessions(
    context: AuthContext = Depends(get_current_auth_context),
    db: Session = Depends(get_db),
):
    if context.auth_session is None:
        return []
    sessions = AuthService(db, get_settings()).list_sessions(context.user)
    current_id = context.auth_session.id
    return [
        AuthSessionRead(
            id=item.id,
            created_at=item.created_at,
            last_seen_at=item.last_seen_at,
            expires_at=item.expires_at,
            current=item.id == current_id,
            ip_address=item.ip_address,
            user_agent=item.user_agent,
        )
        for item in sessions
    ]


@router.delete("/sessions/{session_id}", response_model=SessionRevokeResponse)
def revoke_session(
    session_id: UUID,
    request: Request,
    response: Response,
    context: AuthContext = Depends(get_current_auth_context),
    _csrf: None = Depends(require_csrf),
    db: Session = Depends(get_db),
):
    settings = get_settings()
    if context.auth_session is None:
        raise DomainError(404, "Session not found")
    auth = AuthService(db, settings)
    target = auth.get_session(context.user, session_id)
    current = target.id == context.auth_session.id
    auth.revoke_session(
        target,
        event_type="session_revoked",
        ip_address=_client_ip(request),
        user_agent=_user_agent(request),
        detail={"current": current},
    )
    if current:
        _clear_session_cookie(response, settings)
    return SessionRevokeResponse(status="revoked", current=current)
