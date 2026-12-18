"""Administrator user-management endpoints."""

from __future__ import annotations

from typing import Literal
from uuid import UUID

from fastapi import APIRouter, Depends, Query, Request
from sqlalchemy.orm import Session

from backend.api.authorization import get_current_admin
from backend.api.csrf import require_csrf
from backend.api.dependencies import AuthContext
from backend.schemas.admin import (
    AdminSessionRead,
    AdminUserDetail,
    AdminUserRead,
    AdminUserUpdate,
    RevokeSessionsResponse,
)
from backend.services.admin_service import AdminService
from backend.settings import get_settings
from backend.storage.database import get_db

router = APIRouter(
    prefix="/api/admin",
    tags=["admin"],
    dependencies=[Depends(require_csrf)],
)


def _client_ip(request: Request) -> str | None:
    return request.client.host if request.client else None


def _user_agent(request: Request) -> str | None:
    return request.headers.get("user-agent")


def _to_read(user, last_login_at) -> AdminUserRead:
    return AdminUserRead(
        id=user.id,
        username=user.username,
        display_name=user.display_name,
        role=user.role,
        status=user.status,
        created_at=user.created_at,
        last_login_at=last_login_at,
    )


def _to_detail(service: AdminService, user) -> AdminUserDetail:
    last_login = service.last_login_map([user.id]).get(user.id)
    return AdminUserDetail(
        id=user.id,
        username=user.username,
        display_name=user.display_name,
        role=user.role,
        status=user.status,
        created_at=user.created_at,
        last_login_at=last_login,
        active_session_count=service.active_session_count(user.id),
    )


@router.get("/users", response_model=list[AdminUserRead])
def list_users(
    offset: int = Query(0, ge=0),
    limit: int = Query(50, ge=1, le=100),
    username: str | None = None,
    role: Literal["user", "admin"] | None = None,
    status: Literal["active", "disabled"] | None = None,
    admin: AuthContext = Depends(get_current_admin),
    db: Session = Depends(get_db),
):
    service = AdminService(db, get_settings())
    users = service.list_users(
        offset=offset,
        limit=limit,
        username=username,
        role=role,
        status=status,
    )
    last_logins = service.last_login_map([user.id for user in users])
    return [_to_read(user, last_logins.get(user.id)) for user in users]


@router.get("/users/{user_id}", response_model=AdminUserDetail)
def get_user(
    user_id: UUID,
    admin: AuthContext = Depends(get_current_admin),
    db: Session = Depends(get_db),
):
    service = AdminService(db, get_settings())
    user = service.get_user(user_id)
    return _to_detail(service, user)


@router.patch("/users/{user_id}", response_model=AdminUserDetail)
def update_user(
    user_id: UUID,
    payload: AdminUserUpdate,
    request: Request,
    admin: AuthContext = Depends(get_current_admin),
    db: Session = Depends(get_db),
):
    service = AdminService(db, get_settings())
    updated = service.update_user(
        admin.user,
        user_id,
        display_name=payload.display_name,
        role=payload.role,
        status=payload.status,
        ip_address=_client_ip(request),
        user_agent=_user_agent(request),
    )
    return _to_detail(service, updated)


@router.get("/users/{user_id}/sessions", response_model=list[AdminSessionRead])
def list_user_sessions(
    user_id: UUID,
    request: Request,
    admin: AuthContext = Depends(get_current_admin),
    db: Session = Depends(get_db),
):
    service = AdminService(db, get_settings())
    target = service.get_user(user_id)
    sessions = service.list_user_sessions(
        admin.user,
        target,
        ip_address=_client_ip(request),
        user_agent=_user_agent(request),
    )
    return [
        AdminSessionRead(
            id=item.id,
            created_at=item.created_at,
            last_seen_at=item.last_seen_at,
            expires_at=item.expires_at,
            revoked_at=item.revoked_at,
            ip_address=item.ip_address,
            user_agent=item.user_agent,
        )
        for item in sessions
    ]


@router.post(
    "/users/{user_id}/revoke-sessions", response_model=RevokeSessionsResponse
)
def revoke_user_sessions(
    user_id: UUID,
    request: Request,
    admin: AuthContext = Depends(get_current_admin),
    db: Session = Depends(get_db),
):
    service = AdminService(db, get_settings())
    target = service.get_user(user_id)
    revoked_count = service.revoke_user_sessions(
        admin.user,
        target,
        ip_address=_client_ip(request),
        user_agent=_user_agent(request),
    )
    return RevokeSessionsResponse(revoked_count=revoked_count)
