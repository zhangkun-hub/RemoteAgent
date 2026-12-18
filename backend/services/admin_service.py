"""Administrator user, role, status, and session management."""

from __future__ import annotations

from datetime import datetime, timedelta
from uuid import UUID

from sqlalchemy import func, select, update
from sqlalchemy.orm import Session

from backend.services.auth_service import AuthService
from backend.services.db import transaction
from backend.services.errors import DomainError
from backend.settings import Settings, get_settings
from backend.storage.models import AuthEvent, AuthSession, User
from backend.storage.models.base import utc_now
from backend.storage.models.user import Role

_ALLOWED_STATUSES = {"active", "disabled"}


class AdminBootstrapError(RuntimeError):
    """The one-time first-administrator bootstrap cannot be performed."""


def _truncate(value: str | None, limit: int) -> str | None:
    if value is None:
        return None
    return value[:limit]


def bootstrap_first_admin(session_factory, username: str) -> User:
    """Atomically promote an existing active user to the first administrator."""
    with session_factory() as db:
        try:
            user = db.scalar(select(User).where(User.username == username))
            if user is None:
                raise AdminBootstrapError("User not found")
            with transaction(db):
                # Acquire SQLite's write reservation before checking for an
                # existing administrator so concurrent bootstraps serialize.
                db.execute(
                    update(User)
                    .where(User.id == user.id)
                    .values(updated_at=User.updated_at)
                )
                user = db.scalar(
                    select(User)
                    .where(User.id == user.id)
                    .execution_options(populate_existing=True)
                )
                if user is None:
                    raise AdminBootstrapError("User not found")
                if user.status != "active":
                    raise AdminBootstrapError("Target user is not active")
                existing_admin = db.scalar(
                    select(User.id).where(User.role == Role.ADMIN.value).limit(1)
                )
                if existing_admin is not None:
                    raise AdminBootstrapError(
                        "An administrator already exists; bootstrap refused"
                    )
                old_role = user.role
                user.role = Role.ADMIN.value
                db.add(
                    AuthEvent(
                        user_id=user.id,
                        actor_user_id=None,
                        event_type="admin_bootstrap_completed",
                        detail_json={
                            "username": user.username,
                            "old_role": old_role,
                            "new_role": Role.ADMIN.value,
                            "via": "cli",
                        },
                        created_at=utc_now(),
                    )
                )
                db.flush()
            db.commit()
        except Exception:
            db.rollback()
            raise
        return user


class AdminService:
    def __init__(self, db: Session, settings: Settings | None = None):
        self.db = db
        self.settings = settings or get_settings()

    # -- queries ---------------------------------------------------------

    def list_users(
        self,
        *,
        offset: int,
        limit: int,
        username: str | None = None,
        role: str | None = None,
        status: str | None = None,
    ) -> list[User]:
        query = select(User)
        if username:
            escaped = (
                username.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
            )
            query = query.where(User.username.ilike(f"%{escaped}%", escape="\\"))
        if role is not None:
            query = query.where(User.role == role)
        if status is not None:
            query = query.where(User.status == status)
        query = (
            query.order_by(User.created_at.asc(), User.id.asc())
            .offset(offset)
            .limit(limit)
        )
        return list(self.db.scalars(query))

    def get_user(self, user_id: UUID) -> User:
        user = self.db.get(User, user_id)
        if user is None:
            raise DomainError(404, "User not found")
        return user

    def last_login_map(self, user_ids: list[UUID]) -> dict[UUID, datetime | None]:
        if not user_ids:
            return {}
        rows = self.db.execute(
            select(AuthEvent.user_id, func.max(AuthEvent.created_at))
            .where(
                AuthEvent.event_type == "login_success",
                AuthEvent.user_id.in_(user_ids),
            )
            .group_by(AuthEvent.user_id)
        )
        return {user_id: last for user_id, last in rows}

    def active_session_count(self, user_id: UUID) -> int:
        now = utc_now()
        idle_cutoff = now - timedelta(
            minutes=self.settings.auth_session_idle_timeout_minutes
        )
        return int(
            self.db.scalar(
                select(func.count())
                .select_from(AuthSession)
                .where(
                    AuthSession.user_id == user_id,
                    AuthSession.revoked_at.is_(None),
                    AuthSession.expires_at > now,
                    AuthSession.last_seen_at > idle_cutoff,
                )
            )
            or 0
        )

    # -- admin operations ------------------------------------------------

    def list_user_sessions(
        self,
        actor: User,
        target: User,
        *,
        ip_address: str | None = None,
        user_agent: str | None = None,
    ) -> list[AuthSession]:
        sessions = list(
            self.db.scalars(
                select(AuthSession)
                .where(AuthSession.user_id == target.id)
                .order_by(AuthSession.created_at.desc())
                .limit(200)
            )
        )
        with transaction(self.db):
            self._event(
                "admin_user_sessions_viewed",
                actor_user_id=actor.id,
                user_id=target.id,
                ip_address=ip_address,
                user_agent=user_agent,
                detail={"count": len(sessions)},
            )
            self.db.flush()
        return sessions

    def revoke_user_sessions(
        self,
        actor: User,
        target: User,
        *,
        ip_address: str | None = None,
        user_agent: str | None = None,
    ) -> int:
        if target.id == actor.id:
            raise DomainError(
                403, "Use the authentication session API to manage your own sessions"
            )
        return AuthService(self.db, self.settings).revoke_all_sessions(
            target.id,
            event_type="admin_sessions_revoked",
            actor_user_id=actor.id,
            ip_address=ip_address,
            user_agent=user_agent,
            record_when_empty=True,
        )

    def update_user(
        self,
        actor: User,
        target_id: UUID,
        *,
        display_name: str | None = None,
        role: str | None = None,
        status: str | None = None,
        ip_address: str | None = None,
        user_agent: str | None = None,
    ) -> User:
        if display_name is None and role is None and status is None:
            raise DomainError(422, "At least one field must be provided")
        if role is not None and role not in {
            Role.USER.value,
            Role.ADMIN.value,
        }:
            raise DomainError(422, "Invalid role")
        if status is not None and status not in _ALLOWED_STATUSES:
            raise DomainError(422, "Invalid status")
        if target_id == actor.id and (role is not None or status is not None):
            raise DomainError(
                403, "Administrators cannot change their own role or status"
            )
        with transaction(self.db):
            # Serialize last-active-admin checks with concurrent admin writes.
            self.db.execute(
                update(User)
                .where(User.id == target_id)
                .values(updated_at=User.updated_at)
            )
            target = self.db.scalar(
                select(User)
                .where(User.id == target_id)
                .execution_options(populate_existing=True)
            )
            if target is None:
                raise DomainError(404, "User not found")
            now = utc_now()
            changed = False
            if display_name is not None and display_name != target.display_name:
                old_name = target.display_name
                target.display_name = display_name
                self._event(
                    "user_profile_updated",
                    actor_user_id=actor.id,
                    user_id=target.id,
                    ip_address=ip_address,
                    user_agent=user_agent,
                    detail={
                        "old_display_name": old_name,
                        "new_display_name": display_name,
                    },
                )
                changed = True
            if role is not None and role != target.role:
                if (
                    target.role == Role.ADMIN.value
                    and role == Role.USER.value
                    and target.status == "active"
                    and self._other_active_admin_count(target.id) == 0
                ):
                    raise DomainError(
                        409, "Cannot demote the last active administrator"
                    )
                old_role = target.role
                target.role = role
                self._event(
                    "user_role_changed",
                    actor_user_id=actor.id,
                    user_id=target.id,
                    ip_address=ip_address,
                    user_agent=user_agent,
                    detail={"old_role": old_role, "new_role": role},
                )
                changed = True
            if status is not None and status != target.status:
                if (
                    target.status == "active"
                    and status == "disabled"
                    and target.role == Role.ADMIN.value
                    and self._other_active_admin_count(target.id) == 0
                ):
                    raise DomainError(
                        409, "Cannot disable the last active administrator"
                    )
                old_status = target.status
                target.status = status
                detail: dict = {"old_status": old_status, "new_status": status}
                if status == "disabled":
                    revoked = self.db.execute(
                        update(AuthSession)
                        .where(
                            AuthSession.user_id == target.id,
                            AuthSession.revoked_at.is_(None),
                        )
                        .values(revoked_at=now)
                    )
                    revoked_count = int(revoked.rowcount or 0)
                    detail["revoked_sessions"] = revoked_count
                    if revoked_count:
                        self._event(
                            "admin_sessions_revoked",
                            actor_user_id=actor.id,
                            user_id=target.id,
                            ip_address=ip_address,
                            user_agent=user_agent,
                            detail={
                                "revoked_count": revoked_count,
                                "reason": "user_disabled",
                            },
                        )
                self._event(
                    "user_status_changed",
                    actor_user_id=actor.id,
                    user_id=target.id,
                    ip_address=ip_address,
                    user_agent=user_agent,
                    detail=detail,
                )
                changed = True
            if changed:
                self.db.flush()
        return target

    def _other_active_admin_count(self, exclude_id: UUID) -> int:
        return int(
            self.db.scalar(
                select(func.count())
                .select_from(User)
                .where(
                    User.role == Role.ADMIN.value,
                    User.status == "active",
                    User.id != exclude_id,
                )
            )
            or 0
        )

    def _event(
        self,
        event_type: str,
        *,
        actor_user_id: UUID | None,
        user_id: UUID | None,
        ip_address: str | None = None,
        user_agent: str | None = None,
        detail: dict | None = None,
    ) -> None:
        self.db.add(
            AuthEvent(
                user_id=user_id,
                actor_user_id=actor_user_id,
                event_type=event_type,
                ip_address=_truncate(ip_address, 64),
                user_agent=_truncate(user_agent, 512),
                detail_json=detail,
                created_at=utc_now(),
            )
        )
