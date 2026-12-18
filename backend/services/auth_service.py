"""Server-side authentication session management."""

from __future__ import annotations

import hashlib
import secrets
from datetime import timedelta
from uuid import UUID

from sqlalchemy import select, update
from sqlalchemy.orm import Session

from backend.security.password import (
    PasswordPolicyError,
    dummy_verify,
    hash_password,
    password_needs_rehash,
    verify_password,
)
from backend.services.db import transaction
from backend.services.errors import DomainError
from backend.settings import Settings, get_settings
from backend.storage.models import AuthEvent, AuthSession, User
from backend.storage.models.base import utc_now


def hash_session_token(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def generate_session_token() -> str:
    return secrets.token_urlsafe(32)


def generate_csrf_token() -> str:
    return secrets.token_urlsafe(32)


def _truncate(value: str | None, limit: int) -> str | None:
    if value is None:
        return None
    return value[:limit]


class AuthService:
    def __init__(self, db: Session, settings: Settings | None = None):
        self.db = db
        self.settings = settings or get_settings()

    # -- passwords -------------------------------------------------------

    def authenticate(self, username: str, password: str) -> User | None:
        user = self.db.scalar(select(User).where(User.username == username))
        stored_hash = user.password_hash if user is not None else None
        if not stored_hash:
            dummy_verify(password)
            return None
        if not verify_password(password, stored_hash):
            return None
        if user.status != "active":
            return None
        if password_needs_rehash(stored_hash):
            try:
                user.password_hash = hash_password(password)
                self.db.flush()
            except PasswordPolicyError:
                pass
        return user

    def change_password(
        self,
        user: User,
        current_password: str,
        new_password: str,
        *,
        ip_address: str | None = None,
        user_agent: str | None = None,
    ) -> None:
        if not user.password_hash or not verify_password(current_password, user.password_hash):
            raise DomainError(400, "Current password is incorrect")
        self.set_password(
            user, new_password, ip_address=ip_address, user_agent=user_agent
        )

    def set_password(
        self,
        user: User,
        new_password: str,
        *,
        ip_address: str | None = None,
        user_agent: str | None = None,
        detail: dict | None = None,
    ) -> None:
        try:
            new_hash = hash_password(new_password)
        except PasswordPolicyError as exc:
            raise DomainError(422, str(exc)) from exc
        now = utc_now()
        with transaction(self.db):
            user.password_hash = new_hash
            revoked = self.db.execute(
                update(AuthSession)
                .where(AuthSession.user_id == user.id, AuthSession.revoked_at.is_(None))
                .values(revoked_at=now)
            )
            self._add_event("password_changed", user.id, ip_address, user_agent, detail)
            if revoked.rowcount:
                self._add_event(
                    "sessions_revoked",
                    user.id,
                    ip_address,
                    user_agent,
                    {"reason": "password_changed", "count": revoked.rowcount},
                )
            self.db.flush()

    # -- sessions --------------------------------------------------------

    def create_session(
        self,
        user: User,
        *,
        ip_address: str | None = None,
        user_agent: str | None = None,
    ) -> tuple[str, AuthSession]:
        token = generate_session_token()
        csrf_token = generate_csrf_token()
        now = utc_now()
        expires_at = now + timedelta(hours=self.settings.auth_session_ttl_hours)
        with transaction(self.db):
            session = AuthSession(
                user_id=user.id,
                token_hash=hash_session_token(token),
                csrf_token=csrf_token,
                created_at=now,
                last_seen_at=now,
                expires_at=expires_at,
                ip_address=_truncate(ip_address, 64),
                user_agent=_truncate(user_agent, 512),
            )
            self.db.add(session)
            self._add_event("login_success", user.id, ip_address, user_agent, None)
            self.db.flush()
        return token, session

    def resolve_session(self, token: str) -> tuple[User, AuthSession] | None:
        if not token:
            return None
        now = utc_now()
        session = self.db.scalar(
            select(AuthSession).where(
                AuthSession.token_hash == hash_session_token(token)
            )
        )
        if session is None or session.revoked_at is not None:
            return None
        if session.expires_at <= now:
            return None
        idle_deadline = session.last_seen_at + timedelta(
            minutes=self.settings.auth_session_idle_timeout_minutes
        )
        if now >= idle_deadline:
            return None
        user = self.db.get(User, session.user_id)
        if user is None or user.status != "active":
            return None
        update_interval = self.settings.auth_last_seen_update_seconds
        if (
            update_interval <= 0
            or (now - session.last_seen_at).total_seconds() >= update_interval
        ):
            self.db.execute(
                update(AuthSession)
                .where(AuthSession.id == session.id, AuthSession.revoked_at.is_(None))
                .values(last_seen_at=now)
            )
            session.last_seen_at = now
        return user, session

    def revoke_session(
        self,
        session: AuthSession,
        *,
        event_type: str = "logout",
        actor_user_id: UUID | None = None,
        ip_address: str | None = None,
        user_agent: str | None = None,
        detail: dict | None = None,
    ) -> None:
        now = utc_now()
        with transaction(self.db):
            self.db.execute(
                update(AuthSession)
                .where(AuthSession.id == session.id, AuthSession.revoked_at.is_(None))
                .values(revoked_at=now)
            )
            self._add_event(
                event_type,
                session.user_id,
                ip_address,
                user_agent,
                detail,
                actor_user_id=actor_user_id,
            )
            self.db.flush()

    def revoke_all_sessions(
        self,
        user_id: UUID,
        *,
        event_type: str = "sessions_revoked",
        actor_user_id: UUID | None = None,
        ip_address: str | None = None,
        user_agent: str | None = None,
        detail: dict | None = None,
        record_when_empty: bool = False,
    ) -> int:
        now = utc_now()
        with transaction(self.db):
            result = self.db.execute(
                update(AuthSession)
                .where(AuthSession.user_id == user_id, AuthSession.revoked_at.is_(None))
                .values(revoked_at=now)
            )
            revoked_count = int(result.rowcount or 0)
            if revoked_count or record_when_empty:
                self._add_event(
                    event_type,
                    user_id,
                    ip_address,
                    user_agent,
                    {"revoked_count": revoked_count, **(detail or {})},
                    actor_user_id=actor_user_id,
                )
            self.db.flush()
            return revoked_count

    def list_sessions(self, user: User) -> list[AuthSession]:
        now = utc_now()
        idle_cutoff = now - timedelta(
            minutes=self.settings.auth_session_idle_timeout_minutes
        )
        return list(
            self.db.scalars(
                select(AuthSession)
                .where(
                    AuthSession.user_id == user.id,
                    AuthSession.revoked_at.is_(None),
                    AuthSession.expires_at > now,
                    AuthSession.last_seen_at > idle_cutoff,
                )
                .order_by(AuthSession.created_at.desc())
            )
        )

    def get_session(self, user: User, session_id: UUID) -> AuthSession:
        session = self.db.scalar(
            select(AuthSession).where(
                AuthSession.id == session_id, AuthSession.user_id == user.id
            )
        )
        if session is None:
            raise DomainError(404, "Session not found")
        return session

    # -- audit -----------------------------------------------------------

    def record_event(
        self,
        event_type: str,
        *,
        user_id: UUID | None = None,
        actor_user_id: UUID | None = None,
        ip_address: str | None = None,
        user_agent: str | None = None,
        detail: dict | None = None,
    ) -> None:
        with transaction(self.db):
            self._add_event(
                event_type,
                user_id,
                ip_address,
                user_agent,
                detail,
                actor_user_id=actor_user_id,
            )
            self.db.flush()

    def _add_event(
        self,
        event_type: str,
        user_id: UUID | None,
        ip_address: str | None,
        user_agent: str | None,
        detail: dict | None,
        *,
        actor_user_id: UUID | None = None,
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
