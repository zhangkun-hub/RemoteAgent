"""RemoteAgent session and native-session link management."""

from __future__ import annotations

import os
from pathlib import Path
from uuid import UUID

from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from backend.services.db import transaction
from backend.services.errors import DomainError
from backend.storage.models import AgentSession, Project, SessionRecord, User

AGENT_TYPES = {"codex", "claude_code"}
_PATCH_UNSET = object()


class SessionService:
    def __init__(self, db: Session):
        self.db = db

    def create(self, user: User, *, project_id: UUID, title: str | None) -> SessionRecord:
        with transaction(self.db):
            project = self.db.scalar(select(Project).where(Project.id == project_id, Project.owner_id == user.id))
            if project is None:
                raise DomainError(404, "Project not found")
            locked = self.db.execute(update(Project).where(Project.id == project_id, Project.status == "active").values(updated_at=Project.updated_at))
            if not locked.rowcount:
                raise DomainError(409, "Project is inactive")
            session = SessionRecord(user_id=user.id, project_id=project_id, title=title, status="active")
            self.db.add(session)
            self.db.flush()
        return session

    def get(self, user: User, session_id: UUID) -> SessionRecord:
        item = self.db.scalar(select(SessionRecord).where(SessionRecord.id == session_id, SessionRecord.user_id == user.id))
        if item is None:
            raise DomainError(404, "Session not found")
        return item

    def list(self, user: User, *, offset: int, limit: int, project_id: UUID | None, status: str | None) -> list[SessionRecord]:
        query = select(SessionRecord).where(SessionRecord.user_id == user.id)
        if project_id:
            query = query.where(SessionRecord.project_id == project_id)
        if status:
            query = query.where(SessionRecord.status == status)
        return list(self.db.scalars(query.order_by(SessionRecord.updated_at.desc()).offset(offset).limit(limit)))

    def patch(
        self,
        user: User,
        session_id: UUID,
        *,
        changes: dict[str, object],
    ) -> SessionRecord:
        if not changes:
            raise DomainError(422, "At least one updatable field must be provided")
        unknown = set(changes) - {"title"}
        if unknown:
            raise DomainError(422, f"Unsupported session fields: {sorted(unknown)}")
        item = self.get(user, session_id)
        if "title" in changes:
            title = changes["title"]
            if title is not None and not isinstance(title, str):
                raise DomainError(422, "Session title must be a string or null")
            item.title = title
        self.db.flush()
        return item

    def close(self, user: User, session_id: UUID) -> SessionRecord:
        item = self.get(user, session_id)
        item.status = "closed"
        self.db.flush()
        return item

    def create_agent_session(self, user: User, session_id: UUID, *, agent_type: str, working_directory: str, native_session_id: str | None) -> AgentSession:
        if agent_type not in AGENT_TYPES:
            raise DomainError(422, "Unsupported agent_type")
        session = self.get(user, session_id)
        if session.status != "active":
            raise DomainError(409, "Session is closed")
        project = self.db.get(Project, session.project_id)
        if project is None or project.status != "active":
            raise DomainError(409, "Project is inactive")
        try:
            workdir = Path(working_directory).resolve(strict=True)
            project_root = Path(project.root_path).resolve(strict=True)
        except (OSError, RuntimeError) as exc:
            raise DomainError(422, "Working directory cannot be resolved") from exc
        try:
            in_project = os.path.commonpath([os.path.normcase(str(workdir)), os.path.normcase(str(project_root))]) == os.path.normcase(str(project_root))
        except ValueError:
            in_project = False
        if not workdir.is_dir() or not in_project:
            raise DomainError(403, "Working directory must be inside the project")
        record = AgentSession(session_id=session.id, agent_type=agent_type, native_session_id=native_session_id, working_directory=str(workdir), status="active")
        try:
            with transaction(self.db):
                self.db.add(record)
                self.db.flush()
        except IntegrityError as exc:
            raise DomainError(409, "An agent session of this type is already linked or the native ID is in use") from exc
        return record

    def list_agent_sessions(self, user: User, session_id: UUID) -> list[AgentSession]:
        self.get(user, session_id)
        return list(self.db.scalars(select(AgentSession).where(AgentSession.session_id == session_id).order_by(AgentSession.created_at)))

    def patch_agent_session(
        self,
        user: User,
        session_id: UUID,
        agent_session_id: UUID,
        *,
        native_session_id: str | None | object = _PATCH_UNSET,
        status: str | None | object = _PATCH_UNSET,
    ) -> AgentSession:
        has_native_update = (
            native_session_id is not _PATCH_UNSET
            and native_session_id is not None
        )
        has_status_update = status is not _PATCH_UNSET and status is not None
        if not has_native_update and not has_status_update:
            raise DomainError(422, "At least one updatable field must be provided")
        self.get(user, session_id)
        item = self.db.scalar(select(AgentSession).where(AgentSession.id == agent_session_id, AgentSession.session_id == session_id))
        if item is None:
            raise DomainError(404, "Agent session not found")
        if native_session_id is not _PATCH_UNSET and native_session_id is not None:
            if not isinstance(native_session_id, str):
                raise DomainError(422, "Agent native session ID must be a string")
            item.native_session_id = native_session_id
        if status is not _PATCH_UNSET and status is not None:
            if not isinstance(status, str) or status not in {
                "active",
                "ended",
                "invalid",
            }:
                raise DomainError(422, "Unsupported agent session status")
            item.status = status
        try:
            self.db.flush()
        except IntegrityError as exc:
            raise DomainError(409, "Native session ID is already linked in this scope") from exc
        return item
