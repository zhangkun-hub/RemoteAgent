"""RemoteAgent session endpoints."""

from uuid import UUID

from fastapi import APIRouter, Depends, Query, status
from sqlalchemy.orm import Session

from backend.api.csrf import require_csrf
from backend.api.dependencies import get_current_user
from backend.schemas.session import AgentSessionCreate, AgentSessionPatch, AgentSessionRead, SessionCreate, SessionPatch, SessionRead
from backend.services.session_service import SessionService
from backend.storage.database import get_db
from backend.storage.models import User

router = APIRouter(prefix="/api/sessions", tags=["sessions"], dependencies=[Depends(require_csrf)])


@router.post("", response_model=SessionRead, status_code=status.HTTP_201_CREATED)
def create_session(payload: SessionCreate, db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    return SessionService(db).create(user, **payload.model_dump())


@router.get("", response_model=list[SessionRead])
def list_sessions(offset: int = Query(0, ge=0), limit: int = Query(50, ge=1, le=100), project_id: UUID | None = None, session_status: str | None = Query(None, alias="status"), db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    return SessionService(db).list(user, offset=offset, limit=limit, project_id=project_id, status=session_status)


@router.get("/{session_id}", response_model=SessionRead)
def get_session(session_id: UUID, db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    return SessionService(db).get(user, session_id)


@router.patch("/{session_id}", response_model=SessionRead)
def patch_session(session_id: UUID, payload: SessionPatch, db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    changes = payload.model_dump(exclude_unset=True)
    return SessionService(db).patch(user, session_id, changes=changes)


@router.post("/{session_id}/close", response_model=SessionRead)
def close_session(session_id: UUID, db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    return SessionService(db).close(user, session_id)


@router.get("/{session_id}/agent-sessions", response_model=list[AgentSessionRead])
def list_agent_sessions(session_id: UUID, db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    return SessionService(db).list_agent_sessions(user, session_id)


@router.post("/{session_id}/agent-sessions", response_model=AgentSessionRead, status_code=status.HTTP_201_CREATED)
def create_agent_session(session_id: UUID, payload: AgentSessionCreate, db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    return SessionService(db).create_agent_session(user, session_id, **payload.model_dump())


@router.patch("/{session_id}/agent-sessions/{agent_session_id}", response_model=AgentSessionRead)
def patch_agent_session(session_id: UUID, agent_session_id: UUID, payload: AgentSessionPatch, db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    changes = payload.model_dump(exclude_unset=True)
    return SessionService(db).patch_agent_session(
        user, session_id, agent_session_id, **changes
    )
