"""Project management endpoints."""

from uuid import UUID

from fastapi import APIRouter, Depends, Query, status
from sqlalchemy.orm import Session

from backend.api.csrf import require_csrf
from backend.api.dependencies import get_current_user
from backend.schemas.project import ProjectCreate, ProjectPatch, ProjectRead
from backend.services.project_service import ProjectService
from backend.settings import get_settings
from backend.storage.database import get_db
from backend.storage.models import User

router = APIRouter(prefix="/api/projects", tags=["projects"], dependencies=[Depends(require_csrf)])


@router.post("", response_model=ProjectRead, status_code=status.HTTP_201_CREATED)
def create_project(payload: ProjectCreate, db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    return ProjectService(db, get_settings()).create(user, **payload.model_dump())


@router.get("", response_model=list[ProjectRead])
def list_projects(offset: int = Query(0, ge=0), limit: int = Query(50, ge=1, le=100), name: str | None = None, project_type: str | None = None, status: str | None = None, db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    return ProjectService(db, get_settings()).list(user, offset=offset, limit=limit, name=name, project_type=project_type, status=status)


@router.get("/{project_id}", response_model=ProjectRead)
def get_project(project_id: UUID, db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    return ProjectService(db, get_settings()).get(user, project_id)


@router.patch("/{project_id}", response_model=ProjectRead)
def patch_project(project_id: UUID, payload: ProjectPatch, db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    changes = payload.model_dump(exclude_unset=True)
    return ProjectService(db, get_settings()).patch(
        user, project_id, changes=changes
    )


@router.post("/{project_id}/deactivate", response_model=ProjectRead)
def deactivate_project(project_id: UUID, db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    return ProjectService(db, get_settings()).deactivate(user, project_id)


@router.post("/{project_id}/restore", response_model=ProjectRead)
def restore_project(project_id: UUID, db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    return ProjectService(db, get_settings()).restore(user, project_id)
