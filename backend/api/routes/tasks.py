"""Task and task-event endpoints."""

from uuid import UUID

from fastapi import APIRouter, Depends, Query, status
from sqlalchemy.orm import Session

from backend.api.csrf import require_csrf
from backend.api.dependencies import get_current_user
from backend.schemas.task import TaskCreate, TaskDetailRead, TaskEventRead, TaskRead
from backend.services.task_service import TaskService
from backend.settings import get_settings
from backend.storage.database import get_db
from backend.storage.models import User

router = APIRouter(prefix="/api/tasks", tags=["tasks"], dependencies=[Depends(require_csrf)])


@router.post("", response_model=TaskRead, status_code=status.HTTP_201_CREATED)
def create_task(payload: TaskCreate, db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    return TaskService(db, get_settings()).create(
        user, **payload.model_dump()
    )


@router.get("", response_model=list[TaskRead])
def list_tasks(offset: int = Query(0, ge=0), limit: int = Query(50, ge=1, le=100), project_id: UUID | None = None, session_id: UUID | None = None, task_status: str | None = Query(None, alias="status"), db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    return TaskService(db).list(user, offset=offset, limit=limit, project_id=project_id, session_id=session_id, status=task_status)


@router.get("/{task_id}", response_model=TaskDetailRead)
def get_task(task_id: UUID, db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    return TaskService(db).get(user, task_id)


@router.post("/{task_id}/cancel", response_model=TaskRead)
def cancel_task(task_id: UUID, db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    return TaskService(db).cancel(user, task_id)


@router.get("/{task_id}/events", response_model=list[TaskEventRead])
def list_task_events(task_id: UUID, after_sequence: int = Query(0, ge=0), limit: int = Query(200, ge=1, le=1000), db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    return TaskService(db).events(user, task_id, after_sequence=after_sequence, limit=limit)
