"""Human approval endpoints."""

from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy.orm import Session

from backend.api.csrf import require_csrf
from backend.api.dependencies import get_current_user
from backend.schemas.approval import ApprovalDecision, ApprovalRead
from backend.services.approval_service import (
    ApprovalRevalidationError,
    ApprovalService,
)
from backend.storage.database import get_db
from backend.storage.models import User

router = APIRouter(prefix="/api/approvals", tags=["approvals"], dependencies=[Depends(require_csrf)])


@router.get("", response_model=list[ApprovalRead])
def list_approvals(offset: int = Query(0, ge=0), limit: int = Query(50, ge=1, le=100), approval_status: str | None = Query(None, alias="status"), db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    return ApprovalService(db).list(user, offset=offset, limit=limit, status=approval_status)


@router.get("/{approval_id}", response_model=ApprovalRead)
def get_approval(approval_id: UUID, db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    return ApprovalService(db).get(user, approval_id)


@router.post("/{approval_id}/approve", response_model=ApprovalRead)
def approve(approval_id: UUID, payload: ApprovalDecision, db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    try:
        return ApprovalService(db).decide(
            user,
            approval_id,
            approve=True,
            reason=payload.reason,
        )
    except ApprovalRevalidationError as exc:
        # The service committed only the append-only failure TaskEvent.
        db.commit()
        raise HTTPException(
            status_code=exc.status_code,
            detail=exc.detail,
        ) from exc


@router.post("/{approval_id}/reject", response_model=ApprovalRead)
def reject(approval_id: UUID, payload: ApprovalDecision, db: Session = Depends(get_db), user: User = Depends(get_current_user)):
    return ApprovalService(db).decide(user, approval_id, approve=False, reason=payload.reason)
