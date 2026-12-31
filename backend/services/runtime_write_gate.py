"""Read-only Runtime Write Gate access for business services."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from backend.storage.models import RuntimeWriteGate


GATE_ID = 1


@dataclass(frozen=True, slots=True)
class RuntimeWriteGateSnapshot:
    state: str
    epoch: int | None
    updated_at: datetime | None
    updated_by: str | None
    available: bool

    @property
    def is_open(self) -> bool:
        return (
            self.available
            and self.state == "open"
            and self.epoch is not None
        )


def read_runtime_write_gate(db: Session) -> RuntimeWriteGateSnapshot:
    """Return a fail-closed snapshot; business services never update the row."""
    try:
        row = db.get(RuntimeWriteGate, GATE_ID)
    except SQLAlchemyError:
        return RuntimeWriteGateSnapshot(
            state="closed",
            epoch=None,
            updated_at=None,
            updated_by=None,
            available=False,
        )
    if (
        row is None
        or row.state not in {"open", "closed"}
        or not isinstance(row.epoch, int)
        or row.epoch < 0
    ):
        return RuntimeWriteGateSnapshot(
            state="closed",
            epoch=None,
            updated_at=None,
            updated_by=None,
            available=False,
        )
    return RuntimeWriteGateSnapshot(
        state=row.state,
        epoch=row.epoch,
        updated_at=row.updated_at,
        updated_by=row.updated_by,
        available=True,
    )


__all__ = [
    "GATE_ID",
    "RuntimeWriteGateSnapshot",
    "read_runtime_write_gate",
]
