"""Scan linked task events and durably enqueue their notifications."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from uuid import UUID

from sqlalchemy import exists, select, update
from sqlalchemy.orm import Session

from backend.services.channel_outbox_service import (
    TASK_EVENT_NOTIFICATION_TYPES,
    ChannelOutboxService,
)
from backend.services.db import transaction
from backend.services.errors import DomainError
from backend.storage.models import (
    ChannelConnector,
    ChannelOutboxMessage,
    ChannelTaskLink,
    TaskEvent,
)


@dataclass(frozen=True)
class TaskEventScanResult:
    scanned_count: int
    created_count: int
    duplicate_count: int


class ChannelTaskEventScanner:
    def __init__(
        self,
        session_factory: Callable[[], Session],
        connector_id: UUID,
        *,
        batch_size: int = 100,
    ) -> None:
        if (
            isinstance(batch_size, bool)
            or not isinstance(batch_size, int)
            or not 1 <= batch_size <= 1000
        ):
            raise ValueError("Scanner batch size must be between 1 and 1000")
        self.session_factory = session_factory
        self.connector_id = connector_id
        self.batch_size = batch_size

    def scan_once(self) -> TaskEventScanResult:
        with self.session_factory() as db:
            with transaction(db):
                # Serialize scanners on SQLite before the read-then-insert
                # sequence. The value is unchanged; this only reserves writing.
                reserved = db.execute(
                    update(ChannelConnector)
                    .where(ChannelConnector.id == self.connector_id)
                    .values(updated_at=ChannelConnector.updated_at)
                    .execution_options(synchronize_session=False)
                )
                if reserved.rowcount != 1:
                    raise DomainError(404, "Channel connector not found")

                already_enqueued = exists(
                    select(ChannelOutboxMessage.id).where(
                        ChannelOutboxMessage.source_task_event_id == TaskEvent.id
                    )
                )
                event_ids = list(
                    db.scalars(
                        select(TaskEvent.id)
                        .join(ChannelTaskLink, ChannelTaskLink.task_id == TaskEvent.task_id)
                        .where(
                            ChannelTaskLink.connector_id == self.connector_id,
                            TaskEvent.event_type.in_(
                                sorted(TASK_EVENT_NOTIFICATION_TYPES)
                            ),
                            ~already_enqueued,
                        )
                        .order_by(
                            TaskEvent.created_at.asc(),
                            TaskEvent.sequence.asc(),
                            TaskEvent.id.asc(),
                        )
                        .limit(self.batch_size)
                    )
                )

                outbox_service = ChannelOutboxService(db)
                created = 0
                duplicates = 0
                for event_id in event_ids:
                    result = outbox_service.enqueue_task_event_notification(event_id)
                    if result.outcome == "created":
                        created += 1
                    elif result.outcome == "duplicate":
                        duplicates += 1
                    else:
                        raise RuntimeError("Scanned task event became not applicable")
                return TaskEventScanResult(
                    scanned_count=len(event_ids),
                    created_count=created,
                    duplicate_count=duplicates,
                )
