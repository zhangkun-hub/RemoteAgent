"""Conservative recovery for Workers that missed their heartbeat window."""

import logging
from datetime import timedelta

from sqlalchemy import select, update
from sqlalchemy.orm import Session, sessionmaker

from backend.process.identity import process_identity_matches
from backend.services.db import transaction
from backend.storage.models import Worker
from backend.storage.models.base import utc_now

logger = logging.getLogger(__name__)
_ACTIVE_WORKER_STATES = {"starting", "idle", "running", "stopping", "error"}


class WorkerRecovery:
    def __init__(self, session_factory: sessionmaker, *, stale_after: float):
        self.session_factory = session_factory
        self.stale_after = stale_after

    def recover_stale_workers(self) -> list[str]:
        now = utc_now()
        with self.session_factory() as db:
            workers = list(
                db.scalars(
                    select(Worker).where(
                        Worker.status.in_(_ACTIVE_WORKER_STATES),
                        (Worker.last_heartbeat.is_(None))
                        | (Worker.last_heartbeat < now - timedelta(seconds=self.stale_after)),
                    )
                )
            )
            candidates = [
                (w.worker_id, w.instance_id, w.process_id, w.process_started_at, w.status, w.current_task_id)
                for w in workers
            ]

        recovered: list[str] = []
        for worker_id, instance_id, process_id, started_at, prior_status, prior_task_id in candidates:
            if prior_status == "error" and prior_task_id is None:
                continue
            alive = process_identity_matches(process_id, started_at)
            with self.session_factory() as db:
                with transaction(db):
                    locked = db.execute(
                        update(Worker)
                        .where(
                            Worker.worker_id == worker_id,
                            Worker.instance_id == instance_id,
                            Worker.status.in_(_ACTIVE_WORKER_STATES),
                        )
                        .values(updated_at=Worker.updated_at)
                    )
                    if locked.rowcount != 1:
                        continue
                    worker = db.scalar(
                        select(Worker).where(
                            Worker.worker_id == worker_id,
                            Worker.instance_id == instance_id,
                        )
                    )
                    if worker is None:
                        continue
                    if alive is True:
                        # A slow or paused Worker is still live; never reclaim its Task.
                        continue
                    if alive is None:
                        worker.status = "error"
                        worker.updated_at = now
                        if prior_status != "error":
                            logger.error(
                                "Worker process identity could not be verified; task left untouched worker_id=%s task_id=%s",
                                worker_id,
                                worker.current_task_id,
                            )
                        continue

                    task_id = worker.current_task_id
                    # Only the Process Supervisor may release an execution owner,
                    # after it has durably confirmed the matching Job is empty.
                    # A stale Worker heartbeat never proves its child tree stopped.
                    worker.status = "error"
                    worker.updated_at = now
                    if prior_status != "error":
                        recovered.append(worker_id)
                    logger.warning(
                        "Marked exited Worker as error while preserving task ownership worker_id=%s task_id=%s",
                        worker_id,
                        task_id,
                    )
        return recovered
