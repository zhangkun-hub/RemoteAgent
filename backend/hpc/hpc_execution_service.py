"""Durable HPC job execution, reconciliation, and cancellation service."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
import os
from uuid import UUID, uuid4

from sqlalchemy import and_, exists, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import sessionmaker

from backend.hpc.slurm_client import (
    SUSTECH_PARTITION,
    SlurmAccounting,
    SlurmClient,
    SlurmClientError,
    normalize_slurm_state,
    parse_slurm_job_id,
)
from backend.hpc.dmrg_spec import (
    DmrgArtifacts,
    DmrgConfigurationError,
)
from backend.hpc.dmrg_task_service import (
    DmrgBindingError,
    STAGED_FILES_EVENT,
    load_frozen_dmrg_artifacts,
    validate_frozen_dmrg_binding,
    validate_staged_dmrg_binding,
)
from backend.hpc.remote_files import (
    RemoteFileClient,
    RemoteFileError,
)
from backend.hpc.ssh_transport import (
    SUSTECH_ALIAS,
    SshTransport,
    SshTransportError,
)
from backend.security.policy_engine import (
    HPC_SLURM_ADAPTER,
    HPC_SLURM_CAPABILITIES,
    HPC_SLURM_PROFILE,
)
from backend.security.policy_runtime import (
    PolicyExecutionError,
    RuntimeExecutionProfile,
    validate_task_for_execution,
)
from backend.services.db import transaction
from backend.services.task_state_machine import (
    TaskStateMachine,
    append_event,
)
from backend.settings import Settings
from backend.storage.models import Approval, HpcJob, Task, TaskEvent
from backend.storage.models.base import utc_now

_POLL_JOB_STATES = ("submitted", "pending", "running")
_EXPLICIT_SUBMISSION_FAILURES = frozenset(
    {
        "slurm_script_path_invalid",
        "slurm_submit_rejected",
        "slurm_submit_metadata_invalid",
        "slurm_job_name_invalid",
    }
)
# Allow bounded clock skew around the durable submission-attempt timestamp.
_SUBMISSION_RECOVERY_SKEW = timedelta(minutes=5)
_SUBMISSION_RECOVERY_LOOKBACK_DAYS = 90
_HPC_DMRG_TASK_TYPE = "hpc_dmrg"
_HPC_FILES_STAGED_EVENT = STAGED_FILES_EVENT
_STAGING_RETRYABLE_ERRORS = frozenset(
    {
        "remote_stat_unavailable",
        "remote_mkdir_unavailable",
        "remote_sha256sum_unavailable",
        "remote_find_unavailable",
        "remote_mv_unavailable",
        "remote_publish_failed",
        "remote_scp_upload_failed",
        "remote_local_staging_failed",
    }
)
_STAGED_DMRG_FILES = (
    ("params.json", "inputs/params.json"),
    ("spec.json", "inputs/spec.json"),
    ("run.sbatch", "run.sbatch"),
)
_SUBMISSION_VERIFY_RETRYABLE_ERRORS = frozenset(
    {
        "remote_stat_unavailable",
        "remote_sha256sum_unavailable",
    }
)


class HpcExecutionMode(StrEnum):
    STAGING_ONLY = "staging_only"
    SUBMIT = "submit"


@dataclass(frozen=True)
class _SubmissionClaim:
    job_id: UUID
    task_id: UUID
    remote_workdir: str
    script_path: str
    stdout_path: str
    stderr_path: str
    job_name: str
    claim_token: UUID


@dataclass(frozen=True)
class _PollJob:
    job_id: UUID
    task_id: UUID
    job_name: str
    slurm_job_id: str
    state: str


@dataclass(frozen=True)
class _UnknownSubmission:
    job_id: UUID
    task_id: UUID
    job_name: str
    remote_workdir: str
    script_path: str
    stdout_path: str
    stderr_path: str
    submission_attempted_at: datetime | None


class HpcExecutionService:
    """Advance HPC Task/HpcJob state using DB-first, no-long-transaction logic."""

    def __init__(
        self,
        session_factory: sessionmaker,
        settings: Settings,
        *,
        slurm_client=None,
        remote_file_client=None,
        owner_id: str | None = None,
        clock=None,
        mode: HpcExecutionMode,
    ) -> None:
        if not isinstance(mode, HpcExecutionMode):
            raise TypeError(
                "HpcExecutionService requires an explicit "
                "HpcExecutionMode"
            )
        self.session_factory = session_factory
        self.settings = settings
        self.mode = mode
        self.owner_id = owner_id or (
            f"hpc-runtime:{socket_hostname()}:{os.getpid()}:{uuid4()}"
        )
        if (
            not isinstance(self.owner_id, str)
            or not 1 <= len(self.owner_id) <= 128
            or any(ord(character) < 32 for character in self.owner_id)
        ):
            raise ValueError("Invalid HPC execution owner")
        self._clock = clock or utc_now
        if slurm_client is None:
            transport = SshTransport(
                alias=SUSTECH_ALIAS,
                ssh_path=settings.hpc_ssh_path,
                scp_path=settings.hpc_scp_path,
                allowed_remote_root=settings.hpc_remote_root,
                connect_timeout=settings.hpc_connect_timeout_seconds,
                command_timeout=settings.hpc_command_timeout_seconds,
                max_output_bytes=settings.hpc_max_output_bytes,
            )
            slurm_client = SlurmClient(
                transport,
                allowed_remote_root=settings.hpc_remote_root,
                ownership_guard=self._is_remote_agent_job_owned,
            )
            if (
                remote_file_client is None
                and settings.hpc_remote_root is not None
            ):
                remote_file_client = RemoteFileClient(
                    transport,
                    remote_root=settings.hpc_remote_root,
                    local_root=settings.hpc_local_file_root,
                )
        self.slurm_client = slurm_client
        self.remote_file_client = remote_file_client

    def run_once(self) -> bool:
        """Run one bounded reconciliation/submission/polling pass."""
        if self.mode is HpcExecutionMode.STAGING_ONLY:
            did_work = False
            did_work |= self._recover_expired_staging()
            did_work |= self._stage_next()
            return did_work

        did_work = False
        did_work |= self._recover_expired_staging()
        did_work |= self._recover_expired_submission_reviews()
        did_work |= self._recover_expired_submissions()
        did_work |= self._stage_next()
        did_work |= self._reconcile_unknown_submissions()
        did_work |= self._submit_next()
        did_work |= self._poll_active_jobs()
        return did_work

    def _submit_mode_enabled(self) -> bool:
        return self.mode is HpcExecutionMode.SUBMIT

    def _hpc_profile(self) -> RuntimeExecutionProfile:
        return RuntimeExecutionProfile(
            app_env=(self.settings.app_env or "").strip().lower(),
            adapter_type=HPC_SLURM_ADAPTER,
            execution_profile_id=HPC_SLURM_PROFILE,
            execution_capabilities=HPC_SLURM_CAPABILITIES,
        )

    def _is_remote_agent_job_owned(self, slurm_job_id: str) -> bool:
        try:
            validated = parse_slurm_job_id(slurm_job_id)
        except SlurmClientError:
            return False
        with self.session_factory() as db:
            return db.scalar(
                select(HpcJob.id)
                .join(Task, Task.id == HpcJob.task_id)
                .where(
                    HpcJob.slurm_job_id == validated,
                    HpcJob.state.in_(
                        ("submitted", "pending", "running")
                    ),
                    Task.execution_backend == "hpc",
                )
                .limit(1)
            ) is not None

    @staticmethod
    def _cancel_requested(db, task_id: UUID) -> bool:
        return db.scalar(
            select(TaskEvent.id)
            .where(
                TaskEvent.task_id == task_id,
                TaskEvent.event_type == "task.cancel_requested",
            )
            .limit(1)
        ) is not None

    def _recover_expired_submissions(self) -> bool:
        if not self._submit_mode_enabled():
            return False
        now = self._clock()
        did_work = False
        with self.session_factory() as db:
            with transaction(db):
                jobs = list(
                    db.scalars(
                        select(HpcJob)
                        .join(Task, Task.id == HpcJob.task_id)
                        .where(
                            HpcJob.state == "submitting",
                            HpcJob.lease_expires_at.is_not(None),
                            HpcJob.lease_expires_at <= now,
                            Task.execution_backend == "hpc",
                        )
                    )
                )
                for job in jobs:
                    changed = db.execute(
                        update(HpcJob)
                        .where(
                            HpcJob.id == job.id,
                            HpcJob.state == "submitting",
                            HpcJob.lease_expires_at <= now,
                        )
                        .values(
                            state="submission_unknown",
                            claim_owner=None,
                            claim_token=None,
                            lease_expires_at=None,
                            last_error="submission_lease_expired",
                            updated_at=now,
                        )
                    )
                    if changed.rowcount != 1:
                        continue
                    task = db.get(Task, job.task_id)
                    if task is not None and task.status == "queued":
                        append_event(
                            db,
                            task,
                            "hpc.submission_unknown",
                            "Remote Slurm submission result is unknown",
                            {
                                "job_name": job.job_name,
                                "reason": "submission_lease_expired",
                            },
                        )
                    did_work = True
        return did_work

    def _recover_expired_staging(self) -> bool:
        now = self._clock()
        did_work = False
        staged = exists(
            select(TaskEvent.id).where(
                TaskEvent.task_id == HpcJob.task_id,
                TaskEvent.event_type == _HPC_FILES_STAGED_EVENT,
            )
        )
        with self.session_factory() as db:
            with transaction(db):
                jobs = list(
                    db.scalars(
                        select(HpcJob)
                        .join(Task, Task.id == HpcJob.task_id)
                        .where(
                            HpcJob.state == "pending_submit",
                            HpcJob.submission_attempted_at.is_(None),
                            HpcJob.claim_owner.is_not(None),
                            HpcJob.lease_expires_at.is_not(None),
                            HpcJob.lease_expires_at <= now,
                            Task.execution_backend == "hpc",
                            Task.task_type == _HPC_DMRG_TASK_TYPE,
                            ~staged,
                        )
                    )
                )
                for job in jobs:
                    changed = db.execute(
                        update(HpcJob)
                        .where(
                            HpcJob.id == job.id,
                            HpcJob.state == "pending_submit",
                            HpcJob.submission_attempted_at.is_(None),
                            HpcJob.claim_owner == job.claim_owner,
                            HpcJob.claim_token == job.claim_token,
                            HpcJob.lease_expires_at <= now,
                        )
                        .values(
                            claim_owner=None,
                            claim_token=None,
                            lease_expires_at=None,
                            last_error="staging_lease_expired",
                            updated_at=now,
                        )
                    )
                    if changed.rowcount == 1:
                        did_work = True
        return did_work

    def _recover_expired_submission_reviews(self) -> bool:
        if not self._submit_mode_enabled():
            return False
        now = self._clock()
        did_work = False
        staged = exists(
            select(TaskEvent.id).where(
                TaskEvent.task_id == HpcJob.task_id,
                TaskEvent.event_type == _HPC_FILES_STAGED_EVENT,
            )
        )
        with self.session_factory() as db:
            with transaction(db):
                jobs = list(
                    db.scalars(
                        select(HpcJob)
                        .join(Task, Task.id == HpcJob.task_id)
                        .where(
                            HpcJob.state == "pending_submit",
                            HpcJob.submission_attempted_at.is_(None),
                            HpcJob.claim_owner.is_not(None),
                            HpcJob.lease_expires_at.is_not(None),
                            HpcJob.lease_expires_at <= now,
                            Task.execution_backend == "hpc",
                            or_(
                                Task.task_type == "hpc_slurm",
                                and_(
                                    Task.task_type
                                    == _HPC_DMRG_TASK_TYPE,
                                    staged,
                                ),
                            ),
                        )
                    )
                )
                for job in jobs:
                    changed = db.execute(
                        update(HpcJob)
                        .where(
                            HpcJob.id == job.id,
                            HpcJob.state == "pending_submit",
                            HpcJob.submission_attempted_at.is_(None),
                            HpcJob.claim_owner == job.claim_owner,
                            HpcJob.claim_token == job.claim_token,
                            HpcJob.lease_expires_at <= now,
                        )
                        .values(
                            claim_owner=None,
                            claim_token=None,
                            lease_expires_at=None,
                            last_error="submission_review_lease_expired",
                            last_polled_at=now,
                            updated_at=now,
                        )
                    )
                    if changed.rowcount == 1:
                        did_work = True
        return did_work

    def _claim_next_staging(self) -> _SubmissionClaim | None:
        now = self._clock()
        lease = now + timedelta(
            seconds=self.settings.hpc_lease_seconds
        )
        with self.session_factory() as db:
            with transaction(db):
                candidates = list(
                    db.scalars(
                        select(HpcJob)
                        .join(Task, Task.id == HpcJob.task_id)
                        .where(
                            HpcJob.state == "pending_submit",
                            HpcJob.claim_owner.is_(None),
                            HpcJob.submission_attempted_at.is_(None),
                            Task.status == "queued",
                            Task.execution_backend == "hpc",
                            Task.task_type == _HPC_DMRG_TASK_TYPE,
                            ~exists(
                                select(TaskEvent.id).where(
                                    TaskEvent.task_id
                                    == HpcJob.task_id,
                                    TaskEvent.event_type
                                    == _HPC_FILES_STAGED_EVENT,
                                )
                            ),
                        )
                        .order_by(
                            HpcJob.created_at.asc(),
                            HpcJob.id.asc(),
                        )
                        .limit(50)
                    )
                )
                for job in candidates:
                    task = db.get(Task, job.task_id)
                    if task is None:
                        continue
                    try:
                        validate_task_for_execution(
                            db,
                            task,
                            self._hpc_profile(),
                        )
                    except PolicyExecutionError as exc:
                        self._fail_policy_validation(
                            db,
                            job,
                            task,
                            exc.code,
                            now,
                        )
                        continue
                    token = uuid4()
                    changed = db.execute(
                        update(HpcJob)
                        .where(
                            HpcJob.id == job.id,
                            HpcJob.state == "pending_submit",
                            HpcJob.claim_owner.is_(None),
                            HpcJob.submission_attempted_at.is_(None),
                        )
                        .values(
                            claim_owner=self.owner_id,
                            claim_token=token,
                            lease_expires_at=lease,
                            last_error=None,
                            updated_at=now,
                        )
                    )
                    if changed.rowcount != 1:
                        continue
                    append_event(
                        db,
                        task,
                        "hpc.staging_started",
                        "HPC DMRG file staging started",
                        {"job_name": job.job_name},
                    )
                    return _SubmissionClaim(
                        job_id=job.id,
                        task_id=job.task_id,
                        remote_workdir=job.remote_workdir,
                        script_path=job.script_path,
                        stdout_path=job.stdout_path,
                        stderr_path=job.stderr_path,
                        job_name=job.job_name,
                        claim_token=token,
                    )
        return None

    def _stage_next(self) -> bool:
        claim = self._claim_next_staging()
        if claim is None:
            return False
        artifacts: DmrgArtifacts | None = None
        try:
            artifacts = self._prepare_staging_artifacts(claim)
            if artifacts is None:
                return True
            self._ensure_and_upload_staging(claim, artifacts)
        except PolicyExecutionError as exc:
            self._fail_staging(claim, exc.code)
            return True
        except DmrgBindingError as exc:
            self._fail_staging(claim, exc.code)
            return True
        except DmrgConfigurationError as exc:
            self._fail_staging(
                claim,
                "hpc_dmrg_configuration_invalid",
            )
            return True
        except RemoteFileError as exc:
            if exc.code in _STAGING_RETRYABLE_ERRORS:
                self._release_staging_claim(claim, exc.code)
            else:
                self._fail_staging(claim, exc.code)
            return True
        except Exception as exc:
            self._release_staging_claim(
                claim,
                f"staging_error:{type(exc).__name__}",
            )
            return True
        self._complete_staging(claim, artifacts)
        return True

    def _prepare_staging_artifacts(
        self,
        claim: _SubmissionClaim,
    ) -> DmrgArtifacts | None:
        with self.session_factory() as db:
            job = db.scalar(
                select(HpcJob)
                .where(HpcJob.id == claim.job_id)
                .execution_options(populate_existing=True)
            )
            task = db.get(Task, claim.task_id)
            if (
                job is None
                or task is None
                or job.state != "pending_submit"
                or job.claim_token != claim.claim_token
                or job.submission_attempted_at is not None
                or task.status != "queued"
                or task.execution_backend != "hpc"
                or task.task_type != _HPC_DMRG_TASK_TYPE
            ):
                return None
            validate_task_for_execution(
                db,
                task,
                self._hpc_profile(),
            )
            approval = db.scalar(
                select(Approval)
                .where(
                    Approval.task_id == task.id,
                    Approval.status == "approved",
                    Approval.requested_by == task.user_id,
                    Approval.reviewed_by == task.user_id,
                )
                .limit(1)
            )
            if approval is None:
                raise DmrgBindingError(
                    "hpc_dmrg_approval_missing"
                )
            artifacts = load_frozen_dmrg_artifacts(db, task.id)
            validate_frozen_dmrg_binding(
                task,
                job,
                artifacts,
                approval=approval,
                settings=self.settings,
            )
            return artifacts

    def _ensure_and_upload_staging(
        self,
        claim: _SubmissionClaim,
        artifacts: DmrgArtifacts,
    ) -> None:
        if self.remote_file_client is None:
            raise DmrgBindingError(
                "hpc_remote_file_client_missing"
            )
        paths = self.remote_file_client.ensure_task_workspace(
            claim.task_id
        )
        if paths != artifacts.paths:
            raise DmrgBindingError("hpc_dmrg_paths_mismatch")

        artifacts_by_name = (
            ("params.json", artifacts.params_bytes),
            ("spec.json", artifacts.spec_bytes),
            (
                "run.sbatch",
                artifacts.sbatch_text.encode("utf-8"),
            ),
        )
        relative_paths = {
            "params.json": "inputs/params.json",
            "spec.json": "inputs/spec.json",
            "run.sbatch": "run.sbatch",
        }
        expected_hashes = artifacts.artifact_sha256_map()
        for artifact_name, content in artifacts_by_name:
            expected_sha = expected_hashes[artifact_name]
            staged = self.remote_file_client.upload_artifact(
                claim.task_id,
                artifact_name,
                content,
                expected_sha256=expected_sha,
            )
            record = self.remote_file_client.publish_staged_artifact(
                staged
            )
            relative_path = relative_paths[artifact_name]
            if (
                record.relative_path != relative_path
                or record.sha256 != expected_sha
            ):
                raise RemoteFileError("remote_sha256_mismatch")
            verified = self.remote_file_client.verify_remote_sha256(
                claim.task_id,
                relative_path,
            )
            if verified != expected_sha:
                raise RemoteFileError("remote_sha256_mismatch")

    def _complete_staging(
        self,
        claim: _SubmissionClaim,
        artifacts: DmrgArtifacts,
    ) -> bool:
        now = self._clock()
        with self.session_factory() as db:
            with transaction(db):
                task = db.scalar(
                    select(Task)
                    .where(Task.id == claim.task_id)
                    .execution_options(populate_existing=True)
                )
                job = db.scalar(
                    select(HpcJob)
                    .where(HpcJob.id == claim.job_id)
                    .execution_options(populate_existing=True)
                )
                if (
                    task is None
                    or job is None
                    or task.status != "queued"
                    or job.state != "pending_submit"
                    or job.claim_token != claim.claim_token
                    or job.submission_attempted_at is not None
                ):
                    return False
                changed = db.execute(
                    update(HpcJob)
                    .where(
                        HpcJob.id == claim.job_id,
                        HpcJob.task_id == claim.task_id,
                        HpcJob.state == "pending_submit",
                        HpcJob.claim_token == claim.claim_token,
                        HpcJob.submission_attempted_at.is_(None),
                    )
                    .values(
                        claim_owner=None,
                        claim_token=None,
                        lease_expires_at=None,
                        last_error=None,
                        updated_at=now,
                    )
                )
                if changed.rowcount != 1:
                    return False
                append_event(
                    db,
                    task,
                    _HPC_FILES_STAGED_EVENT,
                    "HPC DMRG files staged and verified",
                    {
                        "job_name": claim.job_name,
                        "params_sha256": artifacts.params_sha256,
                        "spec_sha256": artifacts.spec_sha256,
                        "sbatch_sha256": artifacts.sbatch_sha256,
                        "artifact_sha256": (
                            artifacts.artifact_sha256_map()
                        ),
                    },
                )
                return True

    def _release_staging_claim(
        self,
        claim: _SubmissionClaim,
        error_code: str,
    ) -> None:
        now = self._clock()
        with self.session_factory() as db:
            with transaction(db):
                db.execute(
                    update(HpcJob)
                    .where(
                        HpcJob.id == claim.job_id,
                        HpcJob.task_id == claim.task_id,
                        HpcJob.state == "pending_submit",
                        HpcJob.claim_token == claim.claim_token,
                        HpcJob.submission_attempted_at.is_(None),
                    )
                    .values(
                        claim_owner=None,
                        claim_token=None,
                        lease_expires_at=None,
                        last_error=error_code[:200],
                        updated_at=now,
                    )
                )

    def _fail_staging(
        self,
        claim: _SubmissionClaim,
        error_code: str,
    ) -> bool:
        now = self._clock()
        with self.session_factory() as db:
            with transaction(db):
                changed = db.execute(
                    update(HpcJob)
                    .where(
                        HpcJob.id == claim.job_id,
                        HpcJob.task_id == claim.task_id,
                        HpcJob.state == "pending_submit",
                        HpcJob.claim_token == claim.claim_token,
                        HpcJob.submission_attempted_at.is_(None),
                    )
                    .values(
                        state="failed",
                        claim_owner=None,
                        claim_token=None,
                        lease_expires_at=None,
                        last_error=error_code[:200],
                        finished_at=now,
                        updated_at=now,
                    )
                )
                if changed.rowcount != 1:
                    return False
                task = db.scalar(
                    select(Task)
                    .where(Task.id == claim.task_id)
                    .execution_options(populate_existing=True)
                )
                if task is None or task.status != "queued":
                    return True
                append_event(
                    db,
                    task,
                    "hpc.staging_failed",
                    "HPC DMRG staging failed",
                    {"reason_code": error_code[:200]},
                )
                TaskStateMachine(db).transition(
                    task.id,
                    "failed",
                    "task.failed",
                    content="HPC DMRG staging failed",
                    error_message=error_code,
                    metadata={
                        "execution_backend": "hpc",
                        "reason_code": error_code,
                    },
                )
                return True

    @staticmethod
    def _fail_policy_validation(
        db,
        job: HpcJob,
        task: Task,
        error_code: str,
        now: datetime,
    ) -> None:
        changed = db.execute(
            update(HpcJob)
            .where(
                HpcJob.id == job.id,
                HpcJob.state == "pending_submit",
                HpcJob.submission_attempted_at.is_(None),
            )
            .values(
                state="failed",
                claim_owner=None,
                claim_token=None,
                lease_expires_at=None,
                last_error=error_code,
                finished_at=now,
                updated_at=now,
            )
        )
        if changed.rowcount != 1:
            return
        TaskStateMachine(db).transition(
            task.id,
            "failed",
            "task.failed",
            content="HPC policy validation failed",
            error_message=error_code,
            metadata={"reason_code": error_code},
        )

    def _claim_next_submission(self) -> _SubmissionClaim | None:
        if not self._submit_mode_enabled():
            return None
        now = self._clock()
        lease = now + timedelta(
            seconds=max(
                float(self.settings.hpc_lease_seconds),
                3.0
                * float(self.settings.hpc_command_timeout_seconds)
                + 5.0,
            )
        )
        retry_before = now - timedelta(
            seconds=float(
                self.settings.hpc_runtime_backoff_seconds
            )
        )
        staged = exists(
            select(TaskEvent.id).where(
                TaskEvent.task_id == HpcJob.task_id,
                TaskEvent.event_type
                == _HPC_FILES_STAGED_EVENT,
            )
        )
        retry_allowed = or_(
            HpcJob.last_error.is_(None),
            ~HpcJob.last_error.in_(
                _SUBMISSION_VERIFY_RETRYABLE_ERRORS
            ),
            HpcJob.last_polled_at.is_(None),
            HpcJob.last_polled_at <= retry_before,
        )
        with self.session_factory() as db:
            with transaction(db):
                candidates = list(
                    db.scalars(
                        select(HpcJob)
                        .join(Task, Task.id == HpcJob.task_id)
                        .where(
                            HpcJob.state == "pending_submit",
                            HpcJob.claim_owner.is_(None),
                            HpcJob.submission_attempted_at.is_(None),
                            Task.status == "queued",
                            Task.execution_backend == "hpc",
                            or_(
                                Task.task_type == "hpc_slurm",
                                and_(
                                    Task.task_type
                                    == _HPC_DMRG_TASK_TYPE,
                                    staged,
                                ),
                            ),
                            retry_allowed,
                        )
                        .order_by(HpcJob.created_at.asc(), HpcJob.id.asc())
                        .limit(50)
                    )
                )
                for job in candidates:
                    token = uuid4()
                    changed = db.execute(
                        update(HpcJob)
                        .where(
                            HpcJob.id == job.id,
                            HpcJob.state == "pending_submit",
                            HpcJob.claim_owner.is_(None),
                            HpcJob.submission_attempted_at.is_(None),
                            retry_allowed,
                        )
                        .values(
                            claim_owner=self.owner_id,
                            claim_token=token,
                            lease_expires_at=lease,
                            last_error=None,
                            updated_at=now,
                        )
                    )
                    if changed.rowcount != 1:
                        continue
                    return _SubmissionClaim(
                        job_id=job.id,
                        task_id=job.task_id,
                        remote_workdir=job.remote_workdir,
                        script_path=job.script_path,
                        stdout_path=job.stdout_path,
                        stderr_path=job.stderr_path,
                        job_name=job.job_name,
                        claim_token=token,
                    )
        return None

    def _validate_submission_claim(
        self,
        claim: _SubmissionClaim,
    ) -> DmrgArtifacts | None:
        with self.session_factory() as db:
            job = db.scalar(
                select(HpcJob)
                .where(
                    HpcJob.id == claim.job_id,
                    HpcJob.task_id == claim.task_id,
                    HpcJob.state == "pending_submit",
                    HpcJob.claim_owner == self.owner_id,
                    HpcJob.claim_token == claim.claim_token,
                    HpcJob.submission_attempted_at.is_(None),
                )
                .execution_options(populate_existing=True)
            )
            task = db.scalar(
                select(Task)
                .where(
                    Task.id == claim.task_id,
                    Task.status == "queued",
                    Task.execution_backend == "hpc",
                )
                .execution_options(populate_existing=True)
            )
            if job is None or task is None:
                raise DmrgBindingError(
                    "hpc_submission_claim_lost"
                )
            validate_task_for_execution(
                db,
                task,
                self._hpc_profile(),
            )
            if task.task_type == "hpc_slurm":
                return None
            if task.task_type != _HPC_DMRG_TASK_TYPE:
                raise DmrgBindingError(
                    "hpc_submission_task_type_invalid"
                )
            approval = db.scalar(
                select(Approval)
                .where(
                    Approval.task_id == task.id,
                    Approval.status == "approved",
                    Approval.requested_by == task.user_id,
                    Approval.reviewed_by == task.user_id,
                )
                .limit(1)
            )
            if approval is None:
                raise DmrgBindingError(
                    "hpc_dmrg_approval_missing"
                )
            artifacts = load_frozen_dmrg_artifacts(db, task.id)
            validate_staged_dmrg_binding(
                db,
                task,
                job,
                artifacts,
                approval=approval,
                settings=self.settings,
            )
            return artifacts

    def _verify_staged_remote_artifacts(
        self,
        claim: _SubmissionClaim,
        artifacts: DmrgArtifacts,
    ) -> None:
        if not self._submit_mode_enabled():
            raise DmrgBindingError(
                "hpc_submission_mode_forbidden"
            )
        if self.remote_file_client is None:
            raise RemoteFileError(
                "hpc_remote_file_client_missing"
            )
        expected = artifacts.artifact_sha256_map()
        for artifact_name, relative_path in _STAGED_DMRG_FILES:
            actual = self.remote_file_client.verify_remote_sha256(
                claim.task_id,
                relative_path,
            )
            if actual != expected[artifact_name]:
                raise RemoteFileError(
                    "remote_sha256_mismatch",
                    artifact_name,
                )

    def _release_submission_review_claim(
        self,
        claim: _SubmissionClaim,
        error_code: str,
    ) -> None:
        now = self._clock()
        with self.session_factory() as db:
            with transaction(db):
                db.execute(
                    update(HpcJob)
                    .where(
                        HpcJob.id == claim.job_id,
                        HpcJob.task_id == claim.task_id,
                        HpcJob.state == "pending_submit",
                        HpcJob.claim_owner == self.owner_id,
                        HpcJob.claim_token == claim.claim_token,
                        HpcJob.submission_attempted_at.is_(None),
                    )
                    .values(
                        claim_owner=None,
                        claim_token=None,
                        lease_expires_at=None,
                        last_error=error_code[:200],
                        last_polled_at=now,
                        updated_at=now,
                    )
                )

    def _fail_submission_preflight(
        self,
        claim: _SubmissionClaim,
        error_code: str,
    ) -> bool:
        now = self._clock()
        task_is_queued = exists(
            select(Task.id).where(
                Task.id == claim.task_id,
                Task.status == "queued",
                Task.execution_backend == "hpc",
            )
        )
        with self.session_factory() as db:
            with transaction(db):
                changed = db.execute(
                    update(HpcJob)
                    .where(
                        HpcJob.id == claim.job_id,
                        HpcJob.task_id == claim.task_id,
                        HpcJob.state == "pending_submit",
                        HpcJob.claim_owner == self.owner_id,
                        HpcJob.claim_token == claim.claim_token,
                        HpcJob.submission_attempted_at.is_(None),
                        task_is_queued,
                    )
                    .values(
                        state="failed",
                        claim_owner=None,
                        claim_token=None,
                        lease_expires_at=None,
                        last_error=error_code[:200],
                        finished_at=now,
                        updated_at=now,
                    )
                )
                if changed.rowcount != 1:
                    return False
                task = db.scalar(
                    select(Task)
                    .where(Task.id == claim.task_id)
                    .execution_options(populate_existing=True)
                )
                if task is None or task.status != "queued":
                    return True
                TaskStateMachine(db).transition(
                    task.id,
                    "failed",
                    "task.failed",
                    content="HPC submission verification failed",
                    error_message=error_code,
                    metadata={
                        "execution_backend": "hpc",
                        "reason_code": error_code,
                    },
                )
                return True

    def _promote_submission_claim(
        self,
        claim: _SubmissionClaim,
    ) -> bool:
        if not self._submit_mode_enabled():
            return False
        now = self._clock()
        lease = now + timedelta(
            seconds=max(
                float(self.settings.hpc_lease_seconds),
                float(self.settings.hpc_command_timeout_seconds)
                + 5.0,
            )
        )
        task_is_queued = exists(
            select(Task.id).where(
                Task.id == claim.task_id,
                Task.status == "queued",
                Task.execution_backend == "hpc",
            )
        )
        with self.session_factory() as db:
            with transaction(db):
                changed = db.execute(
                    update(HpcJob)
                    .where(
                        HpcJob.id == claim.job_id,
                        HpcJob.task_id == claim.task_id,
                        HpcJob.state == "pending_submit",
                        HpcJob.claim_owner == self.owner_id,
                        HpcJob.claim_token == claim.claim_token,
                        HpcJob.lease_expires_at.is_not(None),
                        HpcJob.lease_expires_at > now,
                        HpcJob.submission_attempted_at.is_(None),
                        task_is_queued,
                    )
                    .values(
                        state="submitting",
                        claim_owner=self.owner_id,
                        claim_token=claim.claim_token,
                        lease_expires_at=lease,
                        submission_attempted_at=now,
                        last_error=None,
                        updated_at=now,
                    )
                )
                return changed.rowcount == 1

    def _submit_next(self) -> bool:
        if not self._submit_mode_enabled():
            return False
        claim = self._claim_next_submission()
        if claim is None:
            return False
        try:
            artifacts = self._validate_submission_claim(claim)
            if artifacts is not None:
                self._verify_staged_remote_artifacts(
                    claim,
                    artifacts,
                )
        except PolicyExecutionError as exc:
            self._fail_submission_preflight(claim, exc.code)
            return True
        except DmrgBindingError as exc:
            if exc.code != "hpc_submission_claim_lost":
                self._fail_submission_preflight(claim, exc.code)
            return True
        except RemoteFileError as exc:
            if exc.code in _SUBMISSION_VERIFY_RETRYABLE_ERRORS:
                self._release_submission_review_claim(
                    claim,
                    exc.code,
                )
            else:
                self._fail_submission_preflight(claim, exc.code)
            return True
        except SshTransportError as exc:
            self._release_submission_review_claim(
                claim,
                exc.code,
            )
            return True
        if not self._promote_submission_claim(claim):
            self._release_submission_review_claim(
                claim,
                "submission_review_claim_lost",
            )
            return True
        with self.session_factory() as db:
            cancel_requested = self._cancel_requested(db, claim.task_id)
        if cancel_requested:
            self._cancel_local_submission(claim)
            return True
        try:
            job_id = parse_slurm_job_id(
                self.slurm_client.submit(
                    claim.script_path,
                    job_name=claim.job_name,
                    remote_workdir=claim.remote_workdir,
                    stdout_path=claim.stdout_path,
                    stderr_path=claim.stderr_path,
                )
            )
        except SlurmClientError as exc:
            if exc.code in _EXPLICIT_SUBMISSION_FAILURES:
                self._fail_submission(claim, exc.code)
            else:
                self._mark_submission_unknown(claim, exc.code)
            return True
        except Exception as exc:
            code = (
                exc.code
                if isinstance(exc, SshTransportError)
                else "submission_error"
            )
            self._mark_submission_unknown(claim, str(code))
            return True
        try:
            self._mark_submission_submitted(claim, job_id)
        except IntegrityError:
            self._mark_submission_unknown(
                claim,
                "slurm_job_id_conflict",
            )
        return True

    def _mark_submission_submitted(
        self,
        claim: _SubmissionClaim,
        slurm_job_id: str,
    ) -> None:
        now = self._clock()
        with self.session_factory() as db:
            with transaction(db):
                changed = db.execute(
                    update(HpcJob)
                    .where(
                        HpcJob.id == claim.job_id,
                        HpcJob.task_id == claim.task_id,
                        HpcJob.submission_attempted_at.is_not(None),
                        or_(
                            and_(
                                HpcJob.state == "submitting",
                                HpcJob.claim_token
                                == claim.claim_token,
                            ),
                            HpcJob.state == "submission_unknown",
                        ),
                    )
                    .values(
                        slurm_job_id=slurm_job_id,
                        state="submitted",
                        last_slurm_state="SUBMITTED",
                        submitted_at=now,
                        last_polled_at=now,
                        last_error=None,
                        claim_owner=None,
                        claim_token=None,
                        lease_expires_at=None,
                        updated_at=now,
                    )
                )
                if changed.rowcount != 1:
                    return
                task = db.scalar(
                    select(Task)
                    .where(
                        Task.id == claim.task_id,
                        Task.execution_backend == "hpc",
                    )
                    .execution_options(populate_existing=True)
                )
                if task is not None and task.status == "queued":
                    TaskStateMachine(db).transition(
                        task.id,
                        "running",
                        "task.started",
                        metadata={
                            "execution_backend": "hpc",
                            "job_name": claim.job_name,
                            "slurm_job_id": slurm_job_id,
                        },
                    )
                    task = db.get(Task, task.id)
                    if task is not None:
                        append_event(
                            db,
                            task,
                            "hpc.job_submitted",
                            "Slurm job submitted",
                            {
                                "job_name": claim.job_name,
                                "slurm_job_id": slurm_job_id,
                            },
                        )

    def _mark_submission_unknown(
        self,
        claim: _SubmissionClaim,
        error_code: str,
    ) -> None:
        now = self._clock()
        with self.session_factory() as db:
            with transaction(db):
                changed = db.execute(
                    update(HpcJob)
                    .where(
                        HpcJob.id == claim.job_id,
                        HpcJob.state == "submitting",
                        HpcJob.claim_token == claim.claim_token,
                    )
                    .values(
                        state="submission_unknown",
                        claim_owner=None,
                        claim_token=None,
                        lease_expires_at=None,
                        last_error=error_code[:200],
                        updated_at=now,
                    )
                )
                if changed.rowcount != 1:
                    return
                task = db.get(Task, claim.task_id)
                if task is not None and task.status == "queued":
                    append_event(
                        db,
                        task,
                        "hpc.submission_unknown",
                        "Remote Slurm submission result is unknown",
                        {
                            "job_name": claim.job_name,
                            "reason": error_code[:200],
                        },
                    )

    def _cancel_local_submission(self, claim: _SubmissionClaim) -> None:
        now = self._clock()
        with self.session_factory() as db:
            with transaction(db):
                changed = db.execute(
                    update(HpcJob)
                    .where(
                        HpcJob.id == claim.job_id,
                        HpcJob.state == "submitting",
                        HpcJob.claim_token == claim.claim_token,
                    )
                    .values(
                        state="cancelled",
                        claim_owner=None,
                        claim_token=None,
                        lease_expires_at=None,
                        finished_at=now,
                        updated_at=now,
                    )
                )
                if changed.rowcount != 1:
                    return
                task = db.get(Task, claim.task_id)
                if task is not None and task.status == "queued":
                    TaskStateMachine(db).transition(
                        task.id,
                        "cancelled",
                        "task.cancelled",
                        content="Task cancelled before Slurm submission",
                    )

    def _fail_submission(
        self,
        claim: _SubmissionClaim,
        error_code: str,
    ) -> None:
        now = self._clock()
        with self.session_factory() as db:
            with transaction(db):
                changed = db.execute(
                    update(HpcJob)
                    .where(
                        HpcJob.id == claim.job_id,
                        HpcJob.state == "submitting",
                        HpcJob.claim_token == claim.claim_token,
                    )
                    .values(
                        state="failed",
                        claim_owner=None,
                        claim_token=None,
                        lease_expires_at=None,
                        last_error=error_code[:200],
                        finished_at=now,
                        updated_at=now,
                    )
                )
                if changed.rowcount != 1:
                    return
                task = db.get(Task, claim.task_id)
                if task is not None and task.status == "queued":
                    TaskStateMachine(db).transition(
                        task.id,
                        "failed",
                        "task.failed",
                        content="HPC submission was rejected",
                        error_message=error_code,
                    )

    def _reconcile_unknown_submissions(self) -> bool:
        if not self._submit_mode_enabled():
            return False
        with self.session_factory() as db:
            unknown = list(
                db.scalars(
                    select(HpcJob)
                    .join(Task, Task.id == HpcJob.task_id)
                    .where(
                        HpcJob.state == "submission_unknown",
                        Task.status == "queued",
                        Task.execution_backend == "hpc",
                    )
                )
            )
            refs = [
                _UnknownSubmission(
                    job_id=job.id,
                    task_id=job.task_id,
                    job_name=job.job_name,
                    remote_workdir=job.remote_workdir,
                    script_path=job.script_path,
                    stdout_path=job.stdout_path,
                    stderr_path=job.stderr_path,
                    submission_attempted_at=(
                        job.submission_attempted_at
                    ),
                )
                for job in unknown
            ]
        if not refs:
            return False
        active_refs = []
        for ref in refs:
            if ref.submission_attempted_at is None:
                self._record_unknown_submission_error(
                    ref.job_id,
                    "submission_attempt_unavailable",
                )
            else:
                active_refs.append(ref)
        if not active_refs:
            return False
        try:
            jobs = self.slurm_client.squeue()
        except (SlurmClientError, SshTransportError) as exc:
            code = getattr(exc, "code", "squeue_unavailable")
            for ref in active_refs:
                self._record_unknown_submission_error(
                    ref.job_id,
                    str(code),
                )
            return False
        by_name: dict[str, list] = {}
        for job in jobs:
            by_name.setdefault(job.name, []).append(job)
        did_work = False
        for ref in active_refs:
            matches = by_name.get(ref.job_name, [])
            verified = []
            for candidate in matches:
                try:
                    details = self.slurm_client.inspect_job(
                        candidate.job_id
                    )
                except (SlurmClientError, SshTransportError):
                    continue
                if (
                    details.job_id == candidate.job_id
                    and details.job_name == ref.job_name
                    and details.work_dir == ref.remote_workdir
                    and details.command == ref.script_path
                    and details.stdout_path == ref.stdout_path
                    and details.stderr_path == ref.stderr_path
                    and details.partition == SUSTECH_PARTITION
                    and self._submission_time_within_window(
                        details.submit_time,
                        ref.submission_attempted_at,
                    )
                ):
                    verified.append((candidate, details))
            if len(verified) == 1:
                candidate, details = verified[0]
                try:
                    did_work |= self._attach_recovered_job(
                        ref.job_id,
                        ref.task_id,
                        candidate.job_id,
                        details.raw_state or candidate.raw_state,
                    )
                except IntegrityError:
                    self._record_unknown_submission_error(
                        ref.job_id,
                        "slurm_job_id_conflict",
                    )
            elif len(verified) > 1:
                self._record_unknown_submission_error(
                    ref.job_id,
                    "ambiguous_submission",
                )
            else:
                did_work |= self._recover_unknown_from_sacct(
                    ref,
                )
        return did_work

    def _submission_time_within_window(
        self,
        submit_time: datetime | None,
        submission_attempted_at: datetime | None,
    ) -> bool:
        if submit_time is None or submission_attempted_at is None:
            return False
        lower = (
            submission_attempted_at - _SUBMISSION_RECOVERY_SKEW
        )
        command_window = timedelta(
            seconds=max(
                float(self.settings.hpc_command_timeout_seconds),
                1.0,
            )
        )
        upper = (
            submission_attempted_at
            + command_window
            + _SUBMISSION_RECOVERY_SKEW
        )
        return lower <= submit_time <= upper

    def _recover_unknown_from_sacct(
        self,
        ref: _UnknownSubmission,
    ) -> bool:
        if not self._submit_mode_enabled():
            return False
        if ref.submission_attempted_at is None:
            self._record_unknown_submission_error(
                ref.job_id,
                "submission_attempt_unavailable",
            )
            return False
        try:
            rows = self.slurm_client.sacct_by_name(
                ref.job_name,
                lookback_days=_SUBMISSION_RECOVERY_LOOKBACK_DAYS,
            )
        except (SlurmClientError, SshTransportError) as exc:
            code = getattr(exc, "code", "slurm_sacct_unavailable")
            self._record_unknown_submission_error(
                ref.job_id,
                str(code),
            )
            return False
        base_rows = [row for row in rows if not row.is_step]
        if not base_rows:
            self._record_unknown_submission_error(
                ref.job_id,
                "submission_unconfirmed",
            )
            return False

        matching: dict[str, SlurmAccounting] = {}
        missing_identity = False
        outside_window = False
        for row in base_rows:
            if row.job_name != ref.job_name:
                continue
            if (
                not row.work_dir
                or not row.partition
                or row.submit_time is None
            ):
                missing_identity = True
                continue
            if (
                row.work_dir != ref.remote_workdir
                or row.partition != SUSTECH_PARTITION
            ):
                continue
            if not self._submission_time_within_window(
                row.submit_time,
                ref.submission_attempted_at,
            ):
                outside_window = True
                continue
            try:
                job_id = parse_slurm_job_id(row.job_id)
            except SlurmClientError:
                missing_identity = True
                continue
            matching[job_id] = row

        if len(matching) > 1:
            self._record_unknown_submission_error(
                ref.job_id,
                "ambiguous_submission",
            )
            return False
        if missing_identity:
            self._record_unknown_submission_error(
                ref.job_id,
                "sacct_identity_incomplete",
            )
            return False
        if not matching:
            self._record_unknown_submission_error(
                ref.job_id,
                (
                    "submission_outside_window"
                    if outside_window
                    else "submission_unconfirmed"
                ),
            )
            return False

        job_id, row = next(iter(matching.items()))
        try:
            return self._attach_recovered_job(
                ref.job_id,
                ref.task_id,
                job_id,
                row.raw_state,
            )
        except IntegrityError:
            self._record_unknown_submission_error(
                ref.job_id,
                "slurm_job_id_conflict",
            )
            return False

    def _record_unknown_submission_error(
        self,
        job_id: UUID,
        error_code: str,
    ) -> None:
        now = self._clock()
        with self.session_factory() as db:
            with transaction(db):
                db.execute(
                    update(HpcJob)
                    .where(
                        HpcJob.id == job_id,
                        HpcJob.state == "submission_unknown",
                    )
                    .values(
                        last_error=error_code[:200],
                        last_polled_at=now,
                        updated_at=now,
                    )
                )

    def _attach_recovered_job(
        self,
        job_id: UUID,
        task_id: UUID,
        slurm_job_id: str,
        raw_state: str,
    ) -> bool:
        now = self._clock()
        with self.session_factory() as db:
            with transaction(db):
                task = db.scalar(
                    select(Task)
                    .where(
                        Task.id == task_id,
                        Task.execution_backend == "hpc",
                    )
                    .execution_options(populate_existing=True)
                )
                if task is None:
                    return False
                changed = db.execute(
                    update(HpcJob)
                    .where(
                        HpcJob.id == job_id,
                        HpcJob.task_id == task_id,
                        HpcJob.state == "submission_unknown",
                    )
                    .values(
                        slurm_job_id=slurm_job_id,
                        state="submitted",
                        last_slurm_state=raw_state,
                        submitted_at=now,
                        last_polled_at=now,
                        last_error=None,
                        claim_owner=None,
                        claim_token=None,
                        lease_expires_at=None,
                        updated_at=now,
                    )
                )
                if changed.rowcount != 1:
                    return False
                if task is not None and task.status == "queued":
                    job = db.get(HpcJob, job_id)
                    if job is None:
                        return False
                    TaskStateMachine(db).transition(
                        task.id,
                        "running",
                        "task.started",
                        metadata={
                            "execution_backend": "hpc",
                            "job_name": job.job_name,
                            "slurm_job_id": slurm_job_id,
                            "recovered_submission": True,
                        },
                    )
                    task = db.get(Task, task_id)
                    if task is not None:
                        append_event(
                            db,
                            task,
                            "hpc.job_recovered",
                            "Recovered submitted Slurm job",
                            {
                                "job_name": job.job_name,
                                "slurm_job_id": slurm_job_id,
                            },
                        )
                return True

    def _poll_active_jobs(self) -> bool:
        if not self._submit_mode_enabled():
            return False
        with self.session_factory() as db:
            jobs = list(
                db.scalars(
                    select(HpcJob)
                    .join(Task, Task.id == HpcJob.task_id)
                    .where(
                        HpcJob.state.in_(_POLL_JOB_STATES),
                        HpcJob.slurm_job_id.is_not(None),
                        Task.execution_backend == "hpc",
                    )
                )
            )
            refs = [
                _PollJob(
                    job_id=job.id,
                    task_id=job.task_id,
                    job_name=job.job_name,
                    slurm_job_id=job.slurm_job_id or "",
                    state=job.state,
                )
                for job in jobs
            ]
        did_work = False
        for ref in refs:
            did_work |= self._poll_one(ref)
        return did_work

    def _poll_one(self, ref: _PollJob) -> bool:
        if not self._submit_mode_enabled():
            return False
        now = self._clock()
        accounting = None
        try:
            queue = self.slurm_client.squeue_job(ref.slurm_job_id)
            if queue is not None and queue.state in {
                "PENDING",
                "RUNNING",
            }:
                remote_state = queue.state
                raw_state = queue.raw_state
            else:
                if queue is None:
                    remote_state = "UNKNOWN"
                    raw_state = "UNKNOWN"
                else:
                    remote_state = queue.state
                    raw_state = queue.raw_state
                if queue is None or remote_state in {
                    "COMPLETED",
                    "CANCELLED",
                    "TIMED_OUT",
                    "FAILED",
                }:
                    accounting_rows = self.slurm_client.sacct(
                        ref.slurm_job_id
                    )
                    accounting = next(
                        (
                            row
                            for row in accounting_rows
                            if row.job_id == ref.slurm_job_id
                            and not row.is_step
                        ),
                        None,
                    )
                    if accounting is not None:
                        remote_state = accounting.state
                        raw_state = accounting.raw_state
                if queue is None and accounting is None:
                    self._record_poll_error(
                        ref,
                        "slurm_job_not_found",
                    )
                    return False
        except (SlurmClientError, SshTransportError) as exc:
            self._record_poll_error(
                ref,
                str(getattr(exc, "code", "slurm_poll_failed")),
            )
            return False

        with self.session_factory() as db:
            cancel_requested = self._cancel_requested(db, ref.task_id)

        if remote_state in {"PENDING", "RUNNING"}:
            job_state = "pending" if remote_state == "PENDING" else "running"
            with self.session_factory() as db:
                with transaction(db):
                    changed = db.execute(
                        update(HpcJob)
                        .where(
                            HpcJob.id == ref.job_id,
                            HpcJob.task_id == ref.task_id,
                            HpcJob.slurm_job_id == ref.slurm_job_id,
                            HpcJob.state.in_(_POLL_JOB_STATES),
                        )
                        .values(
                            state=job_state,
                            last_slurm_state=raw_state,
                            last_polled_at=now,
                            last_error=None,
                            updated_at=now,
                        )
                    )
            if cancel_requested and changed.rowcount == 1:
                self._maybe_scancel(ref)
            return changed.rowcount == 1

        if remote_state == "UNKNOWN":
            self._record_poll_error(ref, "slurm_state_unknown")
            return False

        if remote_state == "COMPLETED":
            if accounting is None or accounting.exit_status is None:
                self._record_poll_error(ref, "exit_code_unavailable")
                return False
            exit_status = accounting.exit_status
            signal = accounting.signal
            if exit_status == 0 and signal in {None, 0}:
                target_task_status = "succeeded"
                event_type = "task.succeeded"
                job_state = "succeeded"
                summary = (
                    f"HPC Slurm job {ref.slurm_job_id} "
                    "completed successfully."
                )
            else:
                target_task_status = "failed"
                event_type = "task.failed"
                job_state = "failed"
                if signal not in {None, 0}:
                    summary = (
                        f"HPC Slurm job {ref.slurm_job_id} "
                        f"failed with signal {signal}."
                    )
                else:
                    summary = (
                        f"HPC Slurm job {ref.slurm_job_id} "
                        f"failed with exit code {exit_status}."
                    )
        elif remote_state == "CANCELLED":
            target_task_status = "cancelled"
            event_type = "task.cancelled"
            job_state = "cancelled"
            summary = f"HPC Slurm job {ref.slurm_job_id} was cancelled."
        elif remote_state == "TIMED_OUT":
            target_task_status = "timed_out"
            event_type = "task.timed_out"
            job_state = "timed_out"
            summary = f"HPC Slurm job {ref.slurm_job_id} timed out."
        elif remote_state == "FAILED":
            target_task_status = "failed"
            event_type = "task.failed"
            job_state = "failed"
            summary = f"HPC Slurm job {ref.slurm_job_id} failed."
        else:
            self._record_poll_error(ref, "slurm_state_unknown")
            return False

        exit_code = accounting.exit_status if accounting is not None else None
        if (
            accounting is not None
            and accounting.signal not in {None, 0}
        ):
            exit_code = 128 + int(accounting.signal)
        return self._finalize_job(
            ref,
            job_state=job_state,
            task_status=target_task_status,
            event_type=event_type,
            raw_state=raw_state,
            exit_code=exit_code,
            summary=summary,
        )

    def _finalize_job(
        self,
        ref: _PollJob,
        *,
        job_state: str,
        task_status: str,
        event_type: str,
        raw_state: str,
        exit_code: int | None,
        summary: str,
    ) -> bool:
        now = self._clock()
        with self.session_factory() as db:
            with transaction(db):
                changed = db.execute(
                    update(HpcJob)
                    .where(
                        HpcJob.id == ref.job_id,
                        HpcJob.task_id == ref.task_id,
                        HpcJob.slurm_job_id == ref.slurm_job_id,
                        HpcJob.state.in_(_POLL_JOB_STATES),
                    )
                    .values(
                        state=job_state,
                        last_slurm_state=raw_state,
                        exit_code=exit_code,
                        last_polled_at=now,
                        finished_at=now,
                        last_error=None,
                        claim_owner=None,
                        claim_token=None,
                        lease_expires_at=None,
                        updated_at=now,
                    )
                )
                if changed.rowcount != 1:
                    return False
                task = db.scalar(
                    select(Task)
                    .where(Task.id == ref.task_id)
                    .execution_options(populate_existing=True)
                )
                if task is None or task.status != "running":
                    return True
                if task_status == "succeeded":
                    task.final_answer = summary
                    task.final_answer_truncated = False
                    db.flush()
                TaskStateMachine(db).transition(
                    task.id,
                    task_status,
                    event_type,
                    content=summary,
                    exit_code=exit_code,
                    result_summary=summary,
                    error_message=(
                        summary
                        if task_status in {"failed", "timed_out"}
                        else None
                    ),
                    metadata={
                        "execution_backend": "hpc",
                        "job_name": ref.job_name,
                        "slurm_job_id": ref.slurm_job_id,
                        "slurm_state": raw_state,
                    },
                )
        return True

    def _maybe_scancel(self, ref: _PollJob) -> bool:
        if not self._submit_mode_enabled():
            return False
        claim_token = self._claim_scancel(ref)
        if claim_token is None:
            return False
        try:
            self.slurm_client.cancel(ref.slurm_job_id)
        except (SlurmClientError, SshTransportError) as exc:
            code = getattr(exc, "code", None) or "slurm_cancel_failed"
            self._release_scancel_claim(
                ref,
                claim_token,
                str(code),
            )
            return False
        return self._complete_scancel_claim(ref, claim_token)

    def _claim_scancel(self, ref: _PollJob) -> UUID | None:
        if not self._submit_mode_enabled():
            return None
        now = self._clock()
        token = uuid4()
        lease_seconds = max(
            self.settings.hpc_lease_seconds,
            self.settings.hpc_command_timeout_seconds + 5.0,
        )
        lease = now + timedelta(seconds=lease_seconds)
        with self.session_factory() as db:
            with transaction(db):
                db.execute(
                    update(HpcJob)
                    .where(HpcJob.id == ref.job_id)
                    .values(updated_at=HpcJob.updated_at)
                    .execution_options(synchronize_session=False)
                )
                job = db.scalar(
                    select(HpcJob)
                    .where(
                        HpcJob.id == ref.job_id,
                        HpcJob.task_id == ref.task_id,
                        HpcJob.slurm_job_id == ref.slurm_job_id,
                        HpcJob.state.in_(_POLL_JOB_STATES),
                    )
                    .execution_options(populate_existing=True)
                )
                if job is None:
                    return None
                task = db.scalar(
                    select(Task).where(
                        Task.id == ref.task_id,
                        Task.execution_backend == "hpc",
                    )
                )
                if task is None:
                    return None
                already_requested = db.scalar(
                    select(TaskEvent.id)
                    .where(
                        TaskEvent.task_id == ref.task_id,
                        TaskEvent.event_type
                        == "hpc.scancel_requested",
                    )
                    .limit(1)
                )
                if already_requested is not None:
                    return None
                if (
                    job.claim_owner is not None
                    and job.lease_expires_at is not None
                    and job.lease_expires_at > now
                ):
                    return None
                changed = db.execute(
                    update(HpcJob)
                    .where(
                        HpcJob.id == ref.job_id,
                        HpcJob.task_id == ref.task_id,
                        HpcJob.slurm_job_id == ref.slurm_job_id,
                        HpcJob.state.in_(_POLL_JOB_STATES),
                        or_(
                            HpcJob.claim_owner.is_(None),
                            HpcJob.lease_expires_at <= now,
                        ),
                    )
                    .values(
                        claim_owner=self.owner_id,
                        claim_token=token,
                        lease_expires_at=lease,
                        updated_at=now,
                    )
                )
                return token if changed.rowcount == 1 else None

    def _release_scancel_claim(
        self,
        ref: _PollJob,
        claim_token: UUID,
        error_code: str,
    ) -> None:
        now = self._clock()
        with self.session_factory() as db:
            with transaction(db):
                db.execute(
                    update(HpcJob)
                    .where(
                        HpcJob.id == ref.job_id,
                        HpcJob.task_id == ref.task_id,
                        HpcJob.slurm_job_id == ref.slurm_job_id,
                        HpcJob.claim_token == claim_token,
                    )
                    .values(
                        claim_owner=None,
                        claim_token=None,
                        lease_expires_at=None,
                        last_error=error_code[:200],
                        last_polled_at=now,
                        updated_at=now,
                    )
                )

    def _complete_scancel_claim(
        self,
        ref: _PollJob,
        claim_token: UUID,
    ) -> bool:
        now = self._clock()
        with self.session_factory() as db:
            with transaction(db):
                changed = db.execute(
                    update(HpcJob)
                    .where(
                        HpcJob.id == ref.job_id,
                        HpcJob.task_id == ref.task_id,
                        HpcJob.slurm_job_id == ref.slurm_job_id,
                        HpcJob.claim_token == claim_token,
                        HpcJob.state.in_(_POLL_JOB_STATES),
                    )
                    .values(
                        claim_owner=None,
                        claim_token=None,
                        lease_expires_at=None,
                        last_error=None,
                        last_polled_at=now,
                        updated_at=now,
                    )
                )
                if changed.rowcount != 1:
                    return False
                task = db.scalar(
                    select(Task).where(
                        Task.id == ref.task_id,
                        Task.execution_backend == "hpc",
                    )
                )
                if task is None:
                    raise RuntimeError(
                        "HPC task disappeared during cancellation"
                    )
                append_event(
                    db,
                    task,
                    "hpc.scancel_requested",
                    "Remote Slurm cancellation requested",
                    {"slurm_job_id": ref.slurm_job_id},
                )
        return True

    def _record_poll_error(self, ref: _PollJob, error_code: str) -> None:
        now = self._clock()
        with self.session_factory() as db:
            with transaction(db):
                db.execute(
                    update(HpcJob)
                    .where(
                        HpcJob.id == ref.job_id,
                        HpcJob.state.in_(_POLL_JOB_STATES),
                    )
                    .values(
                        last_error=error_code[:200],
                        last_polled_at=now,
                        updated_at=now,
                    )
                )


def socket_hostname() -> str:
    import socket

    return socket.gethostname()
