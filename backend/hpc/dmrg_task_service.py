"""Trusted DMRG Task creation and frozen artifact binding helpers."""

from __future__ import annotations

from uuid import NAMESPACE_URL, UUID, uuid5

from sqlalchemy import select
from sqlalchemy.orm import Session

from backend.hpc.dmrg_spec import (
    DmrgArtifacts,
    DmrgBinaryConfig,
    DmrgConfigurationError,
    DmrgRunSpec,
    render_dmrg_artifacts,
)
from backend.hpc.hpc_task_service import HpcTaskService
from backend.hpc.remote_files import LogStreamName, LogTail
from backend.hpc.ssh_transport import SshTransportError
from backend.services.conversation_message_service import (
    CLIENT_MESSAGE_ID_LIMIT,
    ConversationMessageService,
    ConversationTurnResult,
)
from backend.services.errors import DomainError
from backend.settings import Settings, get_settings
from backend.storage.models import (
    Approval,
    HpcJob,
    HpcJobSpec,
    Task,
    TaskEvent,
    User,
)


DMRG_TASK_NAMESPACE = UUID(
    "6f0e2f0c-2b4f-4b43-9a8a-8f7dc0b6a101"
)
FROZEN_ARTIFACTS_EVENT = "hpc.dmrg_artifacts_frozen"
STAGED_FILES_EVENT = "hpc.files_staged"


class DmrgBindingError(RuntimeError):
    """Frozen DMRG artifacts do not match the current persisted task."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


def load_frozen_dmrg_artifacts(
    db: Session,
    task_id: UUID,
) -> DmrgArtifacts:
    events = list(
        db.scalars(
            select(TaskEvent)
            .where(
                TaskEvent.task_id == task_id,
                TaskEvent.event_type == FROZEN_ARTIFACTS_EVENT,
            )
            .order_by(TaskEvent.sequence)
        )
    )
    if len(events) != 1:
        raise DmrgBindingError("hpc_dmrg_artifacts_missing")
    metadata = events[0].metadata_json
    try:
        return DmrgArtifacts.from_frozen_metadata(metadata)
    except DmrgConfigurationError as exc:
        raise DmrgBindingError(
            "hpc_dmrg_artifacts_invalid"
        ) from exc


def validate_frozen_dmrg_binding(
    task: Task,
    hpc_job: HpcJob,
    artifacts: DmrgArtifacts,
    *,
    approval: Approval | None = None,
    settings: Settings | None = None,
) -> None:
    if (
        task.execution_backend != "hpc"
        or task.task_type != "hpc_dmrg"
        or task.id != artifacts.paths.task_id
    ):
        raise DmrgBindingError("hpc_dmrg_task_mismatch")
    paths = artifacts.paths
    if (
        hpc_job.task_id != task.id
        or hpc_job.job_name != paths.job_name
        or hpc_job.remote_workdir != paths.workdir
        or hpc_job.script_path != paths.script_path
        or hpc_job.stdout_path != paths.stdout_path
        or hpc_job.stderr_path != paths.stderr_path
    ):
        raise DmrgBindingError("hpc_dmrg_job_mismatch")
    if approval is not None:
        if (
            approval.task_id != task.id
            or not isinstance(approval.request_details, dict)
            or approval.request_details.get("hpc")
            != artifacts.approval_context()
        ):
            raise DmrgBindingError("hpc_dmrg_approval_mismatch")
    if settings is not None:
        try:
            current_binary = DmrgBinaryConfig.from_settings(settings)
        except DmrgConfigurationError as exc:
            raise DmrgBindingError(
                "hpc_dmrg_configuration_changed"
            ) from exc
        current_root = (
            (settings.hpc_remote_root or "").strip().rstrip("/")
        )
        if (
            current_binary != artifacts.binary
            or current_root != artifacts.approval_context()["remote_root"]
        ):
            raise DmrgBindingError(
                "hpc_dmrg_configuration_changed"
            )


def validate_staged_dmrg_binding(
    db: Session,
    task: Task,
    hpc_job: HpcJob,
    artifacts: DmrgArtifacts,
    *,
    approval: Approval,
    settings: Settings,
) -> None:
    """Revalidate the persisted staging proof before a real submission."""
    validate_frozen_dmrg_binding(
        task,
        hpc_job,
        artifacts,
        approval=approval,
        settings=settings,
    )
    events = list(
        db.scalars(
            select(TaskEvent)
            .where(
                TaskEvent.task_id == task.id,
                TaskEvent.event_type == STAGED_FILES_EVENT,
            )
            .order_by(TaskEvent.sequence)
        )
    )
    if len(events) != 1:
        raise DmrgBindingError("hpc_files_staged_missing")
    metadata = events[0].metadata_json
    expected = artifacts.artifact_sha256_map()
    if (
        not isinstance(metadata, dict)
        or metadata.get("job_name") != hpc_job.job_name
        or metadata.get("artifact_sha256") != expected
        or metadata.get("params_sha256") != expected["params.json"]
        or metadata.get("spec_sha256") != expected["spec.json"]
        or metadata.get("sbatch_sha256") != expected["run.sbatch"]
    ):
        raise DmrgBindingError("hpc_files_staged_mismatch")


class DmrgTaskService:
    """Trusted DMRG entry; performs no remote write during creation."""

    def __init__(
        self,
        db: Session,
        *,
        settings: Settings | None = None,
        conversation_message_service: ConversationMessageService | None = None,
        remote_file_client=None,
    ) -> None:
        self.db = db
        self.settings = settings or get_settings()
        self.conversation_message_service = (
            conversation_message_service
            or ConversationMessageService(db, settings=self.settings)
        )
        self.remote_file_client = remote_file_client

    def create_for_conversation(
        self,
        user: User,
        conversation_id: UUID,
        *,
        spec: DmrgRunSpec,
        content: str,
        client_message_id: str,
        source_inbound_message_id: UUID | None = None,
    ) -> ConversationTurnResult:
        if not isinstance(spec, DmrgRunSpec):
            raise DomainError(422, "Invalid DMRG run specification")
        if (
            not isinstance(client_message_id, str)
            or not client_message_id.strip()
            or len(client_message_id) > CLIENT_MESSAGE_ID_LIMIT
        ):
            raise DomainError(422, "Invalid client_message_id")
        normalized_client_id = client_message_id.strip()
        remote_root = (
            (self.settings.hpc_remote_root or "").strip() or None
        )
        if remote_root is None:
            raise DomainError(503, "HPC remote root is not configured")
        try:
            binary = DmrgBinaryConfig.from_settings(self.settings)
        except DmrgConfigurationError as exc:
            raise DomainError(
                503,
                "HPC DMRG binary is not configured",
            ) from exc

        task_id = uuid5(
            DMRG_TASK_NAMESPACE,
            f"remoteagent:hpc:dmrg:{conversation_id}:"
            f"{normalized_client_id}",
        )
        try:
            artifacts = render_dmrg_artifacts(
                spec,
                binary=binary,
                remote_root=remote_root,
                task_id=task_id,
            )
        except SshTransportError as exc:
            raise DomainError(
                422,
                "HPC DMRG remote path is invalid",
            ) from exc
        except DmrgConfigurationError as exc:
            raise DomainError(
                503,
                "HPC DMRG configuration is invalid",
            ) from exc

        paths = artifacts.paths
        job_spec = HpcJobSpec(
            remote_workdir=paths.workdir,
            script_path=paths.script_path,
            stdout_path=paths.stdout_path,
            stderr_path=paths.stderr_path,
        )
        return HpcTaskService(
            self.db,
            settings=self.settings,
            conversation_message_service=(
                self.conversation_message_service
            ),
        ).create_for_conversation(
            user,
            conversation_id,
            content=content,
            client_message_id=normalized_client_id,
            hpc_job_spec=job_spec,
            source_inbound_message_id=source_inbound_message_id,
            task_type="hpc_dmrg",
            task_id=task_id,
            hpc_approval_context=artifacts.approval_context(),
            hpc_artifact_event=artifacts.frozen_metadata(),
        )

    def build_artifact_manifest(
        self,
        user: User,
        task_id: UUID,
    ):
        self._owned_dmrg_task(user, task_id)
        if self.remote_file_client is None:
            raise DomainError(503, "Remote file client is unavailable")
        return self.remote_file_client.build_artifact_manifest(
            task_id
        )

    def download_artifact(
        self,
        user: User,
        task_id: UUID,
        artifact_id: str,
        *,
        download_id: UUID | None = None,
    ):
        self._owned_dmrg_task(user, task_id)
        if self.remote_file_client is None:
            raise DomainError(503, "Remote file client is unavailable")
        return self.remote_file_client.download_artifact(
            task_id,
            artifact_id,
            download_id=download_id,
        )

    def read_log_tail(
        self,
        user: User,
        task_id: UUID,
        stream: LogStreamName,
        *,
        max_bytes: int = 65_536,
    ) -> LogTail:
        self._owned_dmrg_task(user, task_id)
        if self.remote_file_client is None:
            raise DomainError(503, "Remote file client is unavailable")
        return self.remote_file_client.read_log_tail(
            task_id,
            stream,
            max_bytes=max_bytes,
        )

    def _owned_dmrg_task(self, user: User, task_id: UUID) -> Task:
        task = self.db.scalar(
            select(Task).where(
                Task.id == task_id,
                Task.user_id == user.id,
                Task.execution_backend == "hpc",
                Task.task_type == "hpc_dmrg",
            )
        )
        if task is None:
            raise DomainError(404, "Task not found")
        return task
