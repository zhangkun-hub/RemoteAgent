"""Trusted entry point for creating HPC Tasks in a Conversation."""

from __future__ import annotations

from uuid import UUID

from sqlalchemy.orm import Session

from backend.hpc.ssh_transport import SshTransportError, validate_remote_path
from backend.services.conversation_message_service import (
    ConversationMessageService,
    ConversationTurnResult,
)
from backend.services.errors import DomainError
from backend.settings import Settings, get_settings
from backend.storage.models import HpcJobSpec, User


class HpcTaskService:
    """Validate HPC remote paths and create Task/Approval/HpcJob atomically."""

    def __init__(
        self,
        db: Session,
        *,
        settings: Settings | None = None,
        conversation_message_service: ConversationMessageService | None = None,
    ) -> None:
        self.db = db
        self.settings = settings or get_settings()
        self.conversation_message_service = (
            conversation_message_service
            or ConversationMessageService(db, settings=self.settings)
        )

    def create_for_conversation(
        self,
        user: User,
        conversation_id: UUID,
        *,
        content: str,
        client_message_id: str,
        hpc_job_spec: HpcJobSpec,
        source_inbound_message_id: UUID | None = None,
        task_type: str = "hpc_slurm",
        task_id: UUID | None = None,
        hpc_approval_context: dict[str, object] | None = None,
        hpc_artifact_event: dict[str, object] | None = None,
    ) -> ConversationTurnResult:
        if not isinstance(hpc_job_spec, HpcJobSpec):
            raise DomainError(422, "HPC job specification is required")
        root = (self.settings.hpc_remote_root or "").strip() or None
        if root is None:
            raise DomainError(503, "HPC remote root is not configured")
        try:
            normalized = HpcJobSpec(
                remote_workdir=validate_remote_path(
                    hpc_job_spec.remote_workdir,
                    root,
                ),
                script_path=validate_remote_path(
                    hpc_job_spec.script_path,
                    root,
                ),
                stdout_path=validate_remote_path(
                    hpc_job_spec.stdout_path,
                    root,
                ),
                stderr_path=validate_remote_path(
                    hpc_job_spec.stderr_path,
                    root,
                ),
            )
        except SshTransportError as exc:
            if exc.code in {
                "remote_root_not_configured",
                "remote_root_invalid",
            }:
                raise DomainError(
                    503,
                    "HPC remote root is unavailable",
                ) from exc
            raise DomainError(
                422,
                "HPC remote path is invalid",
            ) from exc

        return self.conversation_message_service.append_user_message(
            user,
            conversation_id,
            content=content,
            client_message_id=client_message_id,
            source_inbound_message_id=source_inbound_message_id,
            execution_backend="hpc",
            hpc_job_spec=normalized,
            hpc_task_type=task_type,
            hpc_task_id=task_id,
            hpc_approval_context=hpc_approval_context,
            hpc_artifact_event=hpc_artifact_event,
        )
