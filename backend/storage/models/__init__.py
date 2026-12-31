"""Import every ORM model so Alembic sees complete metadata."""

from backend.storage.models.approval import Approval
from backend.storage.models.agent_session import AgentSession
from backend.storage.models.auth_event import AuthEvent
from backend.storage.models.auth_session import AuthSession
from backend.storage.models.channel_callback_inbox_message import (
    ChannelCallbackInboxMessage,
)
from backend.storage.models.channel_connector import ChannelConnector
from backend.storage.models.channel_identity import ChannelIdentity
from backend.storage.models.channel_inbound_message import ChannelInboundMessage
from backend.storage.models.channel_outbox_message import ChannelOutboxMessage
from backend.storage.models.channel_task_link import ChannelTaskLink
from backend.storage.models.conversation import Conversation
from backend.storage.models.conversation_channel_binding import (
    ConversationChannelBinding,
)
from backend.storage.models.conversation_message import ConversationMessage
from backend.storage.models.hpc_job import HPC_JOB_STATES, HpcJob, HpcJobSpec
from backend.storage.models.project import Project
from backend.storage.models.project_file_operation import (
    ProjectFileOperation,
    ProjectFileOperationJournal,
    ProjectFileOperationRun,
    ProjectFileOperationSet,
)
from backend.storage.models.runtime_write_gate import RuntimeWriteGate
from backend.storage.models.session import SessionRecord
from backend.storage.models.task import Task
from backend.storage.models.task_event import TaskEvent
from backend.storage.models.user import User
from backend.storage.models.user_identity import UserIdentity
from backend.storage.models.worker import Worker
from backend.storage.models.base import Base

__all__ = [
    "Approval",
    "AgentSession",
    "AuthEvent",
    "AuthSession",
    "Base",
    "ChannelCallbackInboxMessage",
    "ChannelConnector",
    "ChannelIdentity",
    "ChannelInboundMessage",
    "ChannelOutboxMessage",
    "ChannelTaskLink",
    "Conversation",
    "ConversationChannelBinding",
    "ConversationMessage",
    "HPC_JOB_STATES",
    "HpcJob",
    "HpcJobSpec",
    "Project",
    "ProjectFileOperation",
    "ProjectFileOperationJournal",
    "ProjectFileOperationRun",
    "ProjectFileOperationSet",
    "RuntimeWriteGate",
    "SessionRecord",
    "Task",
    "TaskEvent",
    "User",
    "UserIdentity",
    "Worker",
]
