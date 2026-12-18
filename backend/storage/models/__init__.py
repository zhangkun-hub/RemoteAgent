"""Import every ORM model so Alembic sees complete metadata."""

from backend.storage.models.approval import Approval
from backend.storage.models.agent_session import AgentSession
from backend.storage.models.auth_event import AuthEvent
from backend.storage.models.auth_session import AuthSession
from backend.storage.models.project import Project
from backend.storage.models.session import SessionRecord
from backend.storage.models.task import Task
from backend.storage.models.task_event import TaskEvent
from backend.storage.models.user import User
from backend.storage.models.user_identity import UserIdentity
from backend.storage.models.worker import Worker
from backend.storage.models.base import Base

__all__ = ["Approval", "AgentSession", "AuthEvent", "AuthSession", "Base", "Project", "SessionRecord", "Task", "TaskEvent", "User", "UserIdentity", "Worker"]
