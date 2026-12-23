"""Internal user model."""

from enum import Enum
from typing import TYPE_CHECKING

from sqlalchemy import CheckConstraint, String, UniqueConstraint, text
from sqlalchemy.orm import Mapped, mapped_column, relationship, validates

from backend.storage.models.base import Base, TimestampMixin, UUIDPrimaryKeyMixin

if TYPE_CHECKING:
    from backend.storage.models.auth_session import AuthSession
    from backend.storage.models.approval import Approval
    from backend.storage.models.conversation import Conversation
    from backend.storage.models.project import Project
    from backend.storage.models.session import SessionRecord
    from backend.storage.models.task import Task
    from backend.storage.models.user_identity import UserIdentity


class Role(str, Enum):
    USER = "user"
    ADMIN = "admin"


class User(UUIDPrimaryKeyMixin, TimestampMixin, Base):
    __tablename__ = "users"
    __table_args__ = (
        UniqueConstraint("username", name="uq_users_username"),
        CheckConstraint("role IN ('user', 'admin')", name="ck_users_role_valid"),
    )

    username: Mapped[str] = mapped_column(String(100), nullable=False)
    display_name: Mapped[str] = mapped_column(String(200), nullable=False)
    password_hash: Mapped[str | None] = mapped_column(String(512), nullable=True)
    status: Mapped[str] = mapped_column(String(20), default="active", nullable=False)
    role: Mapped[str] = mapped_column(
        String(20),
        default=Role.USER.value,
        server_default=text("'user'"),
        nullable=False,
    )

    identities: Mapped[list["UserIdentity"]] = relationship(back_populates="user")
    auth_sessions: Mapped[list["AuthSession"]] = relationship(back_populates="user")
    conversations: Mapped[list["Conversation"]] = relationship(back_populates="user")
    projects: Mapped[list["Project"]] = relationship(back_populates="owner")
    sessions: Mapped[list["SessionRecord"]] = relationship(back_populates="user")
    tasks: Mapped[list["Task"]] = relationship(back_populates="user")
    requested_approvals: Mapped[list["Approval"]] = relationship(back_populates="requester", foreign_keys="Approval.requested_by")
    reviewed_approvals: Mapped[list["Approval"]] = relationship(back_populates="reviewer", foreign_keys="Approval.reviewed_by")

    @validates("role")
    def _validate_role(self, _key: str, value: str) -> str:
        try:
            return Role(value).value
        except ValueError as exc:
            raise ValueError(f"Invalid role: {value!r}") from exc
