"""Owner-scoped multi-conversation management for WeCom direct chats."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
import re
from typing import Literal
from uuid import UUID

from sqlalchemy import func, select, update
from sqlalchemy.orm import Session

from backend.services.conversation_channel_binding_service import (
    ConversationChannelBindingService,
)
from backend.services.conversation_service import ConversationService
from backend.services.db import transaction
from backend.services.errors import DomainError
from backend.storage.models import (
    ChannelConnector,
    ChannelIdentity,
    Conversation,
    ConversationChannelBinding,
    User,
)
from backend.storage.models.base import utc_now

ManagementAction = Literal[
    "new",
    "list",
    "switch",
    "current",
    "rename",
    "archive",
    "restore",
    "help",
    "clarify",
]


@dataclass(frozen=True, slots=True, repr=False)
class ConversationManagementIntent:
    action: ManagementAction
    title: str | None = None
    selector: str | None = None
    clarification: str | None = None

    @classmethod
    def from_command(
        cls,
        command: Mapping[str, object],
    ) -> "ConversationManagementIntent | None":
        name = command.get("name")
        if name == "conversation_new":
            return cls(
                action="new",
                title=command.get("title"),  # type: ignore[arg-type]
            )
        if name == "conversation_list":
            return cls(action="list")
        if name == "conversation_switch":
            return cls(
                action="switch",
                selector=command.get("selector"),  # type: ignore[arg-type]
            )
        if name == "conversation_current":
            return cls(action="current")
        if name == "conversation_rename":
            return cls(
                action="rename",
                title=command.get("title"),  # type: ignore[arg-type]
            )
        if name == "conversation_archive":
            return cls(action="archive")
        if name == "conversation_restore":
            return cls(
                action="restore",
                selector=command.get("selector"),  # type: ignore[arg-type]
            )
        if name == "conversation_help":
            return cls(action="help")
        return None


@dataclass(frozen=True, slots=True)
class ConversationManagementResult:
    result_code: str
    message: str
    conversation_id: UUID | None = None


HELP_TEXT = (
    "可用聊天命令：\n"
    "/new [标题]\n"
    "/list\n"
    "/switch [序号或ID]\n"
    "/current\n"
    "/rename [新标题]\n"
    "/archive\n"
    "/restore [序号或ID]\n"
    "/help\n"
    "也可以直接用自然语言创建、切换、查询、重命名、归档或恢复聊天。\n"
    "任务与审批命令：\n"
    "/tasks\n"
    "/approvals\n"
    "/approve [approval_id]\n"
    "/reject [approval_id]\n"
    "/status [task_id]"
)

NO_ACTIVE_CONVERSATION_MESSAGE = (
    "当前没有活动聊天，请先新建聊天或恢复已有聊天。"
)

_SELECTOR_STRIP_PREFIXES = (
    "请帮我",
    "帮我",
    "我想",
    "我要",
    "把",
    "将",
    "之前的",
    "刚才的",
    "以前的",
    "已经归档的",
    "归档的",
    "之前的",
    "刚才",
    "之前",
    "那个",
    "这个",
    "名为",
    "叫做",
)
_TITLE_SUFFIXES = ("的聊天", "的对话", "聊天", "对话", "会话")


def _display_title(value: str | None) -> str:
    if not isinstance(value, str) or not value.strip():
        return "未命名聊天"
    title = " ".join(value.split())
    return title[:80] + ("…" if len(title) > 80 else "")


def _normalize_match_text(value: str) -> str:
    normalized = re.sub(r"[^\w\u4e00-\u9fff]+", "", value).lower()
    changed = True
    while changed:
        changed = False
        for prefix in _SELECTOR_STRIP_PREFIXES:
            if normalized.startswith(prefix):
                normalized = normalized[len(prefix) :]
                changed = True
        for suffix in _TITLE_SUFFIXES:
            if normalized.endswith(suffix):
                normalized = normalized[: -len(suffix)]
                changed = True
    return normalized


class ConversationManagementService:
    def __init__(self, db: Session):
        self.db = db

    @staticmethod
    def _normalize_title(title: str | None, *, default: str | None) -> str | None:
        if title is None:
            return default
        if not isinstance(title, str):
            raise DomainError(422, "Conversation title must be a string")
        normalized = " ".join(title.split())
        if not normalized:
            if default is not None:
                return default
            raise DomainError(422, "Conversation title cannot be empty")
        if len(normalized) > 200:
            raise DomainError(422, "Conversation title is too long")
        return normalized

    def _authorize_identity(
        self,
        user: User,
        connector_id: UUID,
        identity_id: UUID,
        *,
        lock: bool,
    ) -> tuple[ChannelConnector, ChannelIdentity]:
        connector = self.db.get(ChannelConnector, connector_id)
        if connector is None or not connector.enabled:
            raise DomainError(403, "Channel connector is unavailable")
        if connector.channel_type != "wecom":
            raise DomainError(409, "Unsupported channel connector type")
        if lock:
            self.db.execute(
                update(ChannelIdentity)
                .where(
                    ChannelIdentity.id == identity_id,
                    ChannelIdentity.connector_id == connector.id,
                    ChannelIdentity.user_id == user.id,
                )
                .values(updated_at=ChannelIdentity.updated_at)
            )
        identity = self.db.scalar(
            select(ChannelIdentity)
            .where(
                ChannelIdentity.id == identity_id,
                ChannelIdentity.connector_id == connector.id,
                ChannelIdentity.user_id == user.id,
            )
            .execution_options(populate_existing=True)
        )
        if (
            identity is None
            or not identity.enabled
            or identity.revoked_at is not None
            or user.status != "active"
        ):
            raise DomainError(403, "Channel identity is unavailable")
        return connector, identity

    def _conversations_for_identity(
        self,
        *,
        user_id: UUID,
        connector_id: UUID,
        identity_id: UUID,
        status: Literal["active", "archived"],
    ) -> list[Conversation]:
        return list(
            self.db.scalars(
                select(Conversation)
                .join(
                    ConversationChannelBinding,
                    ConversationChannelBinding.conversation_id
                    == Conversation.id,
                )
                .where(
                    Conversation.user_id == user_id,
                    Conversation.status == status,
                    ConversationChannelBinding.connector_id
                    == connector_id,
                    ConversationChannelBinding.identity_id == identity_id,
                    ConversationChannelBinding.conversation_type
                    == "direct",
                )
                .distinct()
                .order_by(
                    func.coalesce(
                        Conversation.last_message_at,
                        Conversation.created_at,
                    ).desc(),
                    Conversation.created_at.desc(),
                    Conversation.id.asc(),
                )
            )
        )

    def _active_binding_and_conversation(
        self,
        *,
        user_id: UUID,
        connector_id: UUID,
        identity_id: UUID,
    ) -> tuple[ConversationChannelBinding, Conversation] | None:
        binding = self.db.scalar(
            select(ConversationChannelBinding).where(
                ConversationChannelBinding.connector_id == connector_id,
                ConversationChannelBinding.identity_id == identity_id,
                ConversationChannelBinding.status == "active",
                ConversationChannelBinding.conversation_type == "direct",
            )
        )
        if binding is None:
            return None
        conversation = self.db.scalar(
            select(Conversation).where(
                Conversation.id == binding.conversation_id,
                Conversation.user_id == user_id,
                Conversation.status == "active",
            )
        )
        if conversation is None:
            return None
        return binding, conversation

    @staticmethod
    def _resolve_target(
        candidates: list[Conversation],
        selector: str | None,
        *,
        allow_title: bool,
    ) -> tuple[Conversation | None, str | None]:
        if not isinstance(selector, str) or not selector.strip():
            return None, "请指定要选择的聊天序号、ID 或标题。"
        token = selector.strip()
        try:
            requested_id = UUID(token)
        except ValueError:
            requested_id = None
        if requested_id is not None:
            matches = [
                item for item in candidates if item.id == requested_id
            ]
        elif token.isdigit():
            index = int(token)
            matches = (
                [candidates[index - 1]]
                if 1 <= index <= len(candidates)
                else []
            )
        elif allow_title:
            target = _normalize_match_text(token)
            matches = []
            if len(target) >= 2:
                for item in candidates:
                    candidate = _normalize_match_text(item.title or "")
                    if (
                        candidate == target
                        or target in candidate
                        or candidate in target
                    ):
                        matches.append(item)
        else:
            matches = []
        if not matches:
            return None, "没有找到对应的聊天，请使用 /list 或 /restore 查看可用项。"
        if len(matches) > 1:
            return None, "匹配到多个聊天，请使用序号或完整 ID 明确选择。"
        return matches[0], None

    def _archive_active_bindings(
        self,
        *,
        connector_id: UUID,
        identity_id: UUID,
        except_conversation_id: UUID | None = None,
    ) -> None:
        query = select(ConversationChannelBinding).where(
            ConversationChannelBinding.connector_id == connector_id,
            ConversationChannelBinding.identity_id == identity_id,
            ConversationChannelBinding.status == "active",
            ConversationChannelBinding.conversation_type == "direct",
        )
        if except_conversation_id is not None:
            query = query.where(
                ConversationChannelBinding.conversation_id
                != except_conversation_id
            )
        now = utc_now()
        for binding in self.db.scalars(query):
            binding.status = "archived"
            binding.updated_at = now
        self.db.flush()

    def _activate_binding(
        self,
        *,
        connector_id: UUID,
        identity_id: UUID,
        conversation_id: UUID,
    ) -> ConversationChannelBinding:
        self._archive_active_bindings(
            connector_id=connector_id,
            identity_id=identity_id,
            except_conversation_id=conversation_id,
        )
        existing = self.db.scalar(
            select(ConversationChannelBinding)
            .where(
                ConversationChannelBinding.connector_id == connector_id,
                ConversationChannelBinding.identity_id == identity_id,
                ConversationChannelBinding.conversation_id
                == conversation_id,
                ConversationChannelBinding.conversation_type == "direct",
            )
            .order_by(ConversationChannelBinding.created_at.desc())
            .limit(1)
        )
        if existing is not None:
            existing.status = "active"
            existing.updated_at = utc_now()
            self.db.flush()
            return existing
        binding = ConversationChannelBinding(
            conversation_id=conversation_id,
            connector_id=connector_id,
            identity_id=identity_id,
            external_conversation_id=None,
            conversation_type="direct",
            status="active",
        )
        self.db.add(binding)
        self.db.flush()
        return binding

    def execute(
        self,
        user: User,
        *,
        connector_id: UUID,
        identity_id: UUID,
        intent: ConversationManagementIntent,
    ) -> ConversationManagementResult:
        if intent.action == "help":
            return ConversationManagementResult(
                result_code="conversation_help",
                message=HELP_TEXT,
            )
        if intent.action == "clarify":
            return ConversationManagementResult(
                result_code="conversation_clarification",
                message=(
                    intent.clarification
                    or "无法确定要执行的聊天操作，请说明具体动作和目标聊天。"
                ),
            )
        if intent.action == "new":
            return self._new(
                user,
                connector_id=connector_id,
                identity_id=identity_id,
                title=intent.title,
            )
        if intent.action == "list":
            return self._list(
                user,
                connector_id=connector_id,
                identity_id=identity_id,
            )
        if intent.action == "current":
            return self._current(
                user,
                connector_id=connector_id,
                identity_id=identity_id,
            )
        if intent.action == "switch":
            return self._switch(
                user,
                connector_id=connector_id,
                identity_id=identity_id,
                selector=intent.selector,
            )
        if intent.action == "rename":
            return self._rename(
                user,
                connector_id=connector_id,
                identity_id=identity_id,
                title=intent.title,
            )
        if intent.action == "archive":
            return self._archive(
                user,
                connector_id=connector_id,
                identity_id=identity_id,
            )
        if intent.action == "restore":
            return self._restore(
                user,
                connector_id=connector_id,
                identity_id=identity_id,
                selector=intent.selector,
            )
        return ConversationManagementResult(
            result_code="conversation_clarification",
            message="不支持的聊天操作。",
        )

    def _new(
        self,
        user: User,
        *,
        connector_id: UUID,
        identity_id: UUID,
        title: str | None,
    ) -> ConversationManagementResult:
        with transaction(self.db):
            self._authorize_identity(
                user,
                connector_id,
                identity_id,
                lock=True,
            )
            normalized_title = self._normalize_title(
                title,
                default="新聊天",
            )
            self._archive_active_bindings(
                connector_id=connector_id,
                identity_id=identity_id,
            )
            conversation = ConversationService(self.db).create(
                user,
                title=normalized_title,
            )
            ConversationChannelBindingService(self.db).create(
                user,
                conversation.id,
                connector_id=connector_id,
                identity_id=identity_id,
            )
        return ConversationManagementResult(
            result_code="conversation_created",
            message=f"已新建并切换到聊天：{_display_title(conversation.title)}",
            conversation_id=conversation.id,
        )

    def _list(
        self,
        user: User,
        *,
        connector_id: UUID,
        identity_id: UUID,
    ) -> ConversationManagementResult:
        self._authorize_identity(
            user,
            connector_id,
            identity_id,
            lock=False,
        )
        conversations = self._conversations_for_identity(
            user_id=user.id,
            connector_id=connector_id,
            identity_id=identity_id,
            status="active",
        )
        if not conversations:
            return ConversationManagementResult(
                result_code="conversation_listed",
                message="当前没有聊天。使用 /new 或说“新建一个聊天”创建。",
            )
        current = self._active_binding_and_conversation(
            user_id=user.id,
            connector_id=connector_id,
            identity_id=identity_id,
        )
        current_id = current[1].id if current is not None else None
        lines = ["聊天列表："]
        for index, conversation in enumerate(conversations, start=1):
            marker = " [当前]" if conversation.id == current_id else ""
            lines.append(
                f"{index}. {_display_title(conversation.title)}{marker}"
            )
        return ConversationManagementResult(
            result_code="conversation_listed",
            message="\n".join(lines),
        )

    def _current(
        self,
        user: User,
        *,
        connector_id: UUID,
        identity_id: UUID,
    ) -> ConversationManagementResult:
        self._authorize_identity(
            user,
            connector_id,
            identity_id,
            lock=False,
        )
        current = self._active_binding_and_conversation(
            user_id=user.id,
            connector_id=connector_id,
            identity_id=identity_id,
        )
        if current is None:
            return ConversationManagementResult(
                result_code="conversation_current",
                message="当前没有激活的聊天。",
            )
        _binding, conversation = current
        return ConversationManagementResult(
            result_code="conversation_current",
            message=f"当前聊天：{_display_title(conversation.title)}",
            conversation_id=conversation.id,
        )

    def _switch(
        self,
        user: User,
        *,
        connector_id: UUID,
        identity_id: UUID,
        selector: str | None,
    ) -> ConversationManagementResult:
        with transaction(self.db):
            self._authorize_identity(
                user,
                connector_id,
                identity_id,
                lock=True,
            )
            conversations = self._conversations_for_identity(
                user_id=user.id,
                connector_id=connector_id,
                identity_id=identity_id,
                status="active",
            )
            target, error = self._resolve_target(
                conversations,
                selector,
                allow_title=True,
            )
            if target is None:
                return ConversationManagementResult(
                    result_code="conversation_clarification",
                    message=error or "无法确定要切换的聊天。",
                )
            current = self._active_binding_and_conversation(
                user_id=user.id,
                connector_id=connector_id,
                identity_id=identity_id,
            )
            if current is None or current[1].id != target.id:
                self._activate_binding(
                    connector_id=connector_id,
                    identity_id=identity_id,
                    conversation_id=target.id,
                )
        return ConversationManagementResult(
            result_code="conversation_switched",
            message=f"已切换到聊天：{_display_title(target.title)}",
            conversation_id=target.id,
        )

    def _rename(
        self,
        user: User,
        *,
        connector_id: UUID,
        identity_id: UUID,
        title: str | None,
    ) -> ConversationManagementResult:
        normalized_title = self._normalize_title(title, default=None)
        assert normalized_title is not None
        with transaction(self.db):
            self._authorize_identity(
                user,
                connector_id,
                identity_id,
                lock=True,
            )
            current = self._active_binding_and_conversation(
                user_id=user.id,
                connector_id=connector_id,
                identity_id=identity_id,
            )
            if current is None:
                return ConversationManagementResult(
                    result_code="conversation_clarification",
                    message="当前没有激活的聊天，无法重命名。",
                )
            conversation = current[1]
            conversation.title = normalized_title
            conversation.updated_at = utc_now()
            self.db.flush()
        return ConversationManagementResult(
            result_code="conversation_renamed",
            message=f"已将当前聊天改名为：{_display_title(normalized_title)}",
            conversation_id=conversation.id,
        )

    def _archive(
        self,
        user: User,
        *,
        connector_id: UUID,
        identity_id: UUID,
    ) -> ConversationManagementResult:
        with transaction(self.db):
            self._authorize_identity(
                user,
                connector_id,
                identity_id,
                lock=True,
            )
            current = self._active_binding_and_conversation(
                user_id=user.id,
                connector_id=connector_id,
                identity_id=identity_id,
            )
            if current is None:
                return ConversationManagementResult(
                    result_code="conversation_clarification",
                    message="当前没有激活的聊天，无法归档。",
                )
            _binding, conversation = current
            try:
                ConversationService(self.db).archive(user, conversation.id)
            except DomainError as exc:
                if exc.detail == "conversation_busy":
                    return ConversationManagementResult(
                        result_code="conversation_clarification",
                        message=(
                            "当前聊天仍有进行中的任务，暂时不能归档；"
                            "可以先切换聊天。"
                        ),
                    )
                raise
            now = utc_now()
            for binding in self.db.scalars(
                select(ConversationChannelBinding).where(
                    ConversationChannelBinding.conversation_id
                    == conversation.id,
                    ConversationChannelBinding.status == "active",
                    ConversationChannelBinding.conversation_type == "direct",
                )
            ):
                binding.status = "archived"
                binding.updated_at = now
            self.db.flush()
        return ConversationManagementResult(
            result_code="conversation_archived",
            message=f"已归档聊天：{_display_title(conversation.title)}",
            conversation_id=conversation.id,
        )

    def _restore(
        self,
        user: User,
        *,
        connector_id: UUID,
        identity_id: UUID,
        selector: str | None,
    ) -> ConversationManagementResult:
        with transaction(self.db):
            self._authorize_identity(
                user,
                connector_id,
                identity_id,
                lock=True,
            )
            conversations = self._conversations_for_identity(
                user_id=user.id,
                connector_id=connector_id,
                identity_id=identity_id,
                status="archived",
            )
            target, error = self._resolve_target(
                conversations,
                selector,
                allow_title=True,
            )
            if target is None:
                return ConversationManagementResult(
                    result_code="conversation_clarification",
                    message=error or "无法确定要恢复的聊天。",
                )
            self._activate_binding(
                connector_id=connector_id,
                identity_id=identity_id,
                conversation_id=target.id,
            )
            target.status = "active"
            target.updated_at = utc_now()
            self.db.flush()
        return ConversationManagementResult(
            result_code="conversation_restored",
            message=f"已恢复并切换到聊天：{_display_title(target.title)}",
            conversation_id=target.id,
        )
