"""WeCom Project management operations and ChannelIdentity selection."""

from __future__ import annotations

from dataclasses import dataclass
from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from backend.services.db import transaction
from backend.services.errors import DomainError
from backend.services.project_service import ProjectService
from backend.settings import Settings
from backend.storage.models import (
    ChannelIdentity,
    Project,
    Task,
    User,
)


_DEFAULT_PROJECT_SCOPE = (
    "默认项目只对当前渠道身份生效，其下所有聊天共享。"
)


@dataclass(frozen=True, slots=True)
class ProjectManagementIntent:
    action: str
    selector: str | None = None
    name: str | None = None
    root_path: str | None = None
    status_filter: str | None = None
    clarification: str | None = None


@dataclass(frozen=True, slots=True)
class ProjectManagementResult:
    result_code: str
    message: str
    project_id: UUID | None = None


class ProjectManagementService:
    def __init__(self, db: Session, settings: Settings) -> None:
        self.db = db
        self.settings = settings
        self.projects = ProjectService(db, settings)

    def execute(
        self,
        user: User,
        *,
        connector_id: UUID,
        identity_id: UUID,
        intent: ProjectManagementIntent,
    ) -> ProjectManagementResult:
        if user.status != "active":
            raise DomainError(403, "User is inactive")
        identity = self.db.scalar(
            select(ChannelIdentity)
            .where(
                ChannelIdentity.id == identity_id,
                ChannelIdentity.connector_id == connector_id,
                ChannelIdentity.user_id == user.id,
                ChannelIdentity.enabled.is_(True),
                ChannelIdentity.revoked_at.is_(None),
            )
            .execution_options(populate_existing=True)
        )
        if identity is None:
            raise DomainError(403, "Channel identity is unavailable")

        if intent.action == "clarify":
            return ProjectManagementResult(
                result_code="project_clarification",
                message=intent.clarification
                or "请明确要执行的 Project 操作。",
            )
        if intent.action == "list":
            return self._list(user, identity, intent.status_filter)
        if intent.action == "current":
            return self._current(user, identity)
        if intent.action in {"detail", "switch", "rename", "archive", "restore"}:
            return self._targeted(user, identity, intent)
        if intent.action == "clear":
            with transaction(self.db):
                identity.selected_project_id = None
                self.db.flush()
            return ProjectManagementResult(
                result_code="project_cleared",
                message=(
                    "已取消当前渠道身份的默认 Project。"
                    "已有聊天不受影响。"
                ),
            )
        if intent.action == "create":
            return self._create(user, intent)
        raise DomainError(422, "Unsupported project management action")

    def _owner_projects(self, user: User) -> list[Project]:
        items: list[Project] = []
        offset = 0
        while True:
            page = self.projects.list(
                user,
                offset=offset,
                limit=100,
                name=None,
                project_type=None,
            )
            items.extend(page)
            if len(page) < 100:
                return items
            offset += len(page)

    def _selected(self, user: User, identity: ChannelIdentity) -> Project | None:
        if identity.selected_project_id is None:
            return None
        return self.db.scalar(
            select(Project).where(
                Project.id == identity.selected_project_id,
                Project.owner_id == user.id,
            )
        )

    def _list(
        self,
        user: User,
        identity: ChannelIdentity,
        status_filter: str | None,
    ) -> ProjectManagementResult:
        status = None if status_filter == "all" else status_filter
        selected = self._selected(user, identity)
        items = self.projects.list(
            user,
            offset=0,
            limit=20,
            name=None,
            project_type=None,
            status=status,
        )
        if not items:
            return ProjectManagementResult(
                result_code="projects_listed",
                message="当前没有符合条件的 Project。",
            )
        lines = ["Project 列表："]
        for item in items:
            marker = " [当前默认]" if selected and item.id == selected.id else ""
            lines.append(
                f"- {item.name}（{item.id}，{item.project_type}，{item.status}）{marker}"
            )
        return ProjectManagementResult(
            result_code="projects_listed",
            message="\n".join(lines),
        )

    def _current(
        self,
        user: User,
        identity: ChannelIdentity,
    ) -> ProjectManagementResult:
        project = self._selected(user, identity)
        if project is None:
            return ProjectManagementResult(
                result_code="project_current",
                message=(
                    "当前没有默认 Project。"
                    + _DEFAULT_PROJECT_SCOPE
                ),
            )
        return self._detail_result(user, project, prefix="当前默认 Project")

    def _targeted(
        self,
        user: User,
        identity: ChannelIdentity,
        intent: ProjectManagementIntent,
    ) -> ProjectManagementResult:
        selector = intent.selector or ""
        allowed_statuses = (
            {"active"}
            if intent.action in {"switch", "rename"}
            else {"archived"}
            if intent.action == "restore"
            else None
        )
        if selector.strip() in {"当前项目", "当前", "默认项目", "当前默认项目"}:
            project = self._selected(user, identity)
            error = "当前没有默认 Project。"
        else:
            project, error = self._resolve(user, selector)
        if project is None:
            return ProjectManagementResult(
                result_code="project_clarification",
                message=error,
            )
        if allowed_statuses is not None and project.status not in allowed_statuses:
            expected = "active" if "active" in allowed_statuses else "archived"
            return ProjectManagementResult(
                result_code="project_clarification",
                message=f"目标 Project 不是 {expected} 状态：{project.name}（{project.id}）。",
            )
        if intent.action == "detail":
            return self._detail_result(user, project)
        if intent.action == "switch":
            with transaction(self.db):
                identity.selected_project_id = project.id
                self.db.flush()
            return ProjectManagementResult(
                result_code="project_switched",
                message=(
                    f"已切换到默认 Project：{project.name}（{project.id}）。"
                    + _DEFAULT_PROJECT_SCOPE
                ),
                project_id=project.id,
            )
        if intent.action == "rename":
            if not intent.name:
                return ProjectManagementResult(
                    result_code="project_clarification",
                    message="请说明 Project 的新名称。",
                )
            with transaction(self.db):
                updated = self.projects.patch(
                    user,
                    project.id,
                    changes={"name": intent.name},
                )
            return ProjectManagementResult(
                result_code="project_renamed",
                message=f"已将 Project 重命名为：{updated.name}。",
                project_id=updated.id,
            )
        if intent.action == "archive":
            archived = self.projects.deactivate(user, project.id)
            return ProjectManagementResult(
                result_code="project_archived",
                message=f"已归档 Project：{archived.name}。历史数据已保留。",
                project_id=archived.id,
            )
        if intent.action == "restore":
            restored = self.projects.restore(user, project.id)
            return ProjectManagementResult(
                result_code="project_restored",
                message=f"已恢复 Project：{restored.name}。",
                project_id=restored.id,
            )
        raise DomainError(422, "Unsupported project action")

    def _resolve(
        self,
        user: User,
        selector: str,
    ) -> tuple[Project | None, str]:
        value = selector.strip()
        if not value:
            return None, "请提供 Project 的完整 UUID 或精确名称。"
        projects = self._owner_projects(user)
        try:
            project_uuid = UUID(value)
        except ValueError:
            project_uuid = None
        if project_uuid is not None:
            match = next((item for item in projects if item.id == project_uuid), None)
            if match is None:
                return None, "未找到当前 Owner 可用的 Project。"
            return match, ""
        exact = [item for item in projects if item.name.casefold() == value.casefold()]
        if len(exact) == 1:
            return exact[0], ""
        matches = exact or [
            item for item in projects if value.casefold() in item.name.casefold()
        ]
        if len(matches) == 1:
            return matches[0], ""
        if not matches:
            return None, "未找到当前 Owner 可用的 Project。"
        choices = "、".join(f"{item.name}（{item.id}）" for item in matches[:5])
        return None, f"匹配到多个 Project，请使用完整 UUID：{choices}。"

    def _create(
        self,
        user: User,
        intent: ProjectManagementIntent,
    ) -> ProjectManagementResult:
        name = (intent.name or "").strip()
        if not name:
            return ProjectManagementResult(
                result_code="project_clarification",
                message="请提供新 Project 的名称。",
            )
        kind = "mapped" if intent.root_path else "managed"
        project = self.projects.create(
            user,
            name=name,
            project_type=kind,
            root_path=intent.root_path,
            description=None,
        )
        return ProjectManagementResult(
            result_code="project_created",
            message=(
                f"已创建 Project：{project.name}（{project.id}，{project.project_type}）。"
                "尚未改变当前默认 Project。"
            ),
            project_id=project.id,
        )

    def _detail_result(
        self,
        user: User,
        project: Project,
        *,
        prefix: str = "Project 详情",
    ) -> ProjectManagementResult:
        task_count = self.db.scalar(
            select(func.count(Task.id)).where(
                Task.user_id == user.id,
                Task.project_id == project.id,
            )
        ) or 0
        return ProjectManagementResult(
            result_code="project_detail",
            message=(
                f"{prefix}：{project.name}\n"
                f"ID：{project.id}\n"
                f"类型：{project.project_type}\n"
                f"状态：{project.status}\n"
                f"历史任务数：{task_count}\n"
                f"目录：{project.root_path}\n"
                + _DEFAULT_PROJECT_SCOPE
            ),
            project_id=project.id,
        )
