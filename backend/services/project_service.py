"""Project registration and managed-directory operations."""

import os
import re
from pathlib import Path
from uuid import UUID

from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from backend.services.db import transaction
from backend.services.errors import DomainError
from backend.services.task_state_machine import TERMINAL_STATES
from backend.settings import Settings
from backend.storage.models import Project, Task, User

_INVALID_NAME = re.compile(r'[<>:"/\\|?*\x00-\x1f]')
_RESERVED_NAME = re.compile(r"(?i)^(con|prn|aux|nul|com[1-9]|lpt[1-9])(?:\..*)?$")


def _under(path: Path, root: Path) -> bool:
    try:
        return os.path.commonpath([os.path.normcase(str(path)), os.path.normcase(str(root))]) == os.path.normcase(str(root))
    except ValueError:
        return False


class ProjectService:
    def __init__(self, db: Session, settings: Settings):
        self.db = db
        self.settings = settings

    def create(self, user: User, *, name: str, project_type: str, root_path: str | None, description: str | None) -> Project:
        kind = "mapped" if project_type == "existing" else project_type
        if kind not in {"mapped", "managed"}:
            raise DomainError(422, "Unsupported project type")
        created_directory: Path | None = None
        if kind == "mapped":
            if not root_path:
                raise DomainError(422, "root_path is required for an existing project")
            path = self._resolve_existing(root_path)
        else:
            self._validate_name(name)
            base = Path(self.settings.managed_projects_root).resolve(strict=True)
            path = (base / name).resolve(strict=False)
            if not _under(path, base) or path == base:
                raise DomainError(422, "Project path is outside the managed projects directory")
            if path.exists():
                raise DomainError(409, "Project directory already exists")

        project = Project(owner_id=user.id, name=name, description=description, root_path=str(path), project_type=kind, status="active")
        try:
            with transaction(self.db):
                if kind == "managed":
                    path.mkdir()
                    created_directory = path
                self.db.add(project)
                self.db.flush()
        except IntegrityError as exc:
            self._cleanup_empty(created_directory)
            raise DomainError(409, "Project name or path is already registered") from exc
        except Exception:
            self._cleanup_empty(created_directory)
            raise
        return project

    def _resolve_existing(self, raw_path: str) -> Path:
        try:
            path = Path(raw_path).resolve(strict=True)
        except (OSError, RuntimeError) as exc:
            raise DomainError(422, "Project path does not exist or cannot be resolved") from exc
        if not path.is_dir():
            raise DomainError(422, "Project path must be a directory")
        allowed_roots = []
        for raw_root in self.settings.allowed_project_roots:
            try:
                allowed_roots.append(Path(raw_root).resolve(strict=True))
            except (OSError, RuntimeError):
                continue
        if not allowed_roots or not any(_under(path, root) for root in allowed_roots):
            raise DomainError(403, "Project path is outside the configured allowlist")
        return path

    @staticmethod
    def _validate_name(name: str) -> None:
        if not name.strip() or name != name.strip() or _INVALID_NAME.search(name) or name.endswith((".", " ")) or _RESERVED_NAME.match(name):
            raise DomainError(422, "Invalid Windows project name")

    @staticmethod
    def _cleanup_empty(path: Path | None) -> None:
        if path is not None:
            try:
                path.rmdir()
            except OSError:
                pass

    def get(self, user: User, project_id: UUID) -> Project:
        project = self.db.scalar(select(Project).where(Project.id == project_id, Project.owner_id == user.id))
        if project is None:
            raise DomainError(404, "Project not found")
        return project

    def list(
        self,
        user: User,
        *,
        offset: int,
        limit: int,
        name: str | None,
        project_type: str | None,
        status: str | None = None,
    ) -> list[Project]:
        query = select(Project).where(Project.owner_id == user.id)
        if name:
            query = query.where(Project.name.ilike(f"%{name}%"))
        if project_type:
            kind = "mapped" if project_type == "existing" else project_type
            query = query.where(Project.project_type == kind)
        if status is not None:
            if status not in {"active", "archived"}:
                raise DomainError(422, "Unsupported project status")
            query = query.where(Project.status == status)
        return list(self.db.scalars(query.order_by(Project.created_at.desc()).offset(offset).limit(limit)))

    def patch(
        self,
        user: User,
        project_id: UUID,
        *,
        changes: dict[str, object],
    ) -> Project:
        if not changes:
            raise DomainError(422, "At least one updatable field must be provided")
        unknown = set(changes) - {"name", "description"}
        if unknown:
            raise DomainError(422, f"Unsupported project fields: {sorted(unknown)}")
        project = self.get(user, project_id)
        if "name" in changes:
            name = changes["name"]
            if not isinstance(name, str):
                raise DomainError(422, "Project name must be a string")
            if project.project_type == "managed":
                self._validate_name(name)
            project.name = name
        if "description" in changes:
            description = changes["description"]
            if description is not None and not isinstance(description, str):
                raise DomainError(422, "Project description must be a string or null")
            project.description = description
        try:
            self.db.flush()
        except IntegrityError as exc:
            raise DomainError(409, "Project name is already registered") from exc
        return project

    def deactivate(self, user: User, project_id: UUID) -> Project:
        with transaction(self.db):
            locked = self.db.execute(
                update(Project)
                .where(
                    Project.id == project_id,
                    Project.owner_id == user.id,
                )
                .values(updated_at=Project.updated_at)
            )
            if locked.rowcount != 1:
                raise DomainError(404, "Project not found")
            project = self.db.scalar(
                select(Project)
                .where(
                    Project.id == project_id,
                    Project.owner_id == user.id,
                )
                .execution_options(populate_existing=True)
            )
            if project is None:
                raise DomainError(404, "Project not found")
            nonterminal_task = self.db.scalar(
                select(Task.id)
                .where(
                    Task.project_id == project.id,
                    Task.status.not_in(tuple(TERMINAL_STATES)),
                )
                .limit(1)
            )
            if nonterminal_task is not None:
                raise DomainError(
                    409,
                    "Project has non-terminal tasks",
                )
            project.status = "archived"
            self.db.flush()
        return project

    def restore(self, user: User, project_id: UUID) -> Project:
        with transaction(self.db):
            locked = self.db.execute(
                update(Project)
                .where(
                    Project.id == project_id,
                    Project.owner_id == user.id,
                )
                .values(updated_at=Project.updated_at)
            )
            if locked.rowcount != 1:
                raise DomainError(404, "Project not found")
            project = self.db.scalar(
                select(Project)
                .where(
                    Project.id == project_id,
                    Project.owner_id == user.id,
                )
                .execution_options(populate_existing=True)
            )
            if project is None:
                raise DomainError(404, "Project not found")
            if project.status != "archived":
                raise DomainError(409, "Project is not archived")
            self.validate_usable_path(project)
            project.status = "active"
            self.db.flush()
        return project

    def validate_usable_path(self, project: Project) -> Path:
        if not project.root_path:
            raise DomainError(409, "Project directory is unavailable")
        try:
            path = Path(project.root_path).resolve(strict=True)
        except (OSError, RuntimeError) as exc:
            raise DomainError(
                409,
                "Project directory is unavailable",
            ) from exc
        if not path.is_dir():
            raise DomainError(409, "Project directory is unavailable")
        if project.project_type == "managed":
            try:
                managed_root = Path(
                    self.settings.managed_projects_root
                ).resolve(strict=True)
            except (OSError, RuntimeError) as exc:
                raise DomainError(
                    409,
                    "Managed projects root is unavailable",
                ) from exc
            if (
                not _under(path, managed_root)
                or path == managed_root
            ):
                raise DomainError(
                    403,
                    "Project path is outside the managed projects directory",
                )
            return path
        if project.project_type == "mapped":
            resolved = self._resolve_existing(project.root_path)
            if os.path.normcase(str(resolved)) != os.path.normcase(
                str(path)
            ):
                raise DomainError(409, "Project directory is unavailable")
            return path
        raise DomainError(409, "Unsupported project type")
