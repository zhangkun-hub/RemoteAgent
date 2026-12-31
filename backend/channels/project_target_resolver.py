"""Deterministic Project target authorization for WeCom execution."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
import os
import re
from uuid import UUID

from backend.services.errors import DomainError
from backend.services.project_service import ProjectService
from backend.settings import Settings
from backend.storage.models import Project, User
from sqlalchemy.orm import Session


_UUID = re.compile(
    r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-"
    r"[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
)
_QUOTED = re.compile(r"[“\"「『《']([^”\"」』》']+)[”\"」』》']")
_UNQUOTED_WINDOWS_PATH = re.compile(
    r"(?<![A-Za-z0-9_])([A-Za-z]:[\\/][^\r\n，。；;!?\"“”「」『』]+?)"
    r"(?=(?:\s+(?:中|里|内|并|然后|后|的|运行|执行|测试|修改|修复|检查|分析))"
    r"|[，。；;,!?)\]](?:\s|$)|\.(?=\s|$)|$)"
)
_GENERIC_PROJECT_REFERENCE = re.compile(
    r"(?<![A-Za-z0-9_])"
    r"(?P<selector>[A-Za-z0-9_.\-\u4e00-\u9fff]+"
    r"(?:\s+(?!(?:项目|Project)(?=$|[\s，。；;,:!?)）]|"
    r"(?:的|和|与|及|中|里|内|上|并)))"
    r"[A-Za-z0-9_.\-\u4e00-\u9fff]+){0,4})"
    r"\s*(?:项目|Project)"
    r"(?=$|[\s，。；;,:!?)）]|"
    r"(?:的|中|里|内|上|并|和|与|进行|运行|执行|测试|修改|修复|分析|检查|编写|开发))",
    re.IGNORECASE,
)
_TARGET_PHRASES = (
    re.compile(r"在\s*(?P<selector>.+?)\s*项目(?:中|里|内)"),
    re.compile(r"(?:切换到|切到|进入|使用|用)\s*(?P<selector>.+?)\s*项目"),
    re.compile(r"项目(?:名称为|名为|是|[：:])\s*(?P<selector>.+?)(?:[，。！？]|$)"),
    re.compile(
        r"(?:修改|运行|检查|使用|进入|打开|切换到)\s*"
        r"(?P<selector>.+?)\s*项目"
        r"(?=$|[\s，。；;,:!?)）]|"
        r"(?:的|中|里|内|上|并|和|与|进行|运行|执行|测试|修改|修复|分析|检查|编写|开发))"
    ),
)
_IMPLICIT_CURRENT = {
    "当前",
    "当前项目",
    "默认",
    "默认项目",
    "这个",
    "这个项目",
    "该项目",
    "本项目",
    "我的",
    "我的项目",
    "一个",
    "一个新的",
    "新的",
    "某个",
    "某一个",
    "任意一个",
    "其他",
    "其它",
}
_LEADING_ACTION_WORDS = (
    "切换到",
    "修改",
    "运行",
    "检查",
    "使用",
    "修复",
    "分析",
    "优化",
    "执行",
    "测试",
    "处理",
    "进入",
    "打开",
    "在",
    "比较",
    "和",
    "与",
    "及",
)
_FOLLOW_WORDS_AFTER_PROJECT = (
    "的",
    "中",
    "里",
    "内",
    "上",
    "并",
    "和",
    "与",
    "进行",
    "运行",
    "执行",
    "测试",
    "修改",
    "修复",
    "分析",
    "检查",
    "编写",
    "开发",
)


class ProjectTargetResolutionCode(StrEnum):
    RESOLVED = "resolved"
    REQUIRED = "project_required"
    NOT_FOUND = "project_not_found"
    AMBIGUOUS = "project_ambiguous"
    INACTIVE = "project_inactive"
    UNAVAILABLE = "project_target_unavailable"


@dataclass(frozen=True, slots=True)
class ProjectTargetResolution:
    code: ProjectTargetResolutionCode
    project_id: UUID | None = None

    @property
    def resolved(self) -> bool:
        return (
            self.code is ProjectTargetResolutionCode.RESOLVED
            and self.project_id is not None
        )


class ProjectTargetResolver:
    def __init__(self, db: Session, settings: Settings) -> None:
        self.db = db
        self.settings = settings
        self.projects = ProjectService(db, settings)

    def resolve(
        self,
        user: User,
        *,
        original_text: str,
        selected_project_id: UUID | None,
    ) -> ProjectTargetResolution:
        if not isinstance(original_text, str) or not original_text.strip():
            return ProjectTargetResolution(
                ProjectTargetResolutionCode.UNAVAILABLE
            )
        owned = self._owner_projects(user)
        masked_text = self._mask_paths(original_text)
        selectors = self._explicit_selectors(masked_text)
        quoted_values = {
            value.strip().casefold()
            for value in _QUOTED.findall(original_text)
            if value.strip()
        }
        path_tokens = self._extract_path_tokens(original_text)
        name_matches = {
            project.id: project
            for project in owned
            if (
                project.name.casefold() in quoted_values
                or self._project_name_mentioned(masked_text, project.name)
            )
        }
        if selectors or path_tokens or name_matches:
            matched_ids: set[UUID] = set(name_matches)
            unresolved = False
            project_by_id = {project.id: project for project in owned}
            for selector in selectors:
                selector_uuid: UUID | None
                try:
                    selector_uuid = UUID(selector)
                except ValueError:
                    selector_uuid = None
                if selector_uuid is not None:
                    if selector_uuid in project_by_id:
                        matched_ids.add(selector_uuid)
                    else:
                        unresolved = True
                    continue
                selector_ids = ProjectTargetResolver._selector_project_ids(
                    selector,
                    owned,
                )
                if selector_ids is not None:
                    matched_ids.update(selector_ids)
                else:
                    unresolved = True
            for token in path_tokens:
                token_ids = {
                    project.id
                    for project in owned
                    if self._normalize_path_text(project.root_path)
                    == token
                }
                if token_ids:
                    matched_ids.update(token_ids)
                else:
                    unresolved = True
            if len(matched_ids) > 1:
                return ProjectTargetResolution(
                    ProjectTargetResolutionCode.AMBIGUOUS
                )
            if not matched_ids:
                return ProjectTargetResolution(
                    ProjectTargetResolutionCode.NOT_FOUND
                )
            if unresolved:
                return ProjectTargetResolution(
                    ProjectTargetResolutionCode.AMBIGUOUS
                )
            target = project_by_id[next(iter(matched_ids))]
            return self._validated(target)
        if selected_project_id is None:
            return ProjectTargetResolution(
                ProjectTargetResolutionCode.REQUIRED
            )
        target = next(
            (item for item in owned if item.id == selected_project_id),
            None,
        )
        if target is None:
            return ProjectTargetResolution(
                ProjectTargetResolutionCode.NOT_FOUND
            )
        return self._validated(target)

    def _owner_projects(self, user: User) -> list[Project]:
        projects: list[Project] = []
        offset = 0
        while True:
            page = self.projects.list(
                user,
                offset=offset,
                limit=100,
                name=None,
                project_type=None,
            )
            projects.extend(page)
            if len(page) < 100:
                return projects
            offset += len(page)

    @staticmethod
    def _explicit_selectors(text: str) -> list[str]:
        selectors: list[str] = []
        uuids = _UUID.findall(text)
        selectors.extend(uuid.lower() for uuid in uuids)
        for match in _QUOTED.finditer(text):
            value = match.group(1)
            cleaned = value.strip()
            if (
                cleaned
                and cleaned.casefold() not in _IMPLICIT_CURRENT
                and ProjectTargetResolver._quoted_project_cue(
                    text,
                    match.start(),
                    match.end(),
                )
            ):
                selectors.append(cleaned)
        for match in _GENERIC_PROJECT_REFERENCE.finditer(text):
            selector = match.group("selector").strip()
            for prefix in _LEADING_ACTION_WORDS:
                if (
                    selector.startswith(prefix)
                    and len(selector) > len(prefix)
                ):
                    selector = selector[len(prefix) :].strip()
                    break
            if (
                selector
                and selector.casefold() not in _IMPLICIT_CURRENT
                and selector.casefold()
                not in {
                    word.casefold()
                    for word in _LEADING_ACTION_WORDS
                }
            ):
                selectors.append(selector)
        for pattern in _TARGET_PHRASES:
            for match in pattern.finditer(text):
                value = match.group("selector").strip().strip("“”\"'「」『』")
                if value and value.casefold() not in _IMPLICIT_CURRENT:
                    selectors.append(value)
        return list(dict.fromkeys(selectors))

    @staticmethod
    def _quoted_project_cue(
        text: str,
        start: int,
        end: int,
    ) -> bool:
        before = text[max(0, start - 12) : start].casefold()
        after = text[end : min(len(text), end + 12)].casefold()
        return any(
            cue in before or cue in after
            for cue in ("项目", "project")
        )

    @staticmethod
    def _project_name_mentioned(text: str, name: str) -> bool:
        if not isinstance(name, str) or not name.strip():
            return False
        pattern = (
            r"(?<![A-Za-z0-9_])"
            + re.escape(name)
            + r"(?![A-Za-z0-9_])"
        )
        name_has_project_suffix = (
            "项目" in name.casefold() or "project" in name.casefold()
        )
        for match in re.finditer(pattern, text, re.IGNORECASE):
            if name_has_project_suffix:
                return True
            after = text[match.end() : match.end() + 16].lstrip().casefold()
            if after.startswith("项目") or after.startswith("project"):
                suffix_length = 2 if after.startswith("项目") else 7
                following = after[suffix_length:]
                if (
                    not following
                    or following[0].isspace()
                    or following[0] in "，。；;,:!?)）"
                    or any(
                        following.startswith(word)
                        for word in _FOLLOW_WORDS_AFTER_PROJECT
                    )
                ):
                    return True
        return False

    @staticmethod
    def _name_in_fragment(fragment: str, name: str) -> bool:
        if not isinstance(name, str) or not name.strip():
            return False
        pattern = (
            r"(?<![A-Za-z0-9_])"
            + re.escape(name)
            + r"(?![A-Za-z0-9_])"
        )
        return re.search(pattern, fragment, re.IGNORECASE) is not None

    @classmethod
    def _selector_project_ids(
        cls,
        selector: str,
        projects: list[Project],
    ) -> set[UUID] | None:
        exact = {
            project.id
            for project in projects
            if project.name.casefold() == selector.casefold()
        }
        if exact:
            return exact
        spans: list[tuple[int, int, UUID]] = []
        ordered = sorted(
            projects,
            key=lambda item: len(item.name),
            reverse=True,
        )
        for project in ordered:
            pattern = (
                r"(?<![A-Za-z0-9_])"
                + re.escape(project.name)
                + r"(?![A-Za-z0-9_])"
            )
            for match in re.finditer(
                pattern,
                selector,
                re.IGNORECASE,
            ):
                if any(
                    match.start() < end and match.end() > start
                    for start, end, _project_id in spans
                ):
                    continue
                spans.append((match.start(), match.end(), project.id))
        if not spans:
            return None
        spans.sort(key=lambda item: item[0])
        prefix = cls._selector_segment(
            selector[: spans[0][0]]
        )
        if prefix:
            matched_prefix = False
            for word in sorted(
                _LEADING_ACTION_WORDS,
                key=len,
                reverse=True,
            ):
                normalized_word = word.casefold()
                if prefix.startswith(normalized_word):
                    prefix = prefix[len(normalized_word) :]
                    matched_prefix = True
                    break
            if not matched_prefix or prefix:
                return None
        connectors = {"和", "与", "及", "或"}
        for previous, current in zip(spans, spans[1:]):
            gap = cls._selector_segment(
                selector[previous[1] : current[0]]
            )
            if gap not in connectors:
                return None
        suffix = cls._selector_segment(
            selector[spans[-1][1] :]
        )
        if suffix:
            return None
        return {project_id for _start, _end, project_id in spans}

    @staticmethod
    def _selector_segment(value: str) -> str:
        return re.sub(
            r"[\s，。；;,:!?()（）\[\]{}'\"“”「」『』]+",
            "",
            value,
        ).casefold()

    @classmethod
    def _extract_path_tokens(cls, text: str) -> set[str]:
        tokens: set[str] = set()
        for value in _QUOTED.findall(text):
            cleaned = value.strip()
            if re.fullmatch(r"[A-Za-z]:[\\/].+", cleaned):
                normalized = cls._normalize_path_text(
                    cleaned.rstrip(".,!?:)]")
                )
                if normalized:
                    tokens.add(normalized)
        for value in _UNQUOTED_WINDOWS_PATH.findall(text):
            normalized = cls._normalize_path_text(
                value.rstrip(".,!?:)]")
            )
            if normalized:
                tokens.add(normalized)
        return tokens

    @classmethod
    def _mask_paths(cls, text: str) -> str:
        masked = text
        for value in _QUOTED.findall(text):
            if re.fullmatch(r"[A-Za-z]:[\\/].+", value.strip()):
                masked = masked.replace(value, " ")
        return _UNQUOTED_WINDOWS_PATH.sub(" ", masked)

    @staticmethod
    def _normalize_path_text(value: str) -> str:
        try:
            return os.path.normcase(
                os.path.normpath(value.strip())
            ).replace("\\", "/")
        except (TypeError, ValueError):
            return ""

    def _validated(self, project: Project) -> ProjectTargetResolution:
        if project.status != "active":
            return ProjectTargetResolution(
                ProjectTargetResolutionCode.INACTIVE
            )
        try:
            self.projects.validate_usable_path(project)
        except DomainError:
            return ProjectTargetResolution(
                ProjectTargetResolutionCode.UNAVAILABLE
            )
        return ProjectTargetResolution(
            ProjectTargetResolutionCode.RESOLVED,
            project_id=project.id,
        )
