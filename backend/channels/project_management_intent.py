"""Conservative natural-language Project management intent parsing."""

from __future__ import annotations

import re

from backend.services.project_management_service import ProjectManagementIntent


_PUNCTUATION = "。！？.!?，,；;"
_QUOTES = ('"', "'", "“", "”", "「", "」", "『", "』", "《", "》")
_RENAME_WORDS = ("改名", "重命名", "命名")
_CREATE_ACTION = re.compile(r"(?:创建|新建|建立|注册|添加)")
_SWITCH_ACTION = re.compile(r"(?:切换|切到|进入|使用|设为|设置为|打开)")
_RENAME_ACTION = re.compile(r"(?:改名|重命名|命名)")


def _clean(value: str | None) -> str | None:
    if value is None:
        return None
    text = value.strip().strip(_PUNCTUATION).strip()
    for quote in _QUOTES:
        if text.startswith(quote) and text.endswith(quote):
            text = text[len(quote) : -len(quote)].strip()
    if text.endswith("项目"):
        text = text[:-2].strip()
    return text or None


def _clarify(message: str) -> ProjectManagementIntent:
    return ProjectManagementIntent(action="clarify", clarification=message)


def parse_project_management_intent(
    text: str,
) -> ProjectManagementIntent | None:
    if not isinstance(text, str) or not text.strip():
        return None
    normalized = text.strip().rstrip(_PUNCTUATION).strip()
    lowered = normalized.casefold()
    if "项目" not in lowered:
        return None

    clear = any(
        phrase in normalized
        for phrase in ("取消当前项目", "取消默认项目", "清除当前项目", "清除默认项目")
    )
    restore = "恢复" in normalized
    archive = "归档" in normalized and not restore
    rename = any(word in normalized for word in _RENAME_WORDS)
    create = bool(_CREATE_ACTION.search(normalized))
    switch = (
        bool(_SWITCH_ACTION.search(normalized))
        and not bool(
            re.search(
                r"项目(?:中|里|内)?"
                r"(?:进行|编写|开发|运行|执行|测试|修改|修复|分析|检查)",
                normalized,
            )
        )
    )
    list_requested = (
        "项目列表" in normalized
        or bool(
            re.search(
                r"(?:列出|显示|查看).{0,12}项目|有哪些.{0,12}项目|哪些项目",
                normalized,
            )
        )
    ) and not any((archive, restore, rename, create, switch, clear))
    current_requested = (
        bool(
            re.search(
                r"^(?:请问|请)?(?:现在|目前)?(?:的)?"
                r"(?:当前|默认)(?:默认)?项目"
                r"(?:是什么|是哪个|呢)?$",
                normalized,
            )
        )
        and not any((archive, restore, rename, create, switch, clear, list_requested))
    )
    detail_requested = (
        bool(
            re.search(
                r"(?:查看|显示|看看).{0,80}项目(?:详情)?$|项目详情$",
                normalized,
            )
        )
        and not any(
            (
                archive,
                restore,
                rename,
                create,
                switch,
                clear,
                list_requested,
                current_requested,
            )
        )
    )

    actions = [
        name
        for name, enabled in (
            ("clear", clear),
            ("restore", restore),
            ("archive", archive),
            ("rename", rename),
            ("create", create),
            ("switch", switch),
            ("list", list_requested),
            ("current", current_requested),
            ("detail", detail_requested),
        )
        if enabled
    ]
    if not actions:
        if "项目" in normalized and any(
            word in normalized for word in ("管理", "弄一下", "处理")
        ):
            return _clarify("请明确要创建、查看、切换、重命名、归档还是恢复 Project。")
        return None
    if len(actions) > 1:
        return _clarify(
            "一条消息包含多个 Project 操作。请一次只指定一个动作，"
            "不要自动创建、切换、归档或恢复多个 Project。"
        )
    action = actions[0]
    if action == "clear":
        return ProjectManagementIntent(action="clear")
    if action == "list":
        status_filter = "all"
        if "已归档" in normalized or "归档项目" in normalized:
            status_filter = "archived"
        elif "活动项目" in normalized or "未归档" in normalized:
            status_filter = "active"
        return ProjectManagementIntent(action="list", status_filter=status_filter)
    if action == "current":
        return ProjectManagementIntent(action="current")
    if action == "create":
        path_match = re.search(r"([A-Za-z]:[\\/][^，。！？|]+)", normalized)
        root_path = path_match.group(1).strip() if path_match else None
        payload = normalized
        if root_path:
            payload = normalized.replace(root_path, " ")
        match = re.search(
            r"(?:创建|新建|建立|添加|注册)(?:一个)?(?:新的)?(?P<name>.+?)(?:项目)?$",
            payload.strip(),
        )
        name = _clean(match.group("name").strip(" |")) if match else None
        if name:
            name = re.sub(r"^(?:名为|叫)\s*", "", name).strip()
        if not name:
            return _clarify("请说明要创建的 Project 名称。")
        return ProjectManagementIntent(
            action="create",
            name=name,
            root_path=root_path,
        )
    if action == "rename":
        quoted = re.search(
            r"(?:把|将)?\s*(?P<selector>.+?)(?:项目)?"
            r"(?:改名为|重命名成|重命名为|命名为)\s*(?P<name>.+)$",
            normalized,
        )
        if not quoted:
            return _clarify("请说明要重命名的 Project 和新名称。")
        selector = _clean(quoted.group("selector"))
        name = _clean(quoted.group("name"))
        if not selector or not name:
            return _clarify("重命名需要明确的 Project 目标和新名称。")
        return ProjectManagementIntent(
            action="rename",
            selector=selector,
            name=name,
        )
    if action in {"archive", "restore"}:
        verb = "归档" if action == "archive" else "恢复"
        match = re.search(
            rf"(?:把|将)?\s*(?P<selector>.+?)(?:项目)?{verb}$",
            normalized,
        )
        if not match:
            match = re.search(
                rf"{verb}\s*(?P<selector>.+?)(?:项目)?$",
                normalized,
            )
        selector = _clean(match.group("selector")) if match else None
        if not selector:
            return _clarify(f"{verb} Project 时必须明确目标名称或 UUID。")
        return ProjectManagementIntent(
            action=action,
            selector=selector,
        )
    if action == "switch":
        match = re.search(
            r"(?:把|将)\s*(?P<selector>.+?)\s*项目"
            r"(?:设为|设置为|切换为)\s*(?:当前)?默认项目$",
            normalized,
        )
        if not match:
            match = re.search(
            r"(?:切换到|切到|进入|使用|设为|设置为|打开)\s*"
            r"(?:默认)?(?P<selector>.+?)(?:项目)?$",
            normalized,
            )
        if not match:
            match = re.search(
                r"(?:把|将)(?:默认)?项目(?:切换|设置)到\s*"
                r"(?P<selector>.+?)(?:项目)?$",
                normalized,
            )
        selector = _clean(match.group("selector")) if match else None
        if not selector:
            return _clarify("请说明要切换到的 Project 名称或 UUID。")
        return ProjectManagementIntent(
            action="switch",
            selector=selector,
        )
    if action == "detail":
        match = re.search(
            r"(?:查看|显示|看看|详情)\s*(?P<selector>.+?)(?:项目)?(?:的)?(?:详情)?$",
            normalized,
        )
        selector = _clean(match.group("selector")) if match else None
        if not selector:
            return ProjectManagementIntent(action="current")
        return ProjectManagementIntent(action="detail", selector=selector)
    return None
