"""Conservative natural-language intent parsing for conversation management."""

from __future__ import annotations

import re

from backend.services.conversation_management_service import (
    ConversationManagementIntent,
)

_PUNCTUATION = "。！？.!?，,；;"
_MANAGEMENT_WORDS = (
    "新建",
    "新开",
    "创建",
    "另外开",
    "再开",
    "开一个",
    "切换",
    "切到",
    "回到",
    "返回",
    "打开",
    "进入",
    "归档",
    "恢复",
    "改名",
    "重命名",
    "命名",
    "有哪些",
    "列出",
    "查看",
    "当前",
)
_CHAT_WORDS = ("聊天", "对话", "会话")
_NON_MANAGEMENT_CHAT_TERMS = (
    "聊天机器人",
    "聊天记录",
    "聊天数据",
    "聊天内容",
    "聊天分析",
)
_AMBIGUOUS_MANAGEMENT_CUES = (
    "聊天设置",
    "管理聊天",
    "聊天管理",
    "聊天操作",
)


def _strip_trailing_punctuation(value: str) -> str:
    return value.strip().rstrip(_PUNCTUATION).strip()


def _clean_title(value: str | None) -> str | None:
    if value is None:
        return None
    title = _strip_trailing_punctuation(value)
    title = re.sub(
        r"^(?:请|帮我|把|将|我想|我要|想|一个|专门|用来|用于|讨论|关于|研究|的)+",
        "",
        title,
    ).strip()
    title = re.sub(
        r"(?:的聊天|的对话|聊天|对话|会话|吧|呢)+$",
        "",
        title,
    ).strip()
    return title[:200] or None


def _extract_after(text: str, pattern: str) -> str | None:
    match = re.search(pattern, text)
    if match is None:
        return None
    return match.group("value")


def _extract_create_title(text: str) -> str | None:
    title = _extract_after(
        text,
        r"(?:新建|新开|创建|另外开|再开|开一个)(?:一个)?"
        r"(?P<value>.+?)(?:的)?(?:聊天|对话|会话)$",
    )
    if title is None:
        title = _extract_after(
            text,
            r"(?:新建|新开|创建|另外开|再开|开)(?:一个)?"
            r"(?:聊天|对话|会话)(?:来)?(?P<value>.+)$",
        )
    return _clean_title(title)


def _extract_selector(
    text: str,
    verbs: str,
) -> str | None:
    value = _extract_after(
        text,
        rf"(?:{verbs})(?P<value>.+?)"
        r"(?:的)?(?:聊天|对话|会话)?$",
    )
    if value is None:
        return None
    value = re.sub(
        r"^(?:到|回|去|开|进入|恢复|之前|已经|已)?",
        "",
        value,
    )
    value = re.sub(r"^(?:归档|之前|刚才|那个|这个|的)+", "", value)
    return _clean_title(value)


def _extract_rename_title(text: str) -> str | None:
    title = _extract_after(
        text,
        r"(?:改名为|改名成|重命名为|重命名成|命名为|改名|重命名|命名)"
        r"(?P<value>.+)$",
    )
    return _clean_title(title)


def parse_conversation_management_intent(
    text: str,
) -> ConversationManagementIntent | None:
    """Return a management intent, clarification, or None for normal routing."""
    if not isinstance(text, str) or not text.strip():
        return None
    normalized = _strip_trailing_punctuation(text)
    chat_detection_text = normalized
    for term in _NON_MANAGEMENT_CHAT_TERMS:
        chat_detection_text = chat_detection_text.replace(term, "")
    has_chat_word = any(
        word in chat_detection_text for word in _CHAT_WORDS
    )
    has_management_word = any(
        word in normalized for word in _MANAGEMENT_WORDS
    )
    has_ambiguous_cue = any(
        cue in normalized for cue in _AMBIGUOUS_MANAGEMENT_CUES
    )
    if not has_management_word:
        if has_ambiguous_cue:
            return ConversationManagementIntent(
                action="clarify",
                clarification=(
                    "请明确你要创建、切换、重命名、归档还是恢复聊天，"
                    "也可使用 /help 查看命令。"
                ),
            )
        return None
    if not has_chat_word:
        return None

    create = any(
        word in normalized
        for word in ("新建", "新开", "创建", "另外开", "再开", "开一个")
    )
    switch = any(
        word in normalized
        for word in ("切换", "切到", "回到", "返回", "打开", "进入")
    )
    restore = "恢复" in normalized and (
        "归档" in normalized or "之前" in normalized
    )
    archive = "归档" in normalized and not restore
    rename = any(
        word in normalized for word in ("改名", "重命名", "命名")
    )
    list_requested = any(
        word in normalized
        for word in ("有哪些", "列出", "查看", "看看", "显示")
    ) and not any((create, switch, restore, archive, rename))
    current_requested = (
        any(
            phrase in normalized
            for phrase in (
                "当前是哪个聊天",
                "当前是哪个对话",
                "现在在哪个聊天",
                "现在在哪个对话",
                "当前聊天",
                "当前对话",
            )
        )
        and not any((create, switch, restore, archive, rename, list_requested))
    )
    help_requested = any(
        word in normalized
        for word in ("帮助", "怎么用", "有什么命令", "命令列表")
    )

    selected = [
        name
        for name, enabled in (
            ("new", create),
            ("switch", switch),
            ("restore", restore),
            ("archive", archive),
            ("rename", rename),
            ("list", list_requested),
            ("current", current_requested),
            ("help", help_requested),
        )
        if enabled
    ]
    if len(selected) > 1 and not (restore and switch):
        return ConversationManagementIntent(
            action="clarify",
            clarification=(
                "这条消息包含多个聊天操作，请一次只指定一个动作，"
                "并使用 /help 查看命令。"
            ),
        )
    if help_requested:
        return ConversationManagementIntent(action="help")
    if list_requested:
        return ConversationManagementIntent(action="list")
    if current_requested:
        return ConversationManagementIntent(action="current")
    if rename:
        title = _extract_rename_title(normalized)
        if title is None:
            return ConversationManagementIntent(
                action="clarify",
                clarification="请说明当前聊天的新标题。",
            )
        return ConversationManagementIntent(
            action="rename",
            title=title,
        )
    if restore:
        selector = _extract_selector(
            normalized,
            "恢复|回到",
        )
        if selector is None:
            return ConversationManagementIntent(
                action="clarify",
                clarification="请说明要恢复的已归档聊天标题或序号。",
            )
        return ConversationManagementIntent(
            action="restore",
            selector=selector,
        )
    if archive:
        return ConversationManagementIntent(action="archive")
    if create:
        return ConversationManagementIntent(
            action="new",
            title=_extract_create_title(normalized),
        )
    if switch:
        selector = _extract_selector(
            normalized,
            "切换到|切到|回到|返回|打开|进入",
        )
        if selector is None:
            return ConversationManagementIntent(
                action="clarify",
                clarification="请说明要切换到的聊天标题或序号。",
            )
        return ConversationManagementIntent(
            action="switch",
            selector=selector,
        )
    return ConversationManagementIntent(
        action="clarify",
        clarification=(
            "无法确定要执行的聊天操作，请使用 /help 查看支持的命令。"
        ),
    )
