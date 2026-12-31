"""Conservative natural-language intent parsing for conversation management."""

from __future__ import annotations

import re

from backend.services.conversation_management_service import (
    ConversationManagementIntent,
)

_PUNCTUATION = "。！？.!?，,；;"
_CREATE_WORDS = (
    "新建",
    "新开",
    "创建",
    "另外开",
    "再开",
    "开一个",
)
_SWITCH_WORDS = (
    "切换",
    "切到",
    "回到",
    "返回",
    "打开",
    "进入",
)
_RENAME_WORDS = ("改名", "重命名", "命名")
_HELP_WORDS = ("帮助", "怎么用", "有什么命令", "命令列表")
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
_OUTER_QUOTE_PAIRS = (
    ("“", "”"),
    ("‘", "’"),
    ("「", "」"),
    ("『", "』"),
    ("《", "》"),
    ('"', '"'),
    ("'", "'"),
)
_LIST_REQUEST_PATTERNS = (
    re.compile(r"(?:有哪些|哪些)(?:聊天|对话|会话)$"),
    re.compile(
        r"(?:列出|显示|查看|看看)[^，。！？]{0,12}"
        r"(?:聊天|对话|会话)(?:列表)?$"
    ),
    re.compile(r"(?:聊天|对话|会话)列表(?:是什么|有哪些)?$"),
)
_CURRENT_REQUEST_PATTERNS = (
    re.compile(
        r"^(?:请问|请|告诉我|查一下|查看)?(?:我)?"
        r"(?:现在|目前)?(?:的)?(?:当前)?(?:聊天|对话)"
        r"(?:是什么|是哪个|呢)?$"
    ),
    re.compile(
        r"^(?:请问|请|告诉我|查一下|查看)?(?:我)?"
        r"(?:现在|目前)?(?:的)?(?:当前)?(?:是)?(?:哪个|什么)"
        r"(?:聊天|对话)(?:呢)?$"
    ),
    re.compile(
        r"^(?:请问|请|告诉我|查一下|查看)?(?:我)?"
        r"(?:现在|目前)?在(?:哪个|什么)(?:聊天|对话)"
        r"(?:里|中)?(?:呢)?$"
    ),
)


def _strip_trailing_punctuation(value: str) -> str:
    return value.strip().rstrip(_PUNCTUATION).strip()


def _strip_matching_quotes(value: str) -> tuple[str, bool]:
    title = value.strip()
    stripped = False
    while len(title) >= 2:
        matched = False
        for left, right in _OUTER_QUOTE_PAIRS:
            if title.startswith(left) and title.endswith(right):
                inner = title[len(left) : -len(right)].strip()
                if inner:
                    title = inner
                    stripped = True
                    matched = True
                    break
        if not matched:
            break
    return title, stripped


def _clean_explicit_title(value: str | None) -> str | None:
    """Clean an explicitly delimited title without removing its words."""
    if value is None:
        return None
    title = _strip_trailing_punctuation(value)
    title, _stripped = _strip_matching_quotes(title)
    title = _strip_trailing_punctuation(title)
    return title[:200] or None


def _clean_title(value: str | None) -> str | None:
    """Clean a title extracted from a natural-language wrapper phrase."""
    if value is None:
        return None
    title = _strip_trailing_punctuation(value)
    title, quoted = _strip_matching_quotes(title)
    if quoted:
        return title[:200] or None
    title = re.sub(
        r"^(?:请|帮我|把|将|我想|我要|想|一个|专门|用来|用于|讨论|关于|研究|的)+",
        "",
        title,
    ).strip()
    title = re.sub(r"(?:吧|呢)+$", "", title).strip()
    return title[:200] or None


def _extract_after(text: str, pattern: str) -> str | None:
    match = re.search(pattern, text)
    if match is None:
        return None
    return match.group("value")


def _extract_create_title(text: str) -> str | None:
    quoted = re.search(
        r"(?:标题为|标题是|标题[：:])\s*"
        r"[“\"「『‘'](?P<value>[^”\"」』’']+)[”\"」』’']",
        text,
    )
    if quoted is not None:
        return _clean_explicit_title(quoted.group("value"))
    explicit = _extract_after(
        text,
        r"(?:标题为|标题是|标题[：:])\s*(?P<value>.+)$",
    )
    if explicit is not None:
        return _clean_explicit_title(explicit)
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
    return _clean_explicit_title(title)


def _is_current_query(text: str) -> bool:
    return any(
        pattern.fullmatch(text)
        for pattern in _CURRENT_REQUEST_PATTERNS
    )


def _is_list_query(text: str) -> bool:
    return any(pattern.search(text) for pattern in _LIST_REQUEST_PATTERNS)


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
    has_ambiguous_cue = any(
        cue in normalized for cue in _AMBIGUOUS_MANAGEMENT_CUES
    )

    create = any(word in normalized for word in _CREATE_WORDS)
    switch = any(word in normalized for word in _SWITCH_WORDS)
    restore = "恢复" in normalized and (
        "归档" in normalized or "之前" in normalized
    )
    archive = "归档" in normalized and not restore
    rename = any(word in normalized for word in _RENAME_WORDS)
    has_other_action = any((create, switch, restore, archive, rename))
    current_requested = (
        _is_current_query(normalized)
        and not has_other_action
    )
    list_requested = (
        _is_list_query(normalized)
        and not has_other_action
        and not current_requested
    )
    help_requested = any(word in normalized for word in _HELP_WORDS)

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
    if not selected:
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
    return None
