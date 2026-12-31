from uuid import uuid4

import pytest
from sqlalchemy import func, select

from backend.channels.commands import CommandParseError, parse_command
from backend.channels.conversation_management_intent import (
    parse_conversation_management_intent,
)
from backend.services.conversation_channel_binding_service import (
    ConversationChannelBindingService,
)
from backend.services.conversation_management_service import (
    ConversationManagementIntent,
    ConversationManagementService,
)
from backend.services.conversation_service import ConversationService
from backend.services.errors import DomainError
from backend.storage.models import (
    ChannelConnector,
    ChannelIdentity,
    Conversation,
    ConversationChannelBinding,
    ConversationMessage,
)


def _wecom_identity(db, user, platform_user_id=None):
    connector = ChannelConnector(
        channel_type="wecom",
        enabled=True,
        bot_id=f"management-bot-{uuid4().hex}",
        secret_target=f"RemoteAgent/Channels/WeCom/{uuid4()}",
    )
    db.add(connector)
    db.flush()
    identity = ChannelIdentity(
        connector_id=connector.id,
        platform_user_id=platform_user_id or f"management-{uuid4().hex}",
        user_id=user.id,
    )
    db.add(identity)
    db.commit()
    return connector, identity


def _execute(service, user, connector, identity, intent):
    return service.execute(
        user,
        connector_id=connector.id,
        identity_id=identity.id,
        intent=intent,
    )


def test_management_service_creates_switches_renames_archives_and_restores(
    db,
    user,
):
    connector, identity = _wecom_identity(db, user)
    service = ConversationManagementService(db)

    first = _execute(
        service,
        user,
        connector,
        identity,
        ConversationManagementIntent(
            action="new",
            title="文献检索",
        ),
    )
    second = _execute(
        service,
        user,
        connector,
        identity,
        ConversationManagementIntent(
            action="new",
            title="超算计算",
        ),
    )
    third = _execute(
        service,
        user,
        connector,
        identity,
        ConversationManagementIntent(
            action="new",
            title="DMRG 计算",
        ),
    )

    listed = _execute(
        service,
        user,
        connector,
        identity,
        ConversationManagementIntent(action="list"),
    )
    assert "文献检索" in listed.message
    assert "超算计算" in listed.message
    assert "DMRG 计算" in listed.message
    assert listed.message.count("[当前]") == 1
    assert db.scalar(
        select(func.count())
        .select_from(Conversation)
        .where(Conversation.user_id == user.id)
    ) == 3
    assert db.scalar(
        select(func.count())
        .select_from(ConversationChannelBinding)
        .where(
            ConversationChannelBinding.connector_id == connector.id,
            ConversationChannelBinding.identity_id == identity.id,
            ConversationChannelBinding.status == "active",
            ConversationChannelBinding.conversation_type == "direct",
        )
    ) == 1

    switched = _execute(
        service,
        user,
        connector,
        identity,
        ConversationManagementIntent(
            action="switch",
            selector="文献检索",
        ),
    )
    assert switched.result_code == "conversation_switched"
    assert switched.conversation_id == first.conversation_id
    assert db.scalar(
        select(func.count())
        .select_from(ConversationChannelBinding)
        .where(
            ConversationChannelBinding.connector_id == connector.id,
            ConversationChannelBinding.identity_id == identity.id,
            ConversationChannelBinding.status == "active",
        )
    ) == 1

    renamed = _execute(
        service,
        user,
        connector,
        identity,
        ConversationManagementIntent(
            action="rename",
            title="蜂窝 t-J 模型研究",
        ),
    )
    assert renamed.result_code == "conversation_renamed"
    assert db.get(Conversation, first.conversation_id).title == (
        "蜂窝 t-J 模型研究"
    )

    preserved_message = ConversationMessage(
        conversation_id=first.conversation_id,
        sequence=1,
        role="user",
        content="归档后仍保留",
        status="completed",
        task_id=None,
    )
    db.add(preserved_message)
    db.commit()
    message_id = preserved_message.id

    archived = _execute(
        service,
        user,
        connector,
        identity,
        ConversationManagementIntent(action="archive"),
    )
    assert archived.result_code == "conversation_archived"
    db.expire_all()
    assert db.get(Conversation, first.conversation_id).status == "archived"
    assert db.scalar(
        select(func.count())
        .select_from(ConversationChannelBinding)
        .where(
            ConversationChannelBinding.connector_id == connector.id,
            ConversationChannelBinding.identity_id == identity.id,
            ConversationChannelBinding.status == "active",
        )
    ) == 0
    assert db.get(ConversationMessage, message_id) is not None

    restored = _execute(
        service,
        user,
        connector,
        identity,
        ConversationManagementIntent(
            action="restore",
            selector="蜂窝",
        ),
    )
    assert restored.result_code == "conversation_restored"
    assert restored.conversation_id == first.conversation_id
    db.expire_all()
    assert db.get(Conversation, first.conversation_id).status == "active"
    assert db.get(ConversationMessage, message_id).content == "归档后仍保留"
    active_binding = db.scalar(
        select(ConversationChannelBinding).where(
            ConversationChannelBinding.connector_id == connector.id,
            ConversationChannelBinding.identity_id == identity.id,
            ConversationChannelBinding.status == "active",
        )
    )
    assert active_binding.conversation_id == first.conversation_id
    assert second.conversation_id != third.conversation_id


def test_management_service_owner_isolation_and_ambiguous_title(
    db,
    user,
    other_user,
):
    connector, identity = _wecom_identity(db, user)
    other_identity = ChannelIdentity(
        connector_id=connector.id,
        platform_user_id=f"other-{uuid4().hex}",
        user_id=other_user.id,
    )
    db.add(other_identity)
    db.commit()
    service = ConversationManagementService(db)
    _execute(
        service,
        user,
        connector,
        identity,
        ConversationManagementIntent(action="new", title="同名聊天"),
    )
    other = _execute(
        service,
        other_user,
        connector,
        other_identity,
        ConversationManagementIntent(action="new", title="其他用户聊天"),
    )

    own_list = _execute(
        service,
        user,
        connector,
        identity,
        ConversationManagementIntent(action="list"),
    )
    assert "同名聊天" in own_list.message
    assert "其他用户聊天" not in own_list.message
    foreign_switch = _execute(
        service,
        user,
        connector,
        identity,
        ConversationManagementIntent(
            action="switch",
            selector=str(other.conversation_id),
        ),
    )
    assert foreign_switch.result_code == "conversation_clarification"

    _execute(
        service,
        user,
        connector,
        identity,
        ConversationManagementIntent(action="new", title="同名聊天"),
    )
    ambiguous = _execute(
        service,
        user,
        connector,
        identity,
        ConversationManagementIntent(
            action="switch",
            selector="同名聊天",
        ),
    )
    assert ambiguous.result_code == "conversation_clarification"


@pytest.mark.parametrize(
    ("text", "action", "title", "selector"),
    [
        (
            "新建一个专门检索 arXiv 文献的聊天。",
            "new",
            "检索 arXiv 文献",
            None,
        ),
        (
            "我想另外开一个聊天讨论 DMRG 计算。",
            "new",
            "DMRG 计算",
            None,
        ),
        ("我现在有哪些聊天？", "list", None, None),
        (
            "切换到之前的超算计算聊天。",
            "switch",
            None,
            "超算计算",
        ),
        (
            "回到刚才下载论文的聊天。",
            "switch",
            None,
            "下载论文",
        ),
        (
            "把当前聊天改名为蜂窝 t-J 模型研究。",
            "rename",
            "蜂窝 t-J 模型研究",
            None,
        ),
        ("归档当前聊天。", "archive", None, None),
        (
            "恢复之前归档的文献检索聊天。",
            "restore",
            None,
            "文献检索",
        ),
    ],
)
def test_natural_language_management_intents(
    text,
    action,
    title,
    selector,
):
    intent = parse_conversation_management_intent(text)
    assert intent is not None
    assert intent.action == action
    assert intent.title == title
    assert intent.selector == selector


@pytest.mark.parametrize(
    ("text", "expected_title"),
    [
        (
            "请新建一个专门的测试聊天，标题为 M4-8C-B 测试聊天。",
            "M4-8C-B 测试聊天",
        ),
        (
            "新建一个聊天，标题为“文献检索对话”。",
            "文献检索对话",
        ),
        (
            "请新建一个聊天，标题是「DMRG 研究会话」。",
            "DMRG 研究会话",
        ),
        (
            '新建一个聊天，标题为 "关于聊天与对话的会话"。',
            "关于聊天与对话的会话",
        ),
        (
            "新建一个“研究计划”聊天。",
            "研究计划",
        ),
    ],
)
def test_natural_language_create_title_preserves_explicit_title(
    text,
    expected_title,
):
    intent = parse_conversation_management_intent(text)
    assert intent is not None
    assert intent.action == "new"
    assert intent.title == expected_title


@pytest.mark.parametrize(
    ("text", "expected_title"),
    [
        (
            "把当前聊天改名为 M4-8C-B 已重命名测试聊天。",
            "M4-8C-B 已重命名测试聊天",
        ),
        (
            "请把当前聊天改名为“文献检索对话”。",
            "文献检索对话",
        ),
        (
            "把当前聊天重命名为「DMRG 研究会话」。",
            "DMRG 研究会话",
        ),
        (
            "把当前聊天改名为关于聊天与对话的会话。",
            "关于聊天与对话的会话",
        ),
    ],
)
def test_natural_language_rename_title_preserves_explicit_title(
    text,
    expected_title,
):
    intent = parse_conversation_management_intent(text)
    assert intent is not None
    assert intent.action == "rename"
    assert intent.title == expected_title


@pytest.mark.parametrize(
    "text",
    [
        "请新建一个聊天。",
        "我想新开一个对话。",
        "新建一个专门用于讨论的聊天。",
    ],
)
def test_natural_language_create_without_explicit_title_is_not_invented(
    text,
):
    intent = parse_conversation_management_intent(text)
    assert intent is not None
    assert intent.action == "new"
    assert intent.title is None


@pytest.mark.parametrize(
    "text",
    [
        "测试普通消息：当前没有活动聊天。",
        "请分析当前聊天系统的性能。",
        "请查看聊天系统的性能。",
        "请总结这段关于会话恢复的说明。",
    ],
)
def test_ordinary_text_with_current_or_chat_words_is_not_management(text):
    assert parse_conversation_management_intent(text) is None


@pytest.mark.parametrize(
    ("text", "action"),
    [
        ("当前是哪个聊天？", "current"),
        ("我现在在哪个对话？", "current"),
        ("查看当前聊天。", "current"),
        ("我现在有哪些聊天？", "list"),
        ("请查看聊天列表。", "list"),
    ],
)
def test_natural_language_query_intents_remain_supported(text, action):
    intent = parse_conversation_management_intent(text)
    assert intent is not None
    assert intent.action == action


@pytest.mark.parametrize(
    "text",
    [
        "新建或者归档聊天。",
        "帮我处理一下聊天设置。",
    ],
)
def test_ambiguous_management_language_requests_clarification(text):
    intent = parse_conversation_management_intent(text)
    assert intent is not None
    assert intent.action == "clarify"
    assert intent.clarification


def test_ordinary_chat_task_text_is_not_management():
    assert (
        parse_conversation_management_intent(
            "请帮我分析这篇关于聊天机器人的论文。"
        )
        is None
    )
    assert (
        parse_conversation_management_intent(
            "新建一个聊天机器人项目。"
        )
        is None
    )


def test_conversation_management_slash_commands_parse_strictly():
    assert parse_command("/new")["title"] is None
    assert parse_command("/new 文献检索")["title"] == "文献检索"
    assert parse_command("/list")["name"] == "conversation_list"
    assert parse_command("/current")["name"] == "conversation_current"
    assert parse_command("/switch 2")["selector"] == "2"
    conversation_id = str(uuid4())
    assert parse_command(f"/switch {conversation_id}")["selector"] == (
        conversation_id
    )
    assert parse_command("/rename 新标题")["title"] == "新标题"
    assert parse_command("/archive")["name"] == "conversation_archive"
    assert parse_command("/restore 1")["selector"] == "1"
    assert parse_command("/help")["name"] == "conversation_help"
    for invalid in (
        "/switch",
        "/switch 0",
        "/switch title",
        "/restore",
        "/rename",
        "/new " + "x" * 201,
    ):
        with pytest.raises(CommandParseError):
            parse_command(invalid)
