from pathlib import Path

import pytest

from backend.channels.commands import parse_command
from backend.channels.project_management_intent import (
    parse_project_management_intent,
)
from backend.services.errors import DomainError
from backend.services.project_service import ProjectService
from backend.services.project_management_service import (
    ProjectManagementService,
)
from backend.storage.models import (
    ChannelConnector,
    ChannelIdentity,
)


def _identity(db, user, bot_id="project-bot"):
    connector = ChannelConnector(
        channel_type="wecom",
        enabled=True,
        bot_id=bot_id,
        secret_target=f"RemoteAgent/Channels/WeCom/{bot_id}",
    )
    db.add(connector)
    db.flush()
    identity = ChannelIdentity(
        connector_id=connector.id,
        platform_user_id="project-user",
        user_id=user.id,
    )
    db.add(identity)
    db.commit()
    return connector, identity


def test_project_commands_and_conservative_natural_language_parser():
    assert parse_command("/projects")["status"] == "all"
    assert parse_command("/projects archived")["status"] == "archived"
    assert parse_command("/project create Demo") == {
        "name": "project_create",
        "version": 1,
        "project_name": "Demo",
        "root_path": None,
    }
    assert parse_command("/project clear")["name"] == "project_clear"
    assert (
        parse_command("/project restore " + "0" * 8 + "-" + "0" * 4 + "-" + "0" * 4 + "-" + "0" * 4 + "-" + "0" * 12)
        ["selector"]
        == "00000000-0000-0000-0000-000000000000"
    )
    assert (
        parse_project_management_intent("切换到 DMRG 项目").selector
        == "DMRG"
    )
    assert parse_project_management_intent(
        "在 DMRG 项目中运行测试"
    ) is None
    assert parse_project_management_intent(
        "使用 Beta 项目运行测试"
    ) is None
    assert parse_project_management_intent(
        "使用 Beta 项目进行测试"
    ) is None
    assert parse_project_management_intent(
        "使用 Beta 项目编写代码"
    ) is None
    assert parse_project_management_intent(
        "切换到 Beta 项目"
    ).action == "switch"
    assert parse_project_management_intent(
        "将 Beta 项目设为默认项目"
    ).action == "switch"
    assert parse_project_management_intent("列出我的项目").action == "list"
    assert parse_project_management_intent("显示项目列表").action == "list"
    assert parse_project_management_intent("有哪些项目").action == "list"
    assert parse_project_management_intent(
        "分析我的项目代码"
    ) is None
    assert parse_project_management_intent(
        "检查我的项目结构"
    ) is None
    assert parse_project_management_intent(
        "修复我的项目问题"
    ) is None
    assert parse_project_management_intent(
        "创建并切换到 DMRG 项目"
    ).action == "clarify"


def test_identity_default_project_switch_clear_and_isolation(
    db,
    user,
    other_user,
    settings,
):
    connector, identity = _identity(db, user)
    other_connector, other_identity = _identity(
        db,
        user,
        bot_id="project-bot-2",
    )
    foreign_connector, _foreign_identity = _identity(
        db,
        other_user,
        bot_id="foreign-bot",
    )
    projects = ProjectService(db, settings)
    first = projects.create(
        user,
        name="First",
        project_type="managed",
        root_path=None,
        description=None,
    )
    foreign = projects.create(
        other_user,
        name="Foreign",
        project_type="managed",
        root_path=None,
        description=None,
    )
    service = ProjectManagementService(db, settings)
    switched = service.execute(
        user,
        connector_id=connector.id,
        identity_id=identity.id,
        intent=parse_project_management_intent("切换到 First 项目"),
    )
    assert switched.result_code == "project_switched"
    assert "默认项目只对当前渠道身份生效" in switched.message
    db.refresh(identity)
    assert identity.selected_project_id == first.id

    db.refresh(other_identity)
    assert other_identity.selected_project_id is None
    assert other_connector.id != connector.id

    denied = service.execute(
        user,
        connector_id=connector.id,
        identity_id=identity.id,
        intent=parse_project_management_intent("切换到 Foreign 项目"),
    )
    assert denied.result_code == "project_clarification"
    db.refresh(identity)
    assert identity.selected_project_id == first.id
    assert foreign.owner_id == other_user.id

    cleared = service.execute(
        user,
        connector_id=connector.id,
        identity_id=identity.id,
        intent=parse_project_management_intent("取消当前项目"),
    )
    assert cleared.result_code == "project_cleared"
    db.refresh(identity)
    assert identity.selected_project_id is None


def test_project_restore_revalidates_directory(db, user, settings):
    service = ProjectService(db, settings)
    project = service.create(
        user,
        name="Restoreable",
        project_type="managed",
        root_path=None,
        description=None,
    )
    service.deactivate(user, project.id)
    Path(project.root_path).rmdir()
    with pytest.raises(DomainError) as error:
        service.restore(user, project.id)
    assert error.value.status_code == 409
    assert service.get(user, project.id).status == "archived"
