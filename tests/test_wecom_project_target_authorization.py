from backend.channels.project_target_resolver import (
    ProjectTargetResolutionCode,
    ProjectTargetResolver,
)
from backend.services.project_service import ProjectService


def _resolver(db, settings):
    return ProjectTargetResolver(db, settings)


def test_project_target_uses_selected_default_and_explicit_original_text(
    db,
    user,
    settings,
):
    projects = ProjectService(db, settings)
    alpha = projects.create(
        user,
        name="Alpha",
        project_type="managed",
        root_path=None,
        description=None,
    )
    beta = projects.create(
        user,
        name="Beta",
        project_type="managed",
        root_path=None,
        description=None,
    )
    resolver = _resolver(db, settings)

    default = resolver.resolve(
        user,
        original_text="运行测试并修复失败项",
        selected_project_id=alpha.id,
    )
    assert default.code is ProjectTargetResolutionCode.RESOLVED
    assert default.project_id == alpha.id

    named = resolver.resolve(
        user,
        original_text="在 Beta 项目中运行测试",
        selected_project_id=alpha.id,
    )
    assert named.project_id == beta.id

    by_uuid = resolver.resolve(
        user,
        original_text=f"在项目 {beta.id} 中运行测试",
        selected_project_id=alpha.id,
    )
    assert by_uuid.project_id == beta.id

    by_path = resolver.resolve(
        user,
        original_text=f"在 {beta.root_path} 中运行测试",
        selected_project_id=alpha.id,
    )
    assert by_path.project_id == beta.id
    assert resolver.resolve(
        user,
        original_text="修改 Beta 项目的代码",
        selected_project_id=alpha.id,
    ).project_id == beta.id
    assert resolver.resolve(
        user,
        original_text="运行 Beta 项目的测试",
        selected_project_id=alpha.id,
    ).project_id == beta.id
    assert resolver.resolve(
        user,
        original_text="检查 Alpha 项目",
        selected_project_id=alpha.id,
    ).project_id == alpha.id
    assert resolver.resolve(
        user,
        original_text="比较 Alpha 项目和 Beta 项目的差异",
        selected_project_id=alpha.id,
    ).code is ProjectTargetResolutionCode.AMBIGUOUS
    assert resolver.resolve(
        user,
        original_text="修改 Missing 项目的代码",
        selected_project_id=alpha.id,
    ).code is ProjectTargetResolutionCode.NOT_FOUND
    mixed_unknown = resolver.resolve(
        user,
        original_text="比较 Alpha 项目和 Missing 项目的差异",
        selected_project_id=alpha.id,
    )
    assert not mixed_unknown.resolved
    assert mixed_unknown.code is ProjectTargetResolutionCode.AMBIGUOUS
    for text in (
        "修复 Alpha 和 Missing 项目的问题",
        "比较 Alpha 与 Missing 项目",
        "使用 Alpha 或 Missing 项目",
    ):
        result = resolver.resolve(
            user,
            original_text=text,
            selected_project_id=alpha.id,
        )
        assert not result.resolved
        assert result.code in {
            ProjectTargetResolutionCode.AMBIGUOUS,
            ProjectTargetResolutionCode.NOT_FOUND,
        }
    for text in (
        "修复 Alpha 和测试 项目的问题",
        "修复 Alpha 和检查 项目的问题",
        "Alpha 与测试 项目",
    ):
        result = resolver.resolve(
            user,
            original_text=text,
            selected_project_id=alpha.id,
        )
        assert not result.resolved
        assert result.code in {
            ProjectTargetResolutionCode.AMBIGUOUS,
            ProjectTargetResolutionCode.NOT_FOUND,
        }
    for text in (
        "Alpha 与 Beta 项目",
        "Alpha 和 Beta 项目",
        "Alpha 或 Beta 项目",
    ):
        assert resolver.resolve(
            user,
            original_text=text,
            selected_project_id=alpha.id,
        ).code is ProjectTargetResolutionCode.AMBIGUOUS
    assert resolver.resolve(
        user,
        original_text="Alpha 与 Alpha 项目",
        selected_project_id=beta.id,
    ).project_id == alpha.id
    mixed_path = resolver.resolve(
        user,
        original_text=(
            f"在 Alpha 项目中处理 {alpha.root_path}Unregistered"
        ),
        selected_project_id=alpha.id,
    )
    assert not mixed_path.resolved
    assert mixed_path.code is ProjectTargetResolutionCode.AMBIGUOUS
    assert resolver.resolve(
        user,
        original_text=f"修改 Alpha 项目，项目 UUID {alpha.id}",
        selected_project_id=beta.id,
    ).project_id == alpha.id
    assert resolver.resolve(
        user,
        original_text=f"运行 Beta 项目的测试，路径 {beta.root_path}",
        selected_project_id=alpha.id,
    ).project_id == beta.id
    for text in (
        "修复 Missing 项目的问题",
        "分析 Missing 项目的代码",
        "优化 Missing 项目",
    ):
        assert resolver.resolve(
            user,
            original_text=text,
            selected_project_id=alpha.id,
        ).code is ProjectTargetResolutionCode.NOT_FOUND
    implicit = resolver.resolve(
        user,
        original_text="修复我的项目问题",
        selected_project_id=alpha.id,
    )
    assert implicit.project_id == alpha.id
    assert resolver.resolve(
        user,
        original_text=f"使用项目 {beta.id}",
        selected_project_id=alpha.id,
    ).project_id == beta.id
    assert resolver.resolve(
        user,
        original_text=f"在项目 {beta.id} 中运行测试",
        selected_project_id=alpha.id,
    ).project_id == beta.id
    for text in (
        "修复一个项目的问题",
        "分析一个新的项目",
        "优化某个项目",
        "修复某一个项目的问题",
        "使用任意一个项目",
        "使用其他项目",
        "修复我的项目问题",
    ):
        assert resolver.resolve(
            user,
            original_text=text,
            selected_project_id=alpha.id,
        ).project_id == alpha.id
    quoted_command = resolver.resolve(
        user,
        original_text='运行 "pytest -q" 并修复失败项',
        selected_project_id=alpha.id,
    )
    assert quoted_command.project_id == alpha.id
    ordinary_substring = resolver.resolve(
        user,
        original_text="分析 Alphabet 字符串",
        selected_project_id=alpha.id,
    )
    assert ordinary_substring.project_id == alpha.id

    dmrg = projects.create(
        user,
        name="DMRG",
        project_type="managed",
        root_path=None,
        description=None,
    )
    assert resolver.resolve(
        user,
        original_text="修改 DMRG 项目的代码",
        selected_project_id=alpha.id,
    ).project_id == dmrg.id
    assert resolver.resolve(
        user,
        original_text="修改 DMRG项目组 的代码",
        selected_project_id=alpha.id,
    ).project_id == alpha.id
    db.refresh(alpha)
    assert alpha.id != beta.id


def test_project_name_containing_connector_is_consumed_as_one_name(
    db,
    user,
    settings,
):
    alpha = ProjectService(db, settings).create(
        user,
        name="Alpha",
        project_type="managed",
        root_path=None,
        description=None,
    )
    connector_name = ProjectService(db, settings).create(
        user,
        name="Research 与 Development",
        project_type="managed",
        root_path=None,
        description=None,
    )
    resolver = _resolver(db, settings)
    result = resolver.resolve(
        user,
        original_text="修改 Research 与 Development 项目",
        selected_project_id=alpha.id,
    )
    assert result.project_id == connector_name.id


def test_action_word_can_be_a_real_registered_project_name(
    db,
    user,
    settings,
):
    alpha = ProjectService(db, settings).create(
        user,
        name="Alpha",
        project_type="managed",
        root_path=None,
        description=None,
    )
    test_project = ProjectService(db, settings).create(
        user,
        name="测试",
        project_type="managed",
        root_path=None,
        description=None,
    )
    resolver = _resolver(db, settings)
    assert resolver.resolve(
        user,
        original_text="修改 测试 项目",
        selected_project_id=alpha.id,
    ).project_id == test_project.id
    assert resolver.resolve(
        user,
        original_text="Alpha 与测试 项目",
        selected_project_id=alpha.id,
    ).code is ProjectTargetResolutionCode.AMBIGUOUS


def test_project_target_requires_explicit_or_selected_project(
    db,
    user,
    settings,
):
    resolver = _resolver(db, settings)
    missing = resolver.resolve(
        user,
        original_text="运行测试",
        selected_project_id=None,
    )
    assert missing.code is ProjectTargetResolutionCode.REQUIRED

    project = ProjectService(db, settings).create(
        user,
        name="ArchivedTarget",
        project_type="managed",
        root_path=None,
        description=None,
    )
    ProjectService(db, settings).deactivate(user, project.id)
    archived = resolver.resolve(
        user,
        original_text="在 ArchivedTarget 项目中运行测试",
        selected_project_id=None,
    )
    assert archived.code is ProjectTargetResolutionCode.INACTIVE


def test_project_target_rejects_ambiguous_paths_and_unavailable_root(
    db,
    user,
    settings,
):
    projects = ProjectService(db, settings)
    parent = projects.create(
        user,
        name="Parent",
        project_type="managed",
        root_path=None,
        description=None,
    )
    child = projects.create(
        user,
        name="Child",
        project_type="managed",
        root_path=None,
        description=None,
    )
    resolver = _resolver(db, settings)
    ambiguous = resolver.resolve(
        user,
        original_text=f"从 {parent.id} 到 {child.id} 运行测试",
        selected_project_id=parent.id,
    )
    assert ambiguous.code is ProjectTargetResolutionCode.AMBIGUOUS

    from pathlib import Path

    Path(parent.root_path).rmdir()
    missing = resolver.resolve(
        user,
        original_text="运行测试",
        selected_project_id=parent.id,
    )
    assert missing.code is ProjectTargetResolutionCode.UNAVAILABLE


def test_project_target_path_tokens_require_complete_normalized_match(
    db,
    user,
    settings,
    project_roots,
):
    allow, _existing, managed = project_roots
    parent_root = allow / "ProjectFoo"
    child_root = parent_root / "Child"
    parent_root.mkdir()
    child_root.mkdir()
    projects = ProjectService(db, settings)
    foo = projects.create(
        user,
        name="Foo",
        project_type="mapped",
        root_path=str(parent_root),
        description=None,
    )
    foo2_path = allow / "Foo2"
    foo2_path.mkdir()
    foo2 = projects.create(
        user,
        name="Foo2",
        project_type="mapped",
        root_path=str(foo2_path),
        description=None,
    )
    child = projects.create(
        user,
        name="Child",
        project_type="mapped",
        root_path=str(child_root),
        description=None,
    )
    resolver = _resolver(db, settings)

    unregistered_prefix = resolver.resolve(
        user,
        original_text=f"在 {parent_root}bar 中运行测试",
        selected_project_id=foo2.id,
    )
    assert unregistered_prefix.code is ProjectTargetResolutionCode.NOT_FOUND
    unregistered_suffix = resolver.resolve(
        user,
        original_text=f"在 {parent_root}2 中运行测试",
        selected_project_id=foo2.id,
    )
    assert unregistered_suffix.code is ProjectTargetResolutionCode.NOT_FOUND
    exact = resolver.resolve(
        user,
        original_text=f"在 {parent_root} 中运行测试",
        selected_project_id=foo2.id,
    )
    assert exact.project_id == foo.id
    forward_slash = str(parent_root).replace("\\", "/")
    assert resolver.resolve(
        user,
        original_text=f"RUN {forward_slash}",
        selected_project_id=foo2.id,
    ).project_id == foo.id
    assert resolver.resolve(
        user,
        original_text=f"RUN {str(parent_root).upper()}",
        selected_project_id=foo2.id,
    ).project_id == foo.id
    child_only = resolver.resolve(
        user,
        original_text=f"在 {child_root} 中运行测试",
        selected_project_id=foo2.id,
    )
    assert child_only.project_id == child.id
    for text in (
        f"RUN {parent_root},",
        f"RUN {parent_root}.",
        f"RUN {parent_root}!",
        f"RUN {parent_root}?",
        f"RUN {parent_root}:",
        f"RUN ({parent_root})",
    ):
        assert resolver.resolve(
            user,
            original_text=text,
            selected_project_id=foo2.id,
        ).project_id == foo.id
    quoted = resolver.resolve(
        user,
        original_text=f'RUN "{parent_root}".',
        selected_project_id=foo2.id,
    )
    assert quoted.project_id == foo.id


def test_unquoted_paths_with_spaces_are_complete_and_fail_closed(
    db,
    user,
    settings,
    project_roots,
):
    allow, _existing, _managed = project_roots
    my_root = allow / "My"
    full_root = allow / "My Project"
    my_root.mkdir()
    full_root.mkdir()
    projects = ProjectService(db, settings)
    my = projects.create(
        user,
        name="My",
        project_type="mapped",
        root_path=str(my_root),
        description=None,
    )
    full = projects.create(
        user,
        name="My Project",
        project_type="mapped",
        root_path=str(full_root),
        description=None,
    )
    resolver = _resolver(db, settings)
    explicit = resolver.resolve(
        user,
        original_text=f"在 {full_root} 中运行测试",
        selected_project_id=my.id,
    )
    assert explicit.project_id == full.id
    quoted = resolver.resolve(
        user,
        original_text=f'使用 "{full_root}" 运行测试',
        selected_project_id=my.id,
    )
    assert quoted.project_id == full.id

    # Remove the full Project from the Owner's active set while leaving the
    # prefix Project registered. The longer unquoted path must not select My.
    ProjectService(db, settings).deactivate(user, full.id)
    unknown_longer = resolver.resolve(
        user,
        original_text=f"在 {full_root} 中运行测试",
        selected_project_id=my.id,
    )
    assert unknown_longer.code is ProjectTargetResolutionCode.INACTIVE
    unregistered = allow / "My Unregistered"
    unregistered.mkdir()
    assert resolver.resolve(
        user,
        original_text=f"在 {unregistered} 中运行测试",
        selected_project_id=my.id,
    ).code is ProjectTargetResolutionCode.NOT_FOUND
