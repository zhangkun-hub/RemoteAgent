from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import subprocess
import sys
import threading
from uuid import uuid4

import pytest

from backend.services.conversation_workspace_service import (
    ConversationWorkspaceService,
)
from backend.services.errors import DomainError
from backend.settings import Settings


def _service(root):
    return ConversationWorkspaceService(
        Settings(conversation_workspace_root=str(root))
    )


def test_workspace_create_is_git_repo_and_repeat_is_idempotent(tmp_path):
    root = tmp_path / "workspaces"
    service = _service(root)
    conversation_id = uuid4()

    first = service.ensure_workspace(conversation_id)
    second = service.ensure_workspace(conversation_id)

    assert first == second
    assert first == (root / str(conversation_id)).resolve()
    assert (first / ".git").is_dir()
    assert subprocess.run(
        ["git", "rev-parse", "--is-inside-work-tree"],
        cwd=first,
        capture_output=True,
        check=False,
    ).stdout.strip().lower() == b"true"
    marker = (
        root
        / ".remoteagent-workspace-markers"
        / f"{conversation_id}.json"
    )
    assert marker.is_file()
    assert first not in marker.parents
    payload = json.loads(marker.read_text(encoding="utf-8"))
    assert payload["version"] == 1
    assert payload["conversation_id"] == str(conversation_id)
    assert payload["workspace_root"] == str(first)
    assert len(payload["directory_identity"]) == 2
    assert all(
        type(item) is int for item in payload["directory_identity"]
    )


def test_different_conversations_have_isolated_workspaces(tmp_path):
    service = _service(tmp_path / "workspaces")
    first = service.ensure_workspace(uuid4())
    second = service.ensure_workspace(uuid4())

    assert first != second
    assert first.parent == second.parent
    assert first.name != second.name


def test_concurrent_workspace_creation_reuses_one_directory(tmp_path):
    root = tmp_path / "workspaces"
    conversation_id = uuid4()
    barrier = threading.Barrier(4)

    def ensure(_index):
        barrier.wait(timeout=5)
        return str(_service(root).ensure_workspace(conversation_id))

    with ThreadPoolExecutor(max_workers=4) as pool:
        paths = list(pool.map(ensure, range(4)))

    assert len(set(os.path.normcase(path) for path in paths)) == 1
    workspace = (root / str(conversation_id)).resolve()
    assert workspace.is_dir()
    assert (workspace / ".git").is_dir()


@pytest.mark.skipif(os.name != "nt", reason="named mutex is Windows-specific")
def test_cross_process_workspace_creation_is_idempotent(tmp_path):
    root = tmp_path / "workspaces"
    conversation_id = str(uuid4())
    script = (
        "import sys;"
        "from backend.services.conversation_workspace_service import "
        "ConversationWorkspaceService;"
        "from backend.settings import Settings;"
        "print(ConversationWorkspaceService("
        "Settings(conversation_workspace_root=sys.argv[1])"
        ").ensure_workspace(sys.argv[2]))"
    )
    processes = [
        subprocess.Popen(
            [sys.executable, "-c", script, str(root), conversation_id],
            cwd=str(Path(__file__).resolve().parents[1]),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        for _index in range(3)
    ]
    outputs = []
    try:
        for process in processes:
            stdout, stderr = process.communicate(timeout=30)
            assert process.returncode == 0, stderr
            outputs.append(os.path.normcase(stdout.strip()))
    finally:
        for process in processes:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=5)

    assert len(set(outputs)) == 1
    workspace = (root / conversation_id).resolve()
    assert (workspace / ".git").is_dir()


def test_workspace_rejects_non_uuid_traversal(tmp_path):
    root = tmp_path / "workspaces"
    with pytest.raises(DomainError) as error:
        _service(root).ensure_workspace("../outside")
    assert error.value.status_code == 422
    assert not (tmp_path / "outside").exists()


@pytest.mark.skipif(os.name != "nt", reason="junction creation requires Windows")
def test_workspace_rejects_existing_junction_without_removing_it(tmp_path):
    root = tmp_path / "workspaces"
    root.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    marker = outside / "keep.txt"
    marker.write_text("do not delete", encoding="utf-8")
    conversation_id = uuid4()
    junction = root / str(conversation_id)
    subprocess.run(
        ["cmd", "/c", "mklink", "/J", str(junction), str(outside)],
        check=True,
        capture_output=True,
    )
    try:
        with pytest.raises(DomainError) as error:
            _service(root).ensure_workspace(conversation_id)
        assert error.value.status_code == 503
        assert error.value.detail == "workspace_unavailable"
        assert marker.read_text(encoding="utf-8") == "do not delete"
        assert junction.exists()
    finally:
        if junction.exists():
            junction.rmdir()


@pytest.mark.skipif(os.name != "nt", reason="junction creation requires Windows")
def test_workspace_rejects_junction_even_when_target_is_inside_root(tmp_path):
    root = tmp_path / "workspaces"
    service = _service(root)
    real_workspace = service.ensure_workspace(uuid4())
    conversation_id = uuid4()
    junction = root / str(conversation_id)
    subprocess.run(
        ["cmd", "/c", "mklink", "/J", str(junction), str(real_workspace)],
        check=True,
        capture_output=True,
    )
    try:
        with pytest.raises(DomainError) as error:
            service.ensure_workspace(conversation_id)
        assert error.value.status_code == 503
        assert (real_workspace / ".git").is_dir()
        assert junction.exists()
    finally:
        if junction.exists():
            junction.rmdir()


@pytest.mark.parametrize(
    "configured_root",
    ["application", "application_child", "application_ancestor"],
)
def test_workspace_rejects_remoteagent_root_descendants_and_ancestors(
    tmp_path,
    configured_root,
):
    application = tmp_path / "application"
    application.mkdir()
    service = _service(tmp_path)
    service.remote_agent_root = application
    if configured_root == "application":
        root = application
    elif configured_root == "application_child":
        root = application / "data" / "workspaces"
    else:
        root = tmp_path
    service.settings = Settings(
        conversation_workspace_root=str(root)
    )
    conversation_id = uuid4()

    with pytest.raises(DomainError) as error:
        service.ensure_workspace(conversation_id)
    assert error.value.status_code == 503
    assert error.value.detail == "workspace_unavailable"
    assert not (root / str(conversation_id)).exists()


def test_existing_workspace_without_git_is_not_initialized_or_deleted(tmp_path):
    root = tmp_path / "workspaces"
    root.mkdir()
    conversation_id = uuid4()
    target = root / str(conversation_id)
    target.mkdir()
    marker = target / "user.txt"
    marker.write_text("user data", encoding="utf-8")

    with pytest.raises(DomainError) as error:
        _service(root).ensure_workspace(conversation_id)
    assert error.value.status_code == 503
    assert marker.read_text(encoding="utf-8") == "user data"
    assert not (target / ".git").exists()


def test_existing_empty_directory_without_git_is_fail_closed(tmp_path):
    root = tmp_path / "workspaces"
    root.mkdir()
    conversation_id = uuid4()
    target = root / str(conversation_id)
    target.mkdir()

    with pytest.raises(DomainError) as error:
        _service(root).ensure_workspace(conversation_id)
    assert error.value.status_code == 503
    assert target.is_dir()
    assert not (target / ".git").exists()


@pytest.mark.parametrize(
    "mutation",
    [
        "missing",
        "conversation",
        "workspace",
        "identity",
        "corrupt",
        "version",
    ],
)
def test_existing_workspace_requires_matching_valid_marker(
    tmp_path,
    mutation,
):
    root = tmp_path / "workspaces"
    service = _service(root)
    conversation_id = uuid4()
    workspace = service.ensure_workspace(conversation_id)
    marker = (
        root
        / ".remoteagent-workspace-markers"
        / f"{conversation_id}.json"
    )
    if mutation == "missing":
        marker.unlink()
    else:
        payload = json.loads(marker.read_text(encoding="utf-8"))
        if mutation == "conversation":
            payload["conversation_id"] = str(uuid4())
            marker.write_text(json.dumps(payload), encoding="utf-8")
        elif mutation == "workspace":
            payload["workspace_root"] = str(
                tmp_path / "different-workspace"
            )
            marker.write_text(json.dumps(payload), encoding="utf-8")
        elif mutation == "identity":
            payload["directory_identity"][0] += 1
            marker.write_text(json.dumps(payload), encoding="utf-8")
        elif mutation == "corrupt":
            marker.write_text("{not-json", encoding="utf-8")
        else:
            payload["version"] = 2
            marker.write_text(json.dumps(payload), encoding="utf-8")

    with pytest.raises(DomainError) as error:
        service.validate_existing_workspace(workspace, conversation_id)
    assert error.value.status_code == 503
    assert error.value.detail == "workspace_unavailable"
    assert (workspace / ".git").is_dir()


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("core.fsmonitor", "cmd /c exit 0"),
        ("core.hooksPath", "untrusted-hooks"),
    ],
)
def test_external_empty_git_repo_is_rejected_before_git_runs(
    tmp_path,
    monkeypatch,
    key,
    value,
):
    root = tmp_path / "workspaces"
    root.mkdir()
    conversation_id = uuid4()
    target = root / str(conversation_id)
    target.mkdir()
    subprocess.run(
        ["git", "-C", str(target), "init", "--quiet"],
        check=True,
        capture_output=True,
    )
    subprocess.run(
        ["git", "-C", str(target), "config", key, value],
        check=True,
        capture_output=True,
    )
    service = _service(root)
    called = []

    def unexpected_git(*args, **kwargs):
        called.append((args, kwargs))
        raise AssertionError("Git ran for an unmarked workspace")

    monkeypatch.setattr(service, "_git", unexpected_git)
    with pytest.raises(DomainError) as error:
        service.ensure_workspace(conversation_id)
    assert error.value.status_code == 503
    assert called == []
    assert (target / ".git").is_dir()


def test_git_environment_redirection_is_ignored(tmp_path, monkeypatch):
    root = tmp_path / "workspaces"
    conversation_id = uuid4()
    redirected = tmp_path / "redirected.git"
    monkeypatch.setenv("GIT_DIR", str(redirected))
    monkeypatch.setenv("GIT_WORK_TREE", str(tmp_path / "redirected-work"))
    monkeypatch.setenv("GIT_INDEX_FILE", str(tmp_path / "redirected.index"))
    monkeypatch.setenv("GIT_OBJECT_DIRECTORY", str(tmp_path / "objects"))
    monkeypatch.setenv("GIT_CONFIG_COUNT", "1")
    monkeypatch.setenv("GIT_CONFIG_KEY_0", "core.hooksPath")
    monkeypatch.setenv("GIT_CONFIG_VALUE_0", str(tmp_path / "hooks"))

    workspace = _service(root).ensure_workspace(conversation_id)

    assert workspace == (root / str(conversation_id)).resolve()
    assert (workspace / ".git").is_dir()
    assert not redirected.exists()
    assert not (tmp_path / "redirected-work").exists()
    assert not (tmp_path / "objects").exists()


def test_git_init_failure_leaves_unmarked_workspace_fail_closed(
    tmp_path,
    monkeypatch,
):
    root = tmp_path / "workspaces"
    conversation_id = uuid4()
    service = _service(root)
    real_git = service._git

    def fail_init(target, *args, lease):
        if args and args[0] == "init":
            return subprocess.CompletedProcess(
                ["git", *args],
                1,
                stdout=b"",
                stderr=b"failed",
            )
        return real_git(target, *args, lease=lease)

    monkeypatch.setattr(service, "_git", fail_init)
    with pytest.raises(DomainError) as error:
        service.ensure_workspace(conversation_id)
    assert error.value.status_code == 503
    target = root / str(conversation_id)
    marker = (
        root
        / ".remoteagent-workspace-markers"
        / f"{conversation_id}.json"
    )
    assert target.is_dir()
    assert not marker.exists()

    with pytest.raises(DomainError):
        _service(root).ensure_workspace(conversation_id)
    assert not marker.exists()


def test_marker_write_failure_does_not_allow_untrusted_retry(
    tmp_path,
    monkeypatch,
):
    root = tmp_path / "workspaces"
    conversation_id = uuid4()
    service = _service(root)

    def fail_marker(*args, **kwargs):
        raise DomainError(503, "workspace_unavailable")

    monkeypatch.setattr(service, "_create_marker", fail_marker)
    with pytest.raises(DomainError):
        service.ensure_workspace(conversation_id)
    target = root / str(conversation_id)
    marker = (
        root
        / ".remoteagent-workspace-markers"
        / f"{conversation_id}.json"
    )
    assert (target / ".git").is_dir()
    assert not marker.exists()

    with pytest.raises(DomainError):
        _service(root).ensure_workspace(conversation_id)
    assert (target / ".git").is_dir()
    assert not marker.exists()


@pytest.mark.skipif(os.name != "nt", reason="Windows directory leases")
def test_workspace_lease_blocks_rename_delete_and_releases_on_exception(
    tmp_path,
):
    root = tmp_path / "workspaces"
    conversation_id = uuid4()
    service = _service(root)
    workspace = service.ensure_workspace(conversation_id)
    renamed = workspace.with_name(str(uuid4()))

    with pytest.raises(RuntimeError):
        with service.acquire_existing_workspace(
            workspace,
            conversation_id,
        ) as lease:
            lease.assert_current()
            with pytest.raises(OSError):
                os.rmdir(workspace)
            with pytest.raises(OSError):
                workspace.rename(renamed)
            subprocess.run(
                [sys.executable, "-c", "pass"],
                cwd=workspace,
                check=True,
            )
            probe = workspace / "during-lease.txt"
            probe.write_text("ok", encoding="utf-8")
            probe.unlink()
            raise RuntimeError("simulated caller failure")

    workspace.rename(renamed)
    assert renamed.is_dir()


@pytest.mark.skipif(os.name != "nt", reason="Windows directory leases")
def test_git_validation_runs_while_directory_protection_is_active(
    tmp_path,
    monkeypatch,
):
    root = tmp_path / "workspaces"
    conversation_id = uuid4()
    service = _service(root)
    workspace = service.ensure_workspace(conversation_id)
    real_git = service._git
    blocked = []

    def probing_git(target, *args, lease):
        try:
            os.rmdir(target)
        except OSError:
            blocked.append(True)
        else:
            blocked.append(False)
        return real_git(target, *args, lease=lease)

    monkeypatch.setattr(service, "_git", probing_git)
    with service.acquire_existing_workspace(
        workspace,
        conversation_id,
    ):
        pass
    assert blocked
    assert all(blocked)


def test_acquire_failure_releases_directory_handles(
    tmp_path,
    monkeypatch,
):
    root = tmp_path / "workspaces"
    conversation_id = uuid4()
    service = _service(root)
    workspace = service.ensure_workspace(conversation_id)

    def fail_git_validation(*args, **kwargs):
        raise DomainError(503, "workspace_unavailable")

    monkeypatch.setattr(
        service,
        "_assert_git_workspace",
        fail_git_validation,
    )
    with pytest.raises(DomainError):
        service.acquire_existing_workspace(
            workspace,
            conversation_id,
        )
    renamed = workspace.with_name("released-after-failure")
    workspace.rename(renamed)
    assert renamed.is_dir()


def test_multiple_consumers_can_pin_same_workspace(tmp_path):
    root = tmp_path / "workspaces"
    conversation_id = uuid4()
    workspace = _service(root).ensure_workspace(conversation_id)
    barrier = threading.Barrier(4)

    def use_workspace(_index):
        service = _service(root)
        with service.acquire_existing_workspace(
            workspace,
            conversation_id,
        ) as lease:
            barrier.wait(timeout=5)
            lease.assert_current()
            return str(lease.target_path)

    with ThreadPoolExecutor(max_workers=4) as pool:
        paths = list(pool.map(use_workspace, range(4)))
    assert len(set(os.path.normcase(path) for path in paths)) == 1


def test_directory_handle_open_failure_is_fail_closed(
    tmp_path,
    monkeypatch,
):
    from backend.services import workspace_directory_guard

    def fail_pin(*args, **kwargs):
        raise workspace_directory_guard.DirectoryGuardError(
            "simulated handle failure"
        )

    monkeypatch.setattr(
        workspace_directory_guard,
        "pin_directory",
        fail_pin,
    )
    conversation_id = uuid4()
    root = tmp_path / "workspaces"
    with pytest.raises(DomainError) as error:
        _service(root).ensure_workspace(conversation_id)
    assert error.value.status_code == 503
    assert not (root / str(conversation_id)).exists()
