import json
import os

import pytest

from backend.adapters.codex_cli import (
    CodexCliError,
    CodexCliPaths,
    assert_no_forbidden_arguments,
    build_argv,
    build_env,
)


def make_paths(tmp_path, version="0.148.0", template_content="# template\n"):
    node = tmp_path / "node" / "node.exe"
    node.parent.mkdir(parents=True)
    node.write_text("fake")
    codex_dir = tmp_path / "node_modules" / "@openai" / "codex"
    (codex_dir / "bin").mkdir(parents=True)
    js = codex_dir / "bin" / "codex.js"
    js.write_text("// fake")
    (codex_dir / "package.json").write_text(json.dumps({"version": version}))
    home = tmp_path / "CODEX_HOME"
    template = tmp_path / "codex-config-template.toml"
    template.write_text(template_content)
    return CodexCliPaths(str(node), str(js), str(home), "0.148.0", str(template))


def test_paths_validate_and_read_version(tmp_path):
    paths = make_paths(tmp_path)
    paths.validate(root=tmp_path)
    assert paths.read_package_version() == "0.148.0"
    paths.verify_version()


def test_paths_reject_missing_node(tmp_path):
    paths = make_paths(tmp_path)
    missing = CodexCliPaths(str(tmp_path / "missing.exe"), paths.js_entry, paths.codex_home, "0.148.0")
    with pytest.raises(CodexCliError, match="node_exe"):
        missing.validate(root=tmp_path)


def test_version_mismatch_is_rejected(tmp_path):
    paths = make_paths(tmp_path, version="0.178.0-alpha.5")
    paths.validate(root=tmp_path)
    with pytest.raises(CodexCliError, match="mismatch"):
        paths.verify_version()


def test_build_argv_new_session(tmp_path):
    paths = make_paths(tmp_path)
    argv = build_argv(paths, cwd="D:/work/proj", sandbox="read-only")
    assert argv[0] == paths.node_exe
    assert argv[1] == paths.js_entry
    assert "exec" in argv
    assert "--json" in argv
    assert "resume" not in argv
    assert ["-s", "read-only"] == argv[argv.index("-s") : argv.index("-s") + 2]
    assert ["-C", "D:/work/proj"] == argv[argv.index("-C") : argv.index("-C") + 2]


def test_build_argv_resume_session(tmp_path):
    paths = make_paths(tmp_path)
    argv = build_argv(paths, cwd="D:/work/proj", sandbox="workspace-write", resume_id="thread-123")
    assert argv[argv.index("exec") + 1] == "resume"
    assert "thread-123" in argv


def test_build_argv_rejects_unsafe_sandbox(tmp_path):
    paths = make_paths(tmp_path)
    with pytest.raises(CodexCliError, match="sandbox"):
        build_argv(paths, cwd="D:/work/proj", sandbox="danger-full-access")


def test_build_argv_never_contains_forbidden_arguments(tmp_path):
    paths = make_paths(tmp_path)
    argv = build_argv(paths, cwd="D:/work/proj", sandbox="read-only")
    assert_no_forbidden_arguments(argv)
    assert "--dangerously-bypass-approvals-and-sandbox" not in argv
    assert "--approve-for-me" not in argv
    assert "--add-dir" not in argv
    assert "--ephemeral" not in argv


def test_build_env_isolates_codex_home_and_drops_credentials(tmp_path, monkeypatch):
    monkeypatch.setenv("PATH", "C:/Windows")
    monkeypatch.setenv("CODEX_API_KEY", "secret")
    monkeypatch.setenv("CODEX_HOME", "C:/Users/x/.codex")
    paths = make_paths(tmp_path)
    env = build_env(paths)
    assert env["CODEX_HOME"] == paths.codex_home
    assert "CODEX_API_KEY" not in env
    assert "PATH" in env


@pytest.mark.skipif(os.name != "nt", reason="SystemDrive/LOCALAPPDATA are Windows-only")
def test_build_env_forwards_systemdrive_and_localappdata(tmp_path, monkeypatch):
    monkeypatch.setenv("SystemDrive", "C:")
    monkeypatch.setenv("LOCALAPPDATA", "C:\\Users\\Test\\AppData\\Local")
    paths = make_paths(tmp_path)
    env = build_env(paths)
    assert env["SystemDrive"] == "C:"
    assert env["LOCALAPPDATA"] == "C:\\Users\\Test\\AppData\\Local"


@pytest.mark.skipif(os.name != "nt", reason="SystemDrive is Windows-only")
def test_build_env_rejects_missing_systemdrive(tmp_path, monkeypatch):
    monkeypatch.delenv("SystemDrive", raising=False)
    with pytest.raises(CodexCliError, match="SystemDrive"):
        build_env(make_paths(tmp_path))


@pytest.mark.skipif(os.name != "nt", reason="LOCALAPPDATA is Windows-only")
def test_build_env_rejects_missing_localappdata(tmp_path, monkeypatch):
    monkeypatch.delenv("LOCALAPPDATA", raising=False)
    with pytest.raises(CodexCliError, match="LOCALAPPDATA"):
        build_env(make_paths(tmp_path))


@pytest.mark.skipif(os.name != "nt", reason="SystemDrive is Windows-only")
def test_build_env_rejects_invalid_systemdrive(tmp_path, monkeypatch):
    monkeypatch.setenv("SystemDrive", "XYZ")
    with pytest.raises(CodexCliError, match="SystemDrive"):
        build_env(make_paths(tmp_path))


def test_build_env_preserves_credential_isolation(tmp_path, monkeypatch):
    monkeypatch.setenv("CODEX_API_KEY", "secret-codex")
    monkeypatch.setenv("OPENAI_API_KEY", "secret-openai")
    monkeypatch.setenv("DEEPSEEK_API_KEY", "secret-deepseek")
    paths = make_paths(tmp_path)
    env = build_env(paths)
    assert env["CODEX_HOME"] == paths.codex_home
    assert "CODEX_API_KEY" not in env
    assert "OPENAI_API_KEY" not in env
    # DeepSeek API Key is injected later by the Provider credential store, not whitelisted.
    assert "DEEPSEEK_API_KEY" not in env


def test_validate_deploys_static_template_once(tmp_path):
    paths = make_paths(tmp_path, template_content="deployed\n")
    paths.validate(root=tmp_path)
    target = tmp_path / "CODEX_HOME" / "config.toml"
    assert target.read_text(encoding="utf-8") == "deployed\n"
    # Idempotent: re-running must not change the deployed file.
    paths.validate(root=tmp_path)
    assert target.read_text(encoding="utf-8") == "deployed\n"


def test_validate_does_not_overwrite_existing_runtime_config(tmp_path):
    paths = make_paths(tmp_path)
    home = tmp_path / "CODEX_HOME"
    home.mkdir(parents=True)
    (home / "config.toml").write_text("existing runtime config", encoding="utf-8")
    paths.validate(root=tmp_path)
    assert (home / "config.toml").read_text(encoding="utf-8") == "existing runtime config"


def test_validate_rejects_home_outside_root(tmp_path):
    paths = make_paths(tmp_path)
    outside = CodexCliPaths(
        paths.node_exe,
        paths.js_entry,
        str(tmp_path / "elsewhere" / "codex_home"),
        "0.148.0",
        paths.config_template,
    )
    with pytest.raises(CodexCliError, match="root"):
        outside.validate(root=tmp_path / "allowed")


def test_default_codex_home_is_runtime_data_dir():
    from backend.settings import Settings

    settings = Settings()
    assert settings.codex_home == "D:/RemoteAgent/data/codex_home"
    assert settings.codex_config_template == "D:/RemoteAgent/config/codex/config.toml"
