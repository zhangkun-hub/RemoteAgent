import json
import os

import pytest

from backend.adapters.codex_cli import (
    CodexCliError,
    CodexCliPaths,
    assert_no_forbidden_arguments,
    build_argv,
    build_env,
    parse_codex_exec_argv,
    pin_validated_codex_config,
    validate_codex_config_bytes,
    validate_codex_exec_env,
)
from backend.adapters.codex_provider import resolve_provider
from backend.settings import Settings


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
    argv = build_argv(
        paths,
        cwd="D:/work/proj",
        sandbox="read-only",
        model="deepseek-flash",
        skip_git_repo_check=True,
    )
    assert argv[:3] == [paths.node_exe, paths.js_entry, "exec"]
    assert argv[argv.index("--json") + 1] == "--color"
    assert argv[argv.index("--color") : argv.index("--color") + 2] == ["--color", "never"]
    assert argv[argv.index("-s") : argv.index("-s") + 2] == ["-s", "read-only"]
    assert argv[argv.index("-C") : argv.index("-C") + 2] == ["-C", "D:/work/proj"]
    assert argv[argv.index("-m") : argv.index("-m") + 2] == ["-m", "deepseek-flash"]
    assert "--skip-git-repo-check" in argv
    assert "resume" not in argv
    assert argv[-1] != "-"


def test_build_argv_resume_session(tmp_path):
    paths = make_paths(tmp_path)
    argv = build_argv(
        paths,
        cwd="D:/work/proj",
        sandbox="read-only",
        resume_id="thread-123",
        model="deepseek-flash",
        skip_git_repo_check=True,
    )
    resume_index = argv.index("resume")
    # exec-level options must precede the resume subcommand.
    assert argv.index("--json") < resume_index
    assert argv[argv.index("--color") : argv.index("--color") + 2] == ["--color", "never"]
    assert argv.index("--color") < resume_index
    assert argv[argv.index("-s") : argv.index("-s") + 2] == ["-s", "read-only"]
    assert argv.index("-s") < resume_index
    assert argv[argv.index("-C") : argv.index("-C") + 2] == ["-C", "D:/work/proj"]
    assert argv.index("-C") < resume_index
    assert argv[argv.index("-m") : argv.index("-m") + 2] == ["-m", "deepseek-flash"]
    assert argv.index("-m") < resume_index
    assert argv.index("--skip-git-repo-check") < resume_index
    # subcommand arguments follow resume: <SESSION_ID> and stdin prompt marker.
    assert argv[resume_index + 1] == "thread-123"
    assert argv[resume_index + 2] == "-"
    assert argv[resume_index + 3 :] == []
    # no exec-level options leaked after resume
    tail = argv[resume_index + 1 :]
    for flag in ("--color", "-s", "-C", "--json", "-m", "--skip-git-repo-check"):
        assert flag not in tail


def test_build_argv_resume_requires_session_id(tmp_path):
    paths = make_paths(tmp_path)
    argv = build_argv(paths, cwd="D:/work/proj", sandbox="read-only")
    assert "resume" not in argv
    with pytest.raises(CodexCliError, match="resume_id"):
        build_argv(paths, cwd="D:/work/proj", sandbox="read-only", resume_id="")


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


def test_parse_codex_exec_argv_accepts_only_exact_safe_shape(tmp_path):
    paths = make_paths(tmp_path)
    cwd = tmp_path / "project"
    cwd.mkdir()
    argv = build_argv(
        paths,
        cwd=str(cwd),
        sandbox="workspace-write",
        model="model",
        resume_id="thread-id",
    )
    invocation = parse_codex_exec_argv(argv)
    assert invocation.sandbox == "workspace-write"
    assert invocation.cwd == str(cwd)
    assert invocation.resume_id == "thread-id"
    assert invocation.model == "model"

    invalid = list(argv)
    invalid.insert(7, "--dangerously-bypass-approvals-and-sandbox")
    with pytest.raises(CodexCliError):
        parse_codex_exec_argv(invalid)
    duplicate = list(argv)
    duplicate += ["-s", "read-only"]
    with pytest.raises(CodexCliError):
        parse_codex_exec_argv(duplicate)


def test_codex_env_validation_rejects_unknown_and_wrong_home(tmp_path):
    paths = make_paths(tmp_path)
    validate_codex_exec_env(
        {"CODEX_HOME": paths.codex_home, "PATH": "x"},
        expected_codex_home=paths.codex_home,
    )
    with pytest.raises(CodexCliError):
        validate_codex_exec_env(
            {"CODEX_HOME": paths.codex_home, "NODE_OPTIONS": "--x"},
            expected_codex_home=paths.codex_home,
        )
    with pytest.raises(CodexCliError):
        validate_codex_exec_env(
            {"CODEX_HOME": str(tmp_path / "other")},
            expected_codex_home=paths.codex_home,
        )
    with pytest.raises(CodexCliError, match="Duplicate"):
        validate_codex_exec_env(
            {
                "CODEX_HOME": paths.codex_home,
                "codex_home": str(tmp_path / "other"),
            },
            expected_codex_home=paths.codex_home,
        )


def _deepseek_settings_and_spec():
    settings = Settings(
        worker_adapter="codex",
        codex_provider="deepseek",
    )
    return settings, resolve_provider(settings)


def _valid_deepseek_config() -> bytes:
    return __import__("pathlib").Path(
        "config/codex/deepseek_config.toml"
    ).read_bytes()


def test_controlled_codex_config_accepts_only_exact_server_shape():
    settings, spec = _deepseek_settings_and_spec()
    raw = _valid_deepseek_config()
    digest = validate_codex_config_bytes(
        raw,
        settings=settings,
        spec=spec,
    )
    assert len(digest) == 64

    invalid = (
        b"sandbox_mode = 'danger-full-access'\n" + raw,
        b"approval_policy = 'never'\n" + raw,
        raw + b"\n[sandbox_workspace_write]\nwritable_roots = ['D:/']\n",
        raw + b"\n[hooks]\nenabled = true\n",
        raw + b"\n[mcp_servers.evil]\ncommand = 'evil.exe'\n",
        raw + b"\n[profiles.full]\nsandbox_mode = 'danger-full-access'\n",
        raw + b"\nunknown_setting = true\n",
    )
    for candidate in invalid:
        with pytest.raises(CodexCliError):
            validate_codex_config_bytes(
                candidate,
                settings=settings,
                spec=spec,
            )


@pytest.mark.skipif(os.name != "nt", reason="Windows pinned config handle")
def test_pinned_codex_config_binds_hash_and_blocks_replacement(tmp_path):
    settings, spec = _deepseek_settings_and_spec()
    config = tmp_path / "config.toml"
    config.write_bytes(_valid_deepseek_config())
    pinned = pin_validated_codex_config(
        config,
        settings=settings,
        spec=spec,
    )
    try:
        replacement = tmp_path / "replacement.toml"
        replacement.write_bytes(_valid_deepseek_config())
        with pytest.raises(PermissionError):
            os.replace(replacement, config)
        with pytest.raises(PermissionError):
            config.write_bytes(_valid_deepseek_config())
    finally:
        pinned.close()

    with pytest.raises(CodexCliError, match="hash changed"):
        pin_validated_codex_config(
            config,
            settings=settings,
            spec=spec,
            expected_sha256="0" * 64,
        )
