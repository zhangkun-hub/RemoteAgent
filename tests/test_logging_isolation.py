from __future__ import annotations

import json
import logging
import os
import subprocess
import sys
from contextlib import contextmanager
from logging.handlers import RotatingFileHandler
from pathlib import Path

import pytest

import backend.settings as settings_module
from backend.logging_config import (
    DEFAULT_LOG_PATH,
    PID_PLACEHOLDER,
    SecretRedactionFilter,
    configure_logging,
    resolve_log_path,
)
from backend.settings import Settings, get_settings


PROJECT_ROOT = Path(__file__).resolve().parents[1]
LOG_FORMAT = "%(asctime)s %(levelname)s %(name)s: %(message)s"


@contextmanager
def isolated_root_logger():
    root_logger = logging.getLogger()
    original_handlers = list(root_logger.handlers)
    original_level = root_logger.level
    root_logger.handlers.clear()
    try:
        yield root_logger
    finally:
        for handler in list(root_logger.handlers):
            if handler not in original_handlers:
                root_logger.removeHandler(handler)
                handler.close()
        root_logger.handlers.clear()
        root_logger.handlers.extend(original_handlers)
        root_logger.setLevel(original_level)


def test_settings_log_file_defaults_to_none_and_reads_environment(monkeypatch):
    monkeypatch.delenv("REMOTE_AGENT_LOG_FILE", raising=False)
    default_settings = Settings(_env_file=None)
    assert default_settings.log_file is None
    assert default_settings.app_env == "development"

    template = str(Path("C:/temp") / f"remote_agent-{PID_PLACEHOLDER}.log")
    monkeypatch.setenv("REMOTE_AGENT_LOG_FILE", template)
    configured = Settings(_env_file=None)
    assert configured.log_file == template
    assert PID_PLACEHOLDER in configured.log_file
    assert configured.auth_cookie_name == "remoteagent_session"


def test_resolve_log_path_preserves_default_without_creating_handler(monkeypatch):
    monkeypatch.setattr(
        settings_module,
        "get_settings",
        lambda: Settings(_env_file=None, log_file=None),
    )

    assert resolve_log_path() == DEFAULT_LOG_PATH
    assert DEFAULT_LOG_PATH.name == "remote_agent.log"
    assert DEFAULT_LOG_PATH.parent.name == "logs"


def test_explicit_log_file_has_priority_over_settings(monkeypatch, tmp_path):
    settings_path = tmp_path / "settings-{pid}.log"
    explicit_path = tmp_path / "explicit.log"
    monkeypatch.setattr(
        settings_module,
        "get_settings",
        lambda: Settings(_env_file=None, log_file=str(settings_path)),
    )

    resolved = resolve_log_path(str(explicit_path), pid=12345)
    assert resolved == explicit_path.resolve()


def test_pid_placeholder_is_replaced_per_process_and_plain_paths_unchanged(
    tmp_path,
):
    template = tmp_path / "remote_agent-{pid}.log"
    first = resolve_log_path(str(template), pid=10001)
    second = resolve_log_path(str(template), pid=10002)
    plain = resolve_log_path(str(tmp_path / "custom.log"), pid=10003)

    assert first.name == "remote_agent-10001.log"
    assert second.name == "remote_agent-10002.log"
    assert first != second
    assert plain.name == "custom.log"


@pytest.mark.parametrize(
    "invalid_path",
    [
        "",
        "   ",
        "relative/remote_agent.log",
        "{unknown}/remote_agent.log",
    ],
)
def test_invalid_log_file_paths_fail_closed(invalid_path):
    with pytest.raises(ValueError):
        resolve_log_path(invalid_path, pid=10001)


def test_invalid_configured_path_does_not_fall_back_to_production_log(tmp_path):
    with isolated_root_logger() as root_logger:
        with pytest.raises(ValueError):
            configure_logging(
                "INFO",
                str(tmp_path / "unsupported-{worker}.log"),
            )
        assert root_logger.handlers == []


def test_configure_logging_uses_temporary_file_and_existing_behavior(tmp_path):
    template = tmp_path / "remote_agent-{pid}.log"
    expected_path = resolve_log_path(str(template))

    with isolated_root_logger() as root_logger:
        configure_logging("DEBUG", str(template))
        handlers = list(root_logger.handlers)
        file_handlers = [
            handler
            for handler in handlers
            if isinstance(handler, RotatingFileHandler)
        ]

        assert root_logger.level == logging.DEBUG
        assert len(handlers) == 2
        assert len(file_handlers) == 1
        file_handler = file_handlers[0]
        assert Path(file_handler.baseFilename).resolve() == expected_path
        assert file_handler.maxBytes == 5_000_000
        assert file_handler.backupCount == 3
        assert all(
            any(isinstance(item, SecretRedactionFilter) for item in handler.filters)
            for handler in handlers
        )
        assert all(handler.formatter._fmt == LOG_FORMAT for handler in handlers)

        configure_logging("WARNING", str(tmp_path / "other-{pid}.log"))
        assert list(root_logger.handlers) == handlers
        assert root_logger.level == logging.WARNING


def test_existing_handler_is_preserved_and_no_file_handler_is_added(tmp_path):
    class CaptureHandler(logging.Handler):
        def emit(self, record):
            return None

    sentinel = CaptureHandler()
    with isolated_root_logger() as root_logger:
        root_logger.addHandler(sentinel)
        configure_logging("INFO", str(tmp_path / "should-not-open.log"))

        assert root_logger.handlers == [sentinel]
        assert not (tmp_path / "should-not-open.log").exists()


def test_secret_redaction_filter_still_redacts_assignments():
    redaction = SecretRedactionFilter()
    record = logging.LogRecord(
        "test",
        logging.INFO,
        __file__,
        1,
        (
            "password=synthetic-secret "
            'token="synthetic-token" '
            '{"bot_id": "synthetic-bot", "secret": "synthetic-wecom"} '
            "api_key:'synthetic-api-key'"
        ),
        (),
        None,
    )
    assert redaction.filter(record) is True
    message = record.getMessage()
    for value in (
        "synthetic-secret",
        "synthetic-token",
        "synthetic-bot",
        "synthetic-wecom",
        "synthetic-api-key",
    ):
        assert value not in message


def test_pytest_process_uses_temporary_log_template():
    template = os.environ["REMOTE_AGENT_LOG_FILE"]
    resolved = resolve_log_path()
    root_file_handlers = [
        Path(handler.baseFilename).resolve()
        for handler in logging.getLogger().handlers
        if isinstance(handler, logging.FileHandler)
    ]

    assert PID_PLACEHOLDER in template
    assert get_settings().log_file == template
    assert resolved.name == f"remote_agent-{os.getpid()}.log"
    assert resolved != DEFAULT_LOG_PATH.resolve()
    assert DEFAULT_LOG_PATH.resolve() not in root_file_handlers


def test_child_process_resolves_its_own_log_file(monkeypatch, tmp_path):
    template = str(tmp_path / "remote_agent-{pid}.log")
    monkeypatch.setenv("REMOTE_AGENT_LOG_FILE", template)
    get_settings.cache_clear()
    try:
        parent_path = resolve_log_path()
        child_code = """
import json
import logging
import os
from pathlib import Path

from backend.logging_config import configure_logging, resolve_log_path

configure_logging("INFO")
file_handlers = [
    str(Path(handler.baseFilename).resolve())
    for handler in logging.getLogger().handlers
    if isinstance(handler, logging.FileHandler)
]
print(json.dumps({
    "pid": os.getpid(),
    "resolved": str(resolve_log_path()),
    "file_handlers": file_handlers,
}))
"""
        completed = subprocess.run(
            [sys.executable, "-B", "-c", child_code],
            cwd=PROJECT_ROOT,
            env=os.environ.copy(),
            text=True,
            capture_output=True,
            encoding="utf-8",
            timeout=15,
            check=True,
        )
        child = json.loads(completed.stdout)
    finally:
        get_settings.cache_clear()

    child_path = Path(child["resolved"]).resolve()
    child_handlers = [Path(value).resolve() for value in child["file_handlers"]]

    assert child["pid"] != os.getpid()
    assert child_path != parent_path
    assert child_path.parent == tmp_path.resolve()
    assert child_path.name == f"remote_agent-{child['pid']}.log"
    assert child_handlers == [child_path]
    assert DEFAULT_LOG_PATH.resolve() not in {parent_path, *child_handlers}
