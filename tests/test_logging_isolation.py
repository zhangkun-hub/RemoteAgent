from __future__ import annotations

import json
import logging
import os
import subprocess
import sys
from contextlib import contextmanager
from logging.handlers import RotatingFileHandler
from pathlib import Path
from uuid import uuid4

import pytest

import backend.logging_config as logging_config_module
import backend.settings as settings_module
from backend.logging_config import (
    DEFAULT_CONNECTOR_LOG_DIR,
    DEFAULT_LOG_PATH,
    PID_PLACEHOLDER,
    SecretRedactionFilter,
    close_logging_handlers,
    configure_connector_worker_logging,
    configure_logging,
    resolve_connector_log_path,
    resolve_log_path,
)
from backend.settings import Settings, get_settings


PROJECT_ROOT = Path(__file__).resolve().parents[1]
LOG_FORMAT = "%(asctime)s %(levelname)s %(name)s: %(message)s"


@pytest.fixture(autouse=True)
def _enable_worker_entry_loggers(monkeypatch):
    for name in (
        "backend.channels.main",
        "backend.channels.connector_worker",
    ):
        logger = logging.getLogger(name)
        monkeypatch.setattr(logger, "disabled", False)
        monkeypatch.setattr(logger, "propagate", True)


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


def test_connector_log_path_is_fixed_and_uuid_bound(monkeypatch, tmp_path):
    expected_dir = tmp_path / "connectors"
    monkeypatch.setattr(
        logging_config_module,
        "DEFAULT_CONNECTOR_LOG_DIR",
        expected_dir,
    )
    connector_id = uuid4()

    resolved = resolve_connector_log_path(connector_id)

    assert resolved == expected_dir.resolve() / f"connector-{connector_id.hex}.log"
    assert DEFAULT_CONNECTOR_LOG_DIR.name == "connectors"
    with pytest.raises(ValueError, match="connector_id must be a UUID"):
        resolve_connector_log_path("not-a-uuid")


def test_connector_log_uses_existing_rotation_and_redacts_secrets(
    monkeypatch,
    tmp_path,
):
    monkeypatch.setattr(
        logging_config_module,
        "DEFAULT_CONNECTOR_LOG_DIR",
        tmp_path / "connectors",
    )
    connector_id = uuid4()
    log_path = resolve_connector_log_path(connector_id)

    with isolated_root_logger() as root_logger:
        assert configure_connector_worker_logging(
            connector_id,
            str(log_path),
        )
        file_handlers = [
            handler
            for handler in root_logger.handlers
            if isinstance(handler, RotatingFileHandler)
        ]
        assert len(file_handlers) == 1
        handler = file_handlers[0]
        assert handler.maxBytes == 5_000_000
        assert handler.backupCount == 3

        configure_connector_worker_logging(connector_id, str(log_path))
        assert len(
            [
                item
                for item in root_logger.handlers
                if isinstance(item, RotatingFileHandler)
            ]
        ) == 1

        logging.getLogger("backend.test.connector").info(
            "secret=synthetic-wecom-secret "
            "token=synthetic-token visible"
        )
        handler.flush()
        stream = handler.stream
        content = log_path.read_text(encoding="utf-8")
        assert "synthetic-wecom-secret" not in content
        assert "synthetic-token" not in content
        assert "[REDACTED]" in content

        close_logging_handlers()
        assert stream.closed is True
        assert root_logger.handlers == []
        moved_path = tmp_path / "connector-closed.log"
        os.replace(log_path, moved_path)
        assert moved_path.is_file()


def test_connector_log_restart_reuses_same_file(monkeypatch, tmp_path):
    monkeypatch.setattr(
        logging_config_module,
        "DEFAULT_CONNECTOR_LOG_DIR",
        tmp_path / "connectors",
    )
    connector_id = uuid4()
    log_path = resolve_connector_log_path(connector_id)

    for message in ("first-start", "second-start"):
        with isolated_root_logger():
            assert configure_connector_worker_logging(
                connector_id,
                str(log_path),
            )
            logging.getLogger("backend.test.restart").info(message)
            close_logging_handlers()

    content = log_path.read_text(encoding="utf-8")
    assert "first-start" in content
    assert "second-start" in content


def test_connector_log_rotates_at_five_megabytes(
    monkeypatch,
    tmp_path,
):
    monkeypatch.setattr(
        logging_config_module,
        "DEFAULT_CONNECTOR_LOG_DIR",
        tmp_path / "connectors",
    )
    connector_id = uuid4()
    log_path = resolve_connector_log_path(connector_id)

    with isolated_root_logger() as root_logger:
        assert configure_connector_worker_logging(
            connector_id,
            str(log_path),
        )
        handler = next(
            item
            for item in root_logger.handlers
            if isinstance(item, RotatingFileHandler)
        )
        for _ in range(3):
            logging.getLogger("backend.test.rotation").info("%s", "x" * 2_000_000)
        close_logging_handlers()

    assert handler.maxBytes == 5_000_000
    assert handler.backupCount == 3
    assert log_path.is_file()
    assert Path(f"{log_path}.1").is_file()


@pytest.mark.parametrize("configured_path", [None, "untrusted"])
def test_connector_log_rejects_paths_outside_fixed_uuid_target(
    monkeypatch,
    tmp_path,
    configured_path,
):
    monkeypatch.setattr(
        logging_config_module,
        "DEFAULT_CONNECTOR_LOG_DIR",
        tmp_path / "connectors",
    )
    connector_id = uuid4()
    untrusted_path = tmp_path / "untrusted" / "worker.log"
    configured = (
        str(untrusted_path)
        if configured_path == "untrusted"
        else configured_path
    )

    with isolated_root_logger() as root_logger:
        assert configure_connector_worker_logging(
            connector_id,
            configured,
        ) is False
        assert not untrusted_path.exists()
        assert any(
            isinstance(handler, logging.NullHandler)
            for handler in root_logger.handlers
        )
        logging.getLogger("backend.test.rejected").error(
            "secret=synthetic-secret"
        )
        close_logging_handlers()

    assert not untrusted_path.exists()


def test_logging_handler_failures_do_not_escape_or_override_cleanup():
    class FailingHandler(logging.Handler):
        def emit(self, record):
            raise RuntimeError("synthetic-log-write-failure")

        def flush(self):
            raise RuntimeError("synthetic-log-flush-failure")

        def close(self):
            raise RuntimeError("synthetic-log-close-failure")

    with isolated_root_logger() as root_logger:
        handler = FailingHandler()
        root_logger.addHandler(handler)
        logging.getLogger("backend.test.failure").info(
            "this write failure must not propagate"
        )
        close_logging_handlers()
        assert root_logger.handlers == []


def test_connector_log_rotation_failure_does_not_escape(
    monkeypatch,
    tmp_path,
):
    monkeypatch.setattr(
        logging_config_module,
        "DEFAULT_CONNECTOR_LOG_DIR",
        tmp_path / "connectors",
    )
    connector_id = uuid4()

    with isolated_root_logger() as root_logger:
        assert configure_connector_worker_logging(
            connector_id,
            str(resolve_connector_log_path(connector_id)),
        )
        handler = next(
            item
            for item in root_logger.handlers
            if isinstance(item, RotatingFileHandler)
        )
        handler.maxBytes = 10

        def fail_rotation(*_args, **_kwargs):
            raise OSError("synthetic-rotation-failure")

        handler.rotate = fail_rotation
        logging.getLogger("backend.test.rotation-failure").info(
            "record-longer-than-ten-bytes"
        )
        logging.getLogger("backend.test.rotation-failure").info(
            "second-record"
        )
        close_logging_handlers()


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


def test_worker_package_entry_does_not_eagerly_load_business_modules():
    code = """
import sys
import backend.channels.main
business = (
    "backend.channels.connector",
    "backend.channels.connector_worker",
    "backend.channels.outbox_consumer",
    "backend.channels.transport",
    "backend.channels.wecom_sender",
)
print(",".join(name for name in business if name in sys.modules))
"""
    completed = subprocess.run(
        [sys.executable, "-B", "-c", code],
        cwd=PROJECT_ROOT,
        text=True,
        capture_output=True,
        encoding="utf-8",
        timeout=15,
        check=True,
    )

    assert completed.stdout.strip() == ""


def test_worker_main_configures_logging_before_worker_factory(
    monkeypatch,
    tmp_path,
):
    import backend.channels.connector_worker as connector_worker_module
    import backend.channels.main as worker_main

    monkeypatch.setattr(
        logging_config_module,
        "DEFAULT_CONNECTOR_LOG_DIR",
        tmp_path / "connectors",
    )
    connector_id = uuid4()
    generation = uuid4()
    log_path = resolve_connector_log_path(connector_id)
    monkeypatch.setenv("REMOTE_AGENT_LOG_FILE", str(log_path))
    monkeypatch.setattr(worker_main.signal, "signal", lambda *_args: None)
    observed = {}

    class FakeWorker:
        async def run(self):
            return 0

        def request_stop(self):
            return None

    def create_worker(config, *, session_factory, settings):
        observed["config"] = config
        observed["log_exists"] = log_path.is_file()
        observed["started_logged"] = (
            "connector_worker_process_started" in log_path.read_text(
                encoding="utf-8"
            )
        )
        return FakeWorker()

    monkeypatch.setattr(
        connector_worker_module,
        "create_connector_worker",
        create_worker,
    )

    with isolated_root_logger():
        code = worker_main.main(
            [
                "--connector-id",
                str(connector_id),
                "--worker-generation",
                str(generation),
                "--control-pipe",
                "RemoteAgent.Connector.log-test",
            ]
        )

    assert code == 0
    assert observed["config"].connector_id == connector_id
    assert observed["log_exists"] is True
    assert observed["started_logged"] is True
    content = log_path.read_text(encoding="utf-8")
    assert "connector_worker_process_started" in content
    assert "connector_worker_process_initialized" in content
    assert "connector_worker_process_exited" in content
    assert f"connector_id={connector_id}" in content
    assert f"worker_generation={generation}" in content
    assert "pid=" in content


def test_worker_main_continues_when_log_creation_fails(
    monkeypatch,
    tmp_path,
):
    import backend.channels.connector_worker as connector_worker_module
    import backend.channels.main as worker_main

    blocked_log_dir = tmp_path / "connectors"
    blocked_log_dir.write_text("not-a-directory", encoding="utf-8")
    monkeypatch.setattr(
        logging_config_module,
        "DEFAULT_CONNECTOR_LOG_DIR",
        blocked_log_dir,
    )
    connector_id = uuid4()
    generation = uuid4()
    monkeypatch.setenv(
        "REMOTE_AGENT_LOG_FILE",
        str(resolve_connector_log_path(connector_id)),
    )
    monkeypatch.setattr(worker_main.signal, "signal", lambda *_args: None)
    called = {"create": 0, "run": 0}

    class FakeWorker:
        async def run(self):
            called["run"] += 1
            return 0

        def request_stop(self):
            return None

    def create_worker(config, *, session_factory, settings):
        called["create"] += 1
        return FakeWorker()

    monkeypatch.setattr(
        connector_worker_module,
        "create_connector_worker",
        create_worker,
    )

    with isolated_root_logger():
        code = worker_main.main(
            [
                "--connector-id",
                str(connector_id),
                "--worker-generation",
                str(generation),
                "--control-pipe",
                "RemoteAgent.Connector.log-failure-test",
            ]
        )

    assert code == 0
    assert called == {"create": 1, "run": 1}
