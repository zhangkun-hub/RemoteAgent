"""Central logging configuration."""

import logging
import os
import re
from logging.handlers import RotatingFileHandler
from pathlib import Path
from uuid import UUID


DEFAULT_LOG_PATH = Path(__file__).resolve().parents[1] / "logs" / "remote_agent.log"
DEFAULT_CONNECTOR_LOG_DIR = DEFAULT_LOG_PATH.parent / "connectors"
PID_PLACEHOLDER = "{pid}"


class SecretRedactionFilter(logging.Filter):
    """Redact common credential assignments before writing log records."""

    _secret_key = (
        r"(?:access[_-]?token|refresh[_-]?token|id[_-]?token|"
        r"token|password|passwd|pwd|client[_-]?secret|secret|"
        r"api[_-]?key|bot[_-]?id)"
    )
    _secret_pattern = re.compile(
        rf"(?i)((?<![A-Za-z0-9_-])[\"']?{_secret_key}[\"']?\s*[=:]\s*)"
        r"(?:\"[^\"\r\n]*\"|'[^'\r\n]*'|[^\s,;}\]]+)"
    )

    def filter(self, record: logging.LogRecord) -> bool:
        record.msg = self._secret_pattern.sub(r"\1[REDACTED]", str(record.getMessage()))
        record.args = ()
        return True


def resolve_log_path(
    log_file: str | None = None,
    *,
    pid: int | None = None,
) -> Path:
    if log_file is None:
        from backend.settings import get_settings

        log_file = get_settings().log_file

    if log_file is None:
        return DEFAULT_LOG_PATH
    if not isinstance(log_file, str) or not log_file.strip():
        raise ValueError("Log file path must be a non-empty string")

    resolved_text = log_file.strip().replace(
        PID_PLACEHOLDER,
        str(os.getpid() if pid is None else pid),
    )
    if "{" in resolved_text or "}" in resolved_text:
        raise ValueError("Unsupported placeholder in log file path")

    log_path = Path(resolved_text).expanduser()
    if not log_path.is_absolute():
        raise ValueError("Log file path must be absolute")
    return log_path.resolve(strict=False)


def configure_logging(
    level: str = "INFO",
    log_file: str | None = None,
) -> None:
    root_logger = logging.getLogger()
    root_logger.setLevel(getattr(logging, level.upper(), logging.INFO))
    if root_logger.handlers:
        return

    log_path = resolve_log_path(log_file)
    log_path.parent.mkdir(parents=True, exist_ok=True)
    formatter = logging.Formatter(
        "%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    redaction_filter = SecretRedactionFilter()

    for handler in (
        logging.StreamHandler(),
        RotatingFileHandler(log_path, maxBytes=5_000_000, backupCount=3, encoding="utf-8"),
    ):
        handler.setFormatter(formatter)
        handler.addFilter(redaction_filter)
        root_logger.addHandler(handler)


def resolve_connector_log_path(connector_id: UUID) -> Path:
    """Return the fixed log path for one valid Connector UUID."""
    if not isinstance(connector_id, UUID):
        raise ValueError("connector_id must be a UUID")
    base_dir = DEFAULT_CONNECTOR_LOG_DIR
    if not base_dir.is_absolute():
        base_dir = base_dir.absolute()
    return base_dir / f"connector-{connector_id.hex}.log"


def _authorized_connector_log_path(
    connector_id: UUID,
    configured_path: str | None,
) -> Path | None:
    expected = resolve_connector_log_path(connector_id)
    if not isinstance(configured_path, str) or not configured_path.strip():
        return None
    try:
        candidate = Path(configured_path).expanduser().resolve(strict=False)
    except (OSError, ValueError):
        return None
    if os.path.normcase(str(candidate)) != os.path.normcase(str(expected)):
        return None
    return expected


def configure_connector_worker_logging(
    connector_id: UUID,
    configured_path: str | None,
    *,
    level: str = "INFO",
) -> bool:
    """Configure bounded file logging without affecting Worker lifecycle.

    Only the deterministic path derived from the parent-provided Connector
    UUID is accepted. Missing, unexpected, or unusable paths leave the Worker
    with a NullHandler and a False return value.
    """
    root_logger = logging.getLogger()
    expected_path = _authorized_connector_log_path(
        connector_id,
        configured_path,
    )
    if expected_path is None:
        close_logging_handlers()
        root_logger.setLevel(getattr(logging, level.upper(), logging.INFO))
        root_logger.addHandler(logging.NullHandler())
        return False
    try:
        configure_logging(level, str(expected_path))
    except Exception:
        close_logging_handlers()
        root_logger.setLevel(getattr(logging, level.upper(), logging.INFO))
        root_logger.addHandler(logging.NullHandler())
        return False
    return True


def close_logging_handlers() -> None:
    """Flush and close current root handlers without overriding callers."""
    root_logger = logging.getLogger()
    for handler in list(root_logger.handlers):
        root_logger.removeHandler(handler)
        try:
            handler.flush()
        except BaseException:
            pass
        try:
            handler.close()
        except BaseException:
            pass
