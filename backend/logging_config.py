"""Central logging configuration."""

import logging
import re
from logging.handlers import RotatingFileHandler
from pathlib import Path


class SecretRedactionFilter(logging.Filter):
    """Redact common credential assignments before writing log records."""

    _secret_pattern = re.compile(
        r"(?i)(\b(?:token|password|secret|api[_-]?key)\b\s*[=:]\s*)[^\s,;]+"
    )

    def filter(self, record: logging.LogRecord) -> bool:
        record.msg = self._secret_pattern.sub(r"\1[REDACTED]", str(record.getMessage()))
        record.args = ()
        return True


def configure_logging(level: str = "INFO") -> None:
    root_logger = logging.getLogger()
    root_logger.setLevel(getattr(logging, level.upper(), logging.INFO))
    if root_logger.handlers:
        return

    log_path = Path(__file__).resolve().parents[1] / "logs" / "remote_agent.log"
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
