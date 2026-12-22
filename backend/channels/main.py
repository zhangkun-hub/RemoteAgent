"""Start one Connector Worker for a Parent-selected generation and Pipe."""

from __future__ import annotations

import argparse
import asyncio
import logging
import re
import signal
import sys
from collections.abc import Sequence
from uuid import UUID

from backend.channels.connector_worker import (
    ConnectorWorkerConfig,
    ConnectorWorkerExitCode,
    create_connector_worker,
)


logger = logging.getLogger(__name__)
_PIPE_NAME = re.compile(r"[A-Za-z0-9._-]{1,200}")


def _uuid_argument(value: str) -> UUID:
    try:
        return UUID(value)
    except (ValueError, TypeError):
        raise argparse.ArgumentTypeError("invalid UUID") from None


def _pipe_argument(value: str) -> str:
    if not _PIPE_NAME.fullmatch(value):
        raise argparse.ArgumentTypeError("invalid Named Pipe name")
    return value


def build_argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m backend.channels.main",
        description="Run one supervised RemoteAgent Connector Worker.",
        allow_abbrev=False,
    )
    parser.add_argument(
        "--connector-id",
        required=True,
        type=_uuid_argument,
    )
    parser.add_argument(
        "--worker-generation",
        required=True,
        type=_uuid_argument,
    )
    parser.add_argument(
        "--control-pipe",
        required=True,
        type=_pipe_argument,
    )
    return parser


def parse_worker_config(
    argv: Sequence[str] | None = None,
) -> ConnectorWorkerConfig:
    namespace = build_argument_parser().parse_args(
        list(argv) if argv is not None else None
    )
    return ConnectorWorkerConfig(
        connector_id=namespace.connector_id,
        worker_generation=namespace.worker_generation,
        control_pipe_name=namespace.control_pipe,
    )


def main(argv: Sequence[str] | None = None) -> int:
    config = parse_worker_config(argv)
    try:
        from backend.settings import get_settings
        from backend.storage.database import SessionLocal

        settings = get_settings()
        worker = create_connector_worker(
            config,
            session_factory=SessionLocal,
            settings=settings,
        )
    except Exception:
        logger.error(
            "connector_worker_exit code=%s",
            ConnectorWorkerExitCode.INTERNAL_ERROR.value,
        )
        return int(ConnectorWorkerExitCode.INTERNAL_ERROR)

    def request_stop(_signum, _frame) -> None:
        worker.request_stop()

    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, request_stop)
    if hasattr(signal, "SIGBREAK"):
        signal.signal(signal.SIGBREAK, request_stop)

    try:
        return int(asyncio.run(worker.run()))
    except KeyboardInterrupt:
        logger.error(
            "connector_worker_exit code=%s",
            ConnectorWorkerExitCode.INTERNAL_ERROR.value,
        )
        return int(ConnectorWorkerExitCode.INTERNAL_ERROR)
    except Exception:
        return int(ConnectorWorkerExitCode.INTERNAL_ERROR)


if __name__ == "__main__":
    sys.exit(main())

