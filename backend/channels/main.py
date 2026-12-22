"""Start one Connector Worker for a Parent-selected generation and Pipe."""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import re
import signal
import sys
from collections.abc import Sequence
from uuid import UUID

from backend.logging_config import (
    close_logging_handlers,
    configure_connector_worker_logging,
)


logger = logging.getLogger(__name__)
_PIPE_NAME = re.compile(r"[A-Za-z0-9._-]{1,200}")
_INTERNAL_ERROR = 25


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


def _parse_worker_arguments(
    argv: Sequence[str] | None = None,
) -> argparse.Namespace:
    return build_argument_parser().parse_args(
        list(argv) if argv is not None else None
    )


def _config_from_arguments(namespace: argparse.Namespace):
    from backend.channels.connector_worker import ConnectorWorkerConfig

    return ConnectorWorkerConfig(
        connector_id=namespace.connector_id,
        worker_generation=namespace.worker_generation,
        control_pipe_name=namespace.control_pipe,
    )


def parse_worker_config(
    argv: Sequence[str] | None = None,
):
    return _config_from_arguments(_parse_worker_arguments(argv))


def main(argv: Sequence[str] | None = None) -> int:
    namespace = _parse_worker_arguments(argv)
    connector_id = namespace.connector_id
    worker_generation = namespace.worker_generation
    configure_connector_worker_logging(
        connector_id,
        os.environ.get("REMOTE_AGENT_LOG_FILE"),
        level="INFO",
    )
    logger.info(
        "connector_worker_process_started connector_id=%s "
        "worker_generation=%s pid=%s",
        connector_id,
        worker_generation,
        os.getpid(),
    )
    exit_code = _INTERNAL_ERROR
    try:
        try:
            from backend.channels.connector_worker import (
                ConnectorWorkerExitCode,
                create_connector_worker,
            )
            from backend.settings import get_settings
            from backend.storage.database import SessionLocal

            config = _config_from_arguments(namespace)
            settings = get_settings()
            worker = create_connector_worker(
                config,
                session_factory=SessionLocal,
                settings=settings,
            )
            logger.info(
                "connector_worker_process_initialized connector_id=%s "
                "worker_generation=%s pid=%s",
                connector_id,
                worker_generation,
                os.getpid(),
            )
        except Exception:
            logger.error(
                "connector_worker_initialization_failed connector_id=%s "
                "worker_generation=%s pid=%s code=%s",
                connector_id,
                worker_generation,
                os.getpid(),
                _INTERNAL_ERROR,
            )
        else:
            def request_stop(_signum, _frame) -> None:
                worker.request_stop()

            try:
                for signum in (signal.SIGINT, signal.SIGTERM):
                    signal.signal(signum, request_stop)
                if hasattr(signal, "SIGBREAK"):
                    signal.signal(signal.SIGBREAK, request_stop)
                exit_code = int(asyncio.run(worker.run()))
            except KeyboardInterrupt:
                exit_code = int(ConnectorWorkerExitCode.INTERNAL_ERROR)
                logger.error(
                    "connector_worker_process_interrupted connector_id=%s "
                    "worker_generation=%s pid=%s exit_code=%s",
                    connector_id,
                    worker_generation,
                    os.getpid(),
                    exit_code,
                )
            except Exception:
                exit_code = _INTERNAL_ERROR
                logger.error(
                    "connector_worker_process_failed connector_id=%s "
                    "worker_generation=%s pid=%s exit_code=%s",
                    connector_id,
                    worker_generation,
                    os.getpid(),
                    exit_code,
                )
    finally:
        logger.info(
            "connector_worker_process_exited connector_id=%s "
            "worker_generation=%s pid=%s exit_code=%s",
            connector_id,
            worker_generation,
            os.getpid(),
            exit_code,
        )
        close_logging_handlers()
    return exit_code


if __name__ == "__main__":
    sys.exit(main())

