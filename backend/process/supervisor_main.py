"""Console entry point: python -m backend.process.supervisor_main."""

import logging
import signal

from backend.logging_config import configure_logging
from backend.process.supervisor_service import SupervisorService
from backend.settings import get_settings
from backend.storage.database import SessionLocal


def main() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    supervisor = SupervisorService(SessionLocal, settings)
    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, lambda _signum, _frame: supervisor.request_stop())
    if hasattr(signal, "SIGBREAK"):
        signal.signal(signal.SIGBREAK, lambda _signum, _frame: supervisor.request_stop())
    try:
        supervisor.run_forever()
    except Exception:
        logging.getLogger(__name__).exception("Process Supervisor exited unexpectedly")
        raise


if __name__ == "__main__":
    main()
