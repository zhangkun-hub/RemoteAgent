"""Console entry point: python -m backend.workers.main"""

import logging
import signal

from backend.logging_config import configure_logging
from backend.settings import get_settings
from backend.storage.database import SessionLocal
from backend.workers.worker import Worker


def main() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    worker = Worker(SessionLocal, settings)
    signal.signal(signal.SIGINT, lambda _signum, _frame: worker.request_stop())
    signal.signal(signal.SIGTERM, lambda _signum, _frame: worker.request_stop())
    if hasattr(signal, "SIGBREAK"):
        signal.signal(signal.SIGBREAK, lambda _signum, _frame: worker.request_stop())
    try:
        worker.run_forever()
    except Exception:
        logging.getLogger(__name__).exception("Worker exited unexpectedly")
        raise


if __name__ == "__main__":
    main()
