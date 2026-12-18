"""Console entry point: python -m backend.workers.main"""

import logging
import signal

from backend.adapters.factory import create_worker_adapter
from backend.logging_config import configure_logging
from backend.settings import get_settings
from backend.storage.database import SessionLocal
from backend.workers.worker import Worker

logger = logging.getLogger(__name__)


def main() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    adapter = create_worker_adapter(session_factory=SessionLocal, settings=settings)
    provider = (settings.codex_provider or "openai").strip().lower()
    model = settings.codex_deepseek_model if provider == "deepseek" else settings.codex_model
    logger.info(
        "Worker adapter configured app_env=%s adapter_type=%s codex_provider=%s codex_model=%s",
        settings.app_env,
        type(adapter).__name__,
        provider,
        model,
    )
    worker = Worker(SessionLocal, settings, adapter=adapter)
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
