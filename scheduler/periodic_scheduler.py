import argparse
import asyncio
import signal

from app.core.config import get_settings
from app.core.logging import configure_logging
from app.database.session import dispose_engine, get_session_factory
from app.modules.ingestion.workers.safety_scan_worker import SafetyScanWorker


async def _main(once: bool) -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    worker = SafetyScanWorker(get_session_factory(), settings=settings)

    if once:
        await worker.enqueue_all_active_sources()
        await dispose_engine()
        return

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop_event.set)
    try:
        await worker.run_forever(stop_event)
    finally:
        await dispose_engine()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Periodic safety scan scheduler")
    parser.add_argument("--once", action="store_true", help="Enqueue one scan pass and exit")
    args = parser.parse_args()
    asyncio.run(_main(args.once))
