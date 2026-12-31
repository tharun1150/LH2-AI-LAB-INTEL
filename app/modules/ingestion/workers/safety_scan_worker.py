import argparse
import asyncio
import signal
from typing import Optional

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings, get_settings
from app.core.logging import configure_logging, get_logger
from app.core.worker_health import wait_for_worker_stop, write_worker_heartbeat
from app.database.session import dispose_engine, get_session_factory
from app.integrations.google_sheets.drive_notifications import DriveNotificationManager
from app.modules.ingestion.repositories.run_repository import RunRepository
from app.modules.ingestion.repositories.source_repository import SourceRepository
from app.modules.ingestion.repositories.staging_repository import StagingRepository

logger = get_logger(__name__)


class SafetyScanWorker:
    """Enqueues periodic full-snapshot scans and renews expiring Drive channels."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        settings: Optional[Settings] = None,
        channel_manager: Optional[DriveNotificationManager] = None,
    ) -> None:
        self._session_factory = session_factory
        self._settings = settings or get_settings()
        self._source_repo = SourceRepository()
        self._run_repo = RunRepository()
        self._staging_repo = StagingRepository()
        self._channel_manager = channel_manager

    async def enqueue_all_active_sources(self) -> int:
        enqueued = 0
        async with self._session_factory() as session:
            async with session.begin():
                sources = await self._source_repo.list_active_sources(session)
                for source in sources:
                    await self._run_repo.enqueue_request(
                        session,
                        source_id=source.id,
                        trigger_type="scheduled",
                        debounce_seconds=0,
                        priority=0,
                    )
                    enqueued += 1

        # Bootstrap missing Drive watch channels and renew expiring ones when configured.
        if self._channel_manager is not None or self._settings.google_drive_webhook_url:
            manager = self._channel_manager or DriveNotificationManager(settings=self._settings)
            try:
                async with self._session_factory() as session:
                    async with session.begin():
                        registered = await manager.register_missing_channels(session)
                        renewed = await manager.renew_expiring_channels(session)
                        if registered or renewed:
                            logger.info(
                                "Reconciled Google Drive notification channels",
                                extra={"registered": registered, "renewed": renewed},
                            )
            except Exception as exc:
                logger.warning("Drive channel reconciliation failed", extra={"error": str(exc)})

        # Clean up expired staging rows according to retention policy.
        async with self._session_factory() as session:
            async with session.begin():
                purged = await self._staging_repo.purge_expired_staged_rows(
                    session, retention_days=self._settings.ingestion_staging_retention_days
                )
                if purged:
                    logger.info("Purged expired staged rows", extra={"count": purged})

        logger.info("Scheduled safety scans enqueued", extra={"count": enqueued})
        return enqueued

    async def run_forever(self, stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            write_worker_heartbeat()
            sleep_seconds = float(self._settings.ingestion_safety_scan_interval_seconds)
            try:
                await self.enqueue_all_active_sources()
            except Exception as exc:
                logger.exception(
                    "Safety scan iteration failed; retrying shortly",
                    extra={"error": str(exc)},
                )
                sleep_seconds = min(30.0, sleep_seconds)
            try:
                await wait_for_worker_stop(stop_event, sleep_seconds)
            except asyncio.TimeoutError:
                continue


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
    parser = argparse.ArgumentParser(description="Run the periodic safety scan worker")
    parser.add_argument("--once", action="store_true", help="Enqueue one safety scan pass and exit")
    args = parser.parse_args()
    asyncio.run(_main(args.once))
