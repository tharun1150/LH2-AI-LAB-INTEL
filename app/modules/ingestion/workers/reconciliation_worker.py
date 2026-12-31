import argparse
import asyncio
import os
import signal
import socket
import time
from typing import Optional

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings, get_settings
from app.core.logging import configure_logging, get_logger
from app.core.worker_health import wait_for_worker_stop, write_worker_heartbeat
from app.database.session import dispose_engine, get_session_factory
from app.integrations.google_sheets.snapshot_reader import SnapshotReader
from app.modules.ingestion.repositories.run_repository import RunRepository
from app.modules.ingestion.services.reconciliation_service import (
    ReconciliationOutcome,
    ReconciliationService,
)

logger = get_logger(__name__)


def default_worker_id(prefix: str = "reconciler") -> str:
    return f"{prefix}-{socket.gethostname()}-{os.getpid()}"


class ReconciliationWorker:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        worker_id: Optional[str] = None,
        snapshot_reader: Optional[SnapshotReader] = None,
        settings: Optional[Settings] = None,
    ) -> None:
        self._session_factory = session_factory
        self._settings = settings or get_settings()
        self._worker_id = worker_id or default_worker_id()
        self._run_repo = RunRepository()
        self._service = ReconciliationService(
            session_factory,
            snapshot_reader=snapshot_reader,
            settings=self._settings,
        )

    async def run_once(self) -> Optional[ReconciliationOutcome]:
        async with self._session_factory() as session:
            async with session.begin():
                req = await self._run_repo.claim_next_request(
                    session,
                    worker_id=self._worker_id,
                    lease_seconds=self._settings.ingestion_lease_seconds,
                )
        if req is None:
            return None
        return await self._service.process_request(req, worker_id=self._worker_id)

    async def drain(
        self,
        *,
        max_items: int = 100,
        max_seconds: float = 300.0,
    ) -> list[ReconciliationOutcome]:
        """Drain ready reconciliation requests until empty, limit, or deadline."""
        deadline = time.monotonic() + max_seconds
        outcomes: list[ReconciliationOutcome] = []
        for _ in range(max_items):
            if time.monotonic() >= deadline:
                break
            outcome = await self.run_once()
            if outcome is None:
                break
            outcomes.append(outcome)
        return outcomes

    async def run_forever(self, stop_event: asyncio.Event) -> None:
        logger.info("Starting reconciliation worker", extra={"worker_id": self._worker_id})
        while not stop_event.is_set():
            write_worker_heartbeat()
            try:
                outcome = await self.run_once()
            except Exception as exc:
                logger.exception(
                    "Reconciliation worker iteration failed; backing off",
                    extra={"worker_id": self._worker_id, "error": str(exc)},
                )
                try:
                    await wait_for_worker_stop(stop_event, 5.0)
                except asyncio.TimeoutError:
                    continue
                continue
            if outcome is None:
                try:
                    await wait_for_worker_stop(
                        stop_event,
                        self._settings.ingestion_worker_poll_interval_seconds,
                    )
                except asyncio.TimeoutError:
                    continue


async def _main(once: bool, max_items: int, max_seconds: float) -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    worker = ReconciliationWorker(get_session_factory(), settings=settings)
    if once:
        await worker.drain(max_items=max_items, max_seconds=max_seconds)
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
    parser = argparse.ArgumentParser(description="Run the reconciliation worker")
    parser.add_argument("--once", action="store_true", help="Drain ready requests and exit")
    parser.add_argument("--max-items", type=int, default=100)
    parser.add_argument("--max-seconds", type=float, default=300.0)
    args = parser.parse_args()
    asyncio.run(_main(args.once, args.max_items, args.max_seconds))
