import argparse
import asyncio
import os
import signal
import socket
import time
import uuid
from datetime import timedelta
from typing import Optional

from sqlalchemy import and_, or_, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings, get_settings
from app.core.logging import configure_logging, get_logger
from app.core.worker_health import wait_for_worker_stop, write_worker_heartbeat
from app.database.base import utc_now
from app.database.session import dispose_engine, get_session_factory
from app.models.intelligence_job import IntelligenceJob
from app.models.outbox_event import OutboxEvent

logger = get_logger(__name__)

# Only research-relevant canonical events create downstream intelligence jobs.
EVENT_TO_JOB_TYPE: dict[str, str] = {
    "COMPANY_CREATED": "initial_research",
    "COMPANY_DATA_CHANGED": "refresh",
    "COMPANY_REACTIVATED": "re_evaluation",
}


def build_intelligence_job_key(
    *,
    company_id: uuid.UUID,
    job_type: str,
    research_input_hash: str,
    profile_version: int,
) -> str:
    """Business-level idempotency key tied to company, research input, and target profile version."""
    return (
        f"company:{company_id}:job_type:{job_type}:"
        f"research_input_hash:{research_input_hash}:profile_version:{profile_version}"
    )


class OutboxWorker:
    """Claims pending/retry outbox events and atomically dispatches idempotent intelligence jobs."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        worker_id: Optional[str] = None,
        settings: Optional[Settings] = None,
    ) -> None:
        self._session_factory = session_factory
        self._settings = settings or get_settings()
        self._worker_id = worker_id or f"outbox-{socket.gethostname()}-{os.getpid()}"

    async def dispatch_batch(self, *, batch_size: int = 50) -> int:
        now = utc_now()
        lease_expiry = now + timedelta(seconds=self._settings.ingestion_lease_seconds)

        async with self._session_factory() as session:
            async with session.begin():
                stmt = (
                    select(OutboxEvent)
                    .where(
                        or_(
                            and_(
                                OutboxEvent.status.in_(("pending", "retry")),
                                OutboxEvent.available_at <= now,
                            ),
                            and_(
                                OutboxEvent.status == "processing",
                                OutboxEvent.lease_expires_at.is_not(None),
                                OutboxEvent.lease_expires_at <= now,
                            ),
                        )
                    )
                    .order_by(OutboxEvent.available_at.asc())
                    .limit(batch_size)
                    .with_for_update(skip_locked=True)
                )
                events = list((await session.execute(stmt)).scalars().all())
                if not events:
                    return 0

                for event in events:
                    event.status = "processing"
                    event.locked_by = self._worker_id
                    event.lease_expires_at = lease_expiry
                    event.attempt_count += 1
                    try:
                        async with session.begin_nested():
                            job_type = EVENT_TO_JOB_TYPE.get(event.event_type)
                            if job_type is not None:
                                payload = event.payload or {}
                                input_hash = payload.get("research_input_hash") or event.idempotency_key
                                profile_version = int(
                                    payload.get("profile_version")
                                    or self._settings.intelligence_target_profile_version
                                )
                                job_key = build_intelligence_job_key(
                                    company_id=event.aggregate_id,
                                    job_type=job_type,
                                    research_input_hash=input_hash,
                                    profile_version=profile_version,
                                )
                                await session.execute(
                                    pg_insert(IntelligenceJob)
                                    .values(
                                        id=uuid.uuid4(),
                                        company_id=event.aggregate_id,
                                        source_record_id=event.source_record_id,
                                        outbox_event_id=event.id,
                                        job_type=job_type,
                                        input_hash=input_hash[:64],
                                        profile_version=profile_version,
                                        idempotency_key=job_key,
                                        status="pending",
                                        priority=15 if job_type in {"refresh", "re_evaluation"} else 10,
                                        attempt_count=0,
                                        available_at=now,
                                        created_at=now,
                                    )
                                    .on_conflict_do_nothing(
                                        index_elements=[IntelligenceJob.idempotency_key]
                                    )
                                )
                        event.status = "dispatched"
                        event.published_at = utc_now()
                        event.locked_by = None
                        event.lease_expires_at = None
                        event.last_error = None
                    except Exception as exc:
                        event.last_error = str(exc)[:4000]
                        event.locked_by = None
                        event.lease_expires_at = None
                        if event.attempt_count < self._settings.ingestion_max_attempts:
                            delay = min(
                                self._settings.ingestion_backoff_max_seconds,
                                self._settings.ingestion_backoff_base_seconds
                                * (2 ** max(0, event.attempt_count - 1)),
                            )
                            event.status = "retry"
                            event.available_at = utc_now() + timedelta(seconds=delay)
                        else:
                            event.status = "dead_letter"

        logger.info("Outbox batch processed", extra={"count": len(events), "worker_id": self._worker_id})
        return len(events)

    async def drain(
        self,
        *,
        batch_size: int = 50,
        max_batches: int = 50,
        max_seconds: float = 120.0,
    ) -> int:
        """Drain ready outbox batches until empty, limit, or deadline."""
        deadline = time.monotonic() + max_seconds
        total = 0
        for _ in range(max_batches):
            if time.monotonic() >= deadline:
                break
            processed = await self.dispatch_batch(batch_size=batch_size)
            total += processed
            if processed == 0:
                break
        return total

    async def run_forever(self, stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            write_worker_heartbeat()
            try:
                processed = await self.dispatch_batch()
            except Exception as exc:
                logger.exception(
                    "Outbox dispatcher iteration failed; backing off",
                    extra={"worker_id": self._worker_id, "error": str(exc)},
                )
                try:
                    await wait_for_worker_stop(stop_event, 5.0)
                except asyncio.TimeoutError:
                    continue
                continue
            if processed == 0:
                try:
                    await wait_for_worker_stop(
                        stop_event,
                        self._settings.ingestion_outbox_poll_interval_seconds,
                    )
                except asyncio.TimeoutError:
                    continue


async def _main(once: bool, batch_size: int, max_batches: int) -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    worker = OutboxWorker(get_session_factory(), settings=settings)
    if once:
        await worker.drain(batch_size=batch_size, max_batches=max_batches)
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
    parser = argparse.ArgumentParser(description="Run the transactional outbox dispatcher")
    parser.add_argument("--once", action="store_true", help="Drain ready outbox batches and exit")
    parser.add_argument("--batch-size", type=int, default=50)
    parser.add_argument("--max-batches", type=int, default=50)
    args = parser.parse_args()
    asyncio.run(_main(args.once, args.batch_size, args.max_batches))
