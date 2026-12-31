import asyncio
import time
from typing import Optional

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings
from app.core.logging import get_logger
from app.modules.ingestion.workers.outbox_worker import OutboxWorker
from app.modules.ingestion.workers.reconciliation_worker import ReconciliationWorker
from app.modules.ingestion.workers.safety_scan_worker import SafetyScanWorker
from app.pipeline import IntelligenceWorker, has_any_llm_key
from app.services.sheet_probe import ensure_active_sources

logger = get_logger(__name__)

_RECONCILE_MAX_ITEMS = 20
_RECONCILE_MAX_SECONDS = 120.0
_OUTBOX_BATCH_SIZE = 50
_OUTBOX_MAX_BATCHES = 20
_RETRY_SYNC_LIMIT = 25
_INTEL_MAX_SECONDS = 300.0


class EmbeddedPipelineCoordinator:
    """In-process background worker coordinator for single-container hosts (e.g. Render).

    Triggered immediately on Google Drive webhook pushes or manual dashboard/API runs,
    while periodically scanning every INGESTION_SAFETY_SCAN_INTERVAL_SECONDS and renewing
    expiring Drive watch channels. Disabled by default for unit tests and multi-container Compose.
    """

    def __init__(self) -> None:
        self._task: Optional[asyncio.Task[None]] = None
        self._stop_event: Optional[asyncio.Event] = None
        self._wake_event: Optional[asyncio.Event] = None
        self._cycle_lock: Optional[asyncio.Lock] = None
        self._delayed_handles: set[asyncio.TimerHandle] = set()
        self._last_safety_scan_monotonic: Optional[float] = None

    def is_running(self) -> bool:
        return self._task is not None and not self._task.done()

    def wake(self, *, delay_seconds: float = 0.0) -> None:
        """Schedule an immediate or debounced background cycle if started."""
        wake_ev = self._wake_event
        if wake_ev is None or (self._stop_event is not None and self._stop_event.is_set()):
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return

        if delay_seconds <= 0:
            wake_ev.set()
            return

        def _fire() -> None:
            handle_ref = getattr(_fire, "_handle", None)
            if handle_ref is not None:
                self._delayed_handles.discard(handle_ref)
            if not (self._stop_event and self._stop_event.is_set()):
                wake_ev.set()

        handle = loop.call_later(delay_seconds, _fire)
        setattr(_fire, "_handle", handle)
        self._delayed_handles.add(handle)

    async def start(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        settings: Settings,
    ) -> None:
        if self.is_running():
            return
        self._stop_event = asyncio.Event()
        self._wake_event = asyncio.Event()
        self._cycle_lock = asyncio.Lock()
        self._last_safety_scan_monotonic = None
        # Trigger an immediate boot pass to ensure Drive channel registration & pending jobs drain.
        self._wake_event.set()
        self._task = asyncio.create_task(
            self._run_loop(session_factory, settings),
            name="lh2-embedded-worker",
        )
        logger.info("Embedded pipeline worker loop started")

    async def stop(self) -> None:
        for h in list(self._delayed_handles):
            h.cancel()
        self._delayed_handles.clear()

        if self._stop_event is not None:
            self._stop_event.set()
        if self._wake_event is not None:
            self._wake_event.set()
        if self._task is not None:
            try:
                await asyncio.wait_for(self._task, timeout=15.0)
            except asyncio.TimeoutError:
                self._task.cancel()
                try:
                    await self._task
                except BaseException:
                    pass
            finally:
                self._task = None
        self._stop_event = None
        self._wake_event = None
        self._cycle_lock = None
        logger.info("Embedded pipeline worker loop stopped")

    async def run_once_cycle(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        settings: Settings,
        *,
        force_safety_scan: bool = False,
    ) -> dict[str, int]:
        lock = self._cycle_lock or asyncio.Lock()
        async with lock:
            await ensure_active_sources(session_factory, settings)

            now_mono = time.monotonic()
            scan_interval = float(settings.ingestion_safety_scan_interval_seconds)
            if (
                force_safety_scan
                or self._last_safety_scan_monotonic is None
                or (now_mono - self._last_safety_scan_monotonic) >= scan_interval
            ):
                await SafetyScanWorker(session_factory, settings=settings).enqueue_all_active_sources()
                self._last_safety_scan_monotonic = now_mono

            reconcile_outcomes = await ReconciliationWorker(
                session_factory,
                worker_id="embedded-reconcile",
                settings=settings,
            ).drain(max_items=_RECONCILE_MAX_ITEMS, max_seconds=_RECONCILE_MAX_SECONDS)
            reconcile_count = len(reconcile_outcomes)

            outbox_count = await OutboxWorker(
                session_factory,
                worker_id="embedded-outbox",
                settings=settings,
            ).drain(batch_size=_OUTBOX_BATCH_SIZE, max_batches=_OUTBOX_MAX_BATCHES)

            intel_completed = 0
            retried_syncs = 0
            if has_any_llm_key(settings):
                intel = IntelligenceWorker(
                    session_factory,
                    worker_id="embedded-intel",
                    settings=settings,
                )
                retried_syncs = await intel.retry_failed_sheet_syncs(limit=_RETRY_SYNC_LIMIT)
                outcomes = await intel.run_batch(
                    max_jobs=settings.embedded_worker_max_jobs_per_cycle,
                    max_seconds=_INTEL_MAX_SECONDS,
                )
                intel_completed = len(outcomes)

            return {
                "reconciled": reconcile_count,
                "outbox": outbox_count,
                "retried_syncs": retried_syncs,
                "intelligence_processed": intel_completed,
            }

    async def _run_loop(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        settings: Settings,
    ) -> None:
        assert self._stop_event is not None
        assert self._wake_event is not None
        poll_interval = float(settings.embedded_worker_poll_seconds)

        # Short startup grace delay so HTTP server answers health checks first.
        try:
            await asyncio.wait_for(self._stop_event.wait(), timeout=2.0)
            return
        except asyncio.TimeoutError:
            pass

        while not self._stop_event.is_set():
            self._wake_event.clear()
            try:
                summary = await self.run_once_cycle(session_factory, settings)
                has_more = (
                    summary["reconciled"] >= _RECONCILE_MAX_ITEMS
                    or summary["outbox"] >= (_OUTBOX_BATCH_SIZE * _OUTBOX_MAX_BATCHES)
                    or summary["retried_syncs"] >= _RETRY_SYNC_LIMIT
                    or summary["intelligence_processed"]
                    >= settings.embedded_worker_max_jobs_per_cycle
                )
                if has_more:
                    # Drain follow-up chunks right away while a stage hit its cycle cap.
                    continue
            except Exception as exc:
                logger.exception(
                    "Embedded worker cycle failed; retrying after poll interval",
                    extra={"error": str(exc)},
                )

            wake_wait = asyncio.create_task(self._wake_event.wait())
            stop_wait = asyncio.create_task(self._stop_event.wait())
            try:
                done, pending = await asyncio.wait(
                    {wake_wait, stop_wait},
                    timeout=poll_interval,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                for p in pending:
                    p.cancel()
            except asyncio.CancelledError:
                wake_wait.cancel()
                stop_wait.cancel()
                break


embedded_worker_controller = EmbeddedPipelineCoordinator()
