import uuid
from datetime import datetime, timedelta
from typing import Optional

from sqlalchemy import and_, or_, select, text, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.database.base import utc_now
from app.models.ingestion_run import IngestionRun
from app.models.reconciliation_request import ReconciliationRequest


class RunRepository:
    async def try_acquire_source_lock(
        self, session: AsyncSession, source_id: uuid.UUID
    ) -> bool:
        """Acquire a transaction-scoped PostgreSQL advisory lock for a source."""
        result = await session.execute(
            text("SELECT pg_try_advisory_xact_lock(hashtext(:key))"),
            {"key": f"lh2_reconcile:{source_id}"},
        )
        return bool(result.scalar_one())

    async def enqueue_request(
        self,
        session: AsyncSession,
        *,
        source_id: uuid.UUID,
        trigger_type: str,
        debounce_seconds: int = 0,
        max_debounce_seconds: int = 60,
        priority: int = 0,
    ) -> ReconciliationRequest:
        """Durably enqueue or coalesce a reconciliation request for a source."""
        now = utc_now()
        target_available_at = now + timedelta(seconds=debounce_seconds)

        # Serialize concurrent enqueue calls for the same source inside this transaction.
        await session.execute(
            text("SELECT pg_advisory_xact_lock(hashtext(:key))"),
            {"key": f"lh2_enqueue:{source_id}"},
        )

        active_stmt = (
            select(ReconciliationRequest)
            .where(
                ReconciliationRequest.source_id == source_id,
                ReconciliationRequest.status.in_(("pending", "running", "retry")),
            )
            .with_for_update()
        )
        existing = (await session.execute(active_stmt)).scalar_one_or_none()

        if existing is None:
            req = ReconciliationRequest(
                source_id=source_id,
                trigger_type=trigger_type,
                status="pending",
                priority=priority,
                requested_at=now,
                last_triggered_at=now,
                debounce_until=target_available_at if debounce_seconds > 0 else None,
                available_at=target_available_at,
                attempt_count=0,
                generation=1,
                rerun_requested=False,
                lease_generation=0,
            )
            session.add(req)
            await session.flush()
            return req

        existing.last_triggered_at = now
        if existing.status == "running":
            # Never discard signals arriving while a worker is actively reconciling.
            existing.rerun_requested = True
            existing.priority = max(existing.priority, priority)
            await session.flush()
            return existing

        # Pending or retry: coalesce into the single active request.
        existing.priority = max(existing.priority, priority)
        if trigger_type == "manual":
            # Manual runs execute immediately without extending debounce.
            existing.available_at = min(existing.available_at, now)
            existing.debounce_until = None
            existing.trigger_type = "manual"
        elif trigger_type == "drive_notification":
            max_allowed = existing.requested_at + timedelta(seconds=max_debounce_seconds)
            debounced = max(
                existing.available_at,
                min(target_available_at, max_allowed),
            )
            existing.available_at = debounced
            existing.debounce_until = debounced
        else:
            existing.available_at = min(existing.available_at, target_available_at)
        await session.flush()
        return existing

    async def claim_next_request(
        self,
        session: AsyncSession,
        *,
        worker_id: str,
        lease_seconds: int,
    ) -> Optional[ReconciliationRequest]:
        """Atomically claim one ready request or recover an expired running lease."""
        now = utc_now()
        stmt = (
            select(ReconciliationRequest)
            .where(
                or_(
                    and_(
                        ReconciliationRequest.status.in_(("pending", "retry")),
                        ReconciliationRequest.available_at <= now,
                    ),
                    and_(
                        ReconciliationRequest.status == "running",
                        ReconciliationRequest.lease_expires_at.is_not(None),
                        ReconciliationRequest.lease_expires_at <= now,
                    ),
                )
            )
            .order_by(
                ReconciliationRequest.priority.desc(),
                ReconciliationRequest.available_at.asc(),
            )
            .limit(1)
            .with_for_update(skip_locked=True)
        )
        req = (await session.execute(stmt)).scalar_one_or_none()
        if req is None:
            return None

        req.status = "running"
        req.locked_by = worker_id
        req.lease_expires_at = now + timedelta(seconds=lease_seconds)
        req.lease_generation += 1
        req.attempt_count += 1
        await session.flush()
        return req

    async def renew_lease(
        self,
        session: AsyncSession,
        *,
        request_id: uuid.UUID,
        worker_id: str,
        lease_generation: int,
        lease_seconds: int,
    ) -> bool:
        now = utc_now()
        result = await session.execute(
            update(ReconciliationRequest)
            .where(
                ReconciliationRequest.id == request_id,
                ReconciliationRequest.status == "running",
                ReconciliationRequest.locked_by == worker_id,
                ReconciliationRequest.lease_generation == lease_generation,
            )
            .values(lease_expires_at=now + timedelta(seconds=lease_seconds))
        )
        return result.rowcount == 1

    async def complete_request(
        self,
        session: AsyncSession,
        *,
        request_id: uuid.UUID,
        rerun_debounce_seconds: int,
    ) -> None:
        req = await session.get(ReconciliationRequest, request_id, with_for_update=True)
        if req is None:
            return
        now = utc_now()
        if req.rerun_requested:
            # Re-queue cleanly as next generation so edits arriving mid-run are reconciled.
            next_available = now + timedelta(seconds=rerun_debounce_seconds)
            req.status = "pending"
            req.rerun_requested = False
            req.attempt_count = 0
            req.generation += 1
            req.requested_at = now
            req.debounce_until = next_available if rerun_debounce_seconds > 0 else None
            req.available_at = next_available
            req.locked_by = None
            req.lease_expires_at = None
            req.last_error = None
        else:
            req.status = "completed"
            req.debounce_until = None
            req.locked_by = None
            req.lease_expires_at = None
            req.last_error = None
        await session.flush()

    async def mark_request_failed_or_retry(
        self,
        session: AsyncSession,
        *,
        request_id: uuid.UUID,
        error_message: str,
        retryable: bool,
        max_attempts: int,
        backoff_base_seconds: int,
        backoff_max_seconds: int,
        retry_after_seconds: Optional[float] = None,
    ) -> str:
        req = await session.get(ReconciliationRequest, request_id, with_for_update=True)
        if req is None:
            return "failed"
        now = utc_now()
        req.locked_by = None
        req.lease_expires_at = None
        req.last_error = error_message[:4000]

        if retryable and req.attempt_count < max_attempts:
            delay = (
                retry_after_seconds
                if retry_after_seconds is not None
                else min(
                    backoff_max_seconds,
                    backoff_base_seconds * (2 ** max(0, req.attempt_count - 1)),
                )
            )
            req.status = "retry"
            req.available_at = now + timedelta(seconds=delay)
            await session.flush()
            return "retry_pending"

        req.status = "failed"
        await session.flush()
        return "failed"

    async def create_run(
        self,
        session: AsyncSession,
        *,
        source_id: uuid.UUID,
        request_id: Optional[uuid.UUID],
        trigger_type: str,
        lease_generation: Optional[int] = None,
    ) -> IngestionRun:
        run = IngestionRun(
            source_id=source_id,
            request_id=request_id,
            trigger_type=trigger_type,
            status="started",
            lease_generation=lease_generation,
            started_at=utc_now(),
        )
        session.add(run)
        await session.flush()
        return run

    async def update_run_status(
        self,
        session: AsyncSession,
        *,
        run_id: uuid.UUID,
        status: str,
        consistency_status: Optional[str] = None,
        error_code: Optional[str] = None,
        error_message: Optional[str] = None,
        completed_at: Optional[datetime] = None,
    ) -> None:
        values: dict[str, object] = {"status": status}
        if consistency_status is not None:
            values["consistency_status"] = consistency_status
        if error_code is not None:
            values["error_code"] = error_code[:100]
        if error_message is not None:
            values["error_message"] = error_message[:4000]
        if completed_at is not None:
            values["completed_at"] = completed_at
        await session.execute(
            update(IngestionRun).where(IngestionRun.id == run_id).values(**values)
        )

    async def list_recent_runs(
        self, session: AsyncSession, source_id: uuid.UUID, *, limit: int = 20
    ) -> list[IngestionRun]:
        result = await session.execute(
            select(IngestionRun)
            .where(IngestionRun.source_id == source_id)
            .order_by(IngestionRun.started_at.desc())
            .limit(limit)
        )
        return list(result.scalars().all())
