import time
import uuid
from dataclasses import dataclass
from typing import Optional

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings, get_settings
from app.core.logging import get_logger
from app.core.metrics import metrics
from app.database.base import utc_now
from app.integrations.google_sheets.client import (
    GoogleIntegrationError,
    PermanentGoogleAPIError,
    TransientGoogleAPIError,
)
from app.integrations.google_sheets.revision import parse_drive_version
from app.integrations.google_sheets.snapshot_reader import (
    GoogleSheetsSnapshotReader,
    REQUIRED_CANONICAL_HEADERS,
    SnapshotReader,
)
from app.models.ingestion_anomaly import IngestionAnomaly
from app.models.ingestion_run import IngestionRun
from app.models.reconciliation_request import ReconciliationRequest
from app.models.spreadsheet_source import SourceCheckpoint
from app.modules.ingestion.repositories.run_repository import RunRepository
from app.modules.ingestion.repositories.source_repository import SourceRepository
from app.modules.ingestion.repositories.staging_repository import StagingRepository
from app.modules.ingestion.services.synchronisation_service import (
    SynchronisationService,
    SyncSummary,
)
from app.modules.ingestion.services.validation_service import validate_and_prepare_rows

logger = get_logger(__name__)


@dataclass(frozen=True)
class ReconciliationOutcome:
    run_id: uuid.UUID
    source_id: uuid.UUID
    status: str  # completed | retry_pending | failed | skipped_locked
    summary: Optional[SyncSummary] = None
    error: Optional[str] = None


class ReconciliationService:
    """Orchestrates hybrid reconciliation across explicit PostgreSQL transaction boundaries."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        snapshot_reader: Optional[SnapshotReader] = None,
        *,
        settings: Optional[Settings] = None,
    ) -> None:
        self._session_factory = session_factory
        self._settings = settings or get_settings()
        self._snapshot_reader = snapshot_reader or GoogleSheetsSnapshotReader(
            max_retries=self._settings.google_sheets_max_retries,
            max_revision_retries=self._settings.ingestion_max_revision_retries,
        )
        self._source_repo = SourceRepository()
        self._run_repo = RunRepository()
        self._staging_repo = StagingRepository()
        self._sync_service = SynchronisationService(self._source_repo)

    async def process_request(
        self,
        request: ReconciliationRequest,
        *,
        worker_id: str,
    ) -> ReconciliationOutcome:
        started_monotonic = time.monotonic()
        claim_generation = request.lease_generation
        lag_seconds = max(0.0, (utc_now() - request.requested_at).total_seconds())
        metrics.set_queue_lag(lag_seconds)

        # Transaction A: Verify source config and create run record with fencing generation.
        async with self._session_factory() as session:
            async with session.begin():
                lock_ok = await self._run_repo.try_acquire_source_lock(session, request.source_id)
                if not lock_ok:
                    logger.info(
                        "Skipping reconciliation; source lock held by another worker",
                        extra={"source_id": str(request.source_id), "request_id": str(request.id)},
                    )
                    return ReconciliationOutcome(
                        run_id=uuid.uuid4(),
                        source_id=request.source_id,
                        status="skipped_locked",
                    )
                source = await self._source_repo.get_source(session, request.source_id)
                if source is None or source.status != "active":
                    await self._run_repo.complete_request(
                        session,
                        request_id=request.id,
                        rerun_debounce_seconds=self._settings.ingestion_debounce_seconds,
                    )
                    return ReconciliationOutcome(
                        run_id=uuid.uuid4(),
                        source_id=request.source_id,
                        status="completed",
                    )
                run = await self._run_repo.create_run(
                    session,
                    source_id=source.id,
                    request_id=request.id,
                    trigger_type=request.trigger_type,
                    lease_generation=claim_generation,
                )
                await self._run_repo.update_run_status(session, run_id=run.id, status="reading")
                run_id = run.id
                spreadsheet_id = source.spreadsheet_id
                worksheet_name = source.worksheet_name
                range_config = dict(source.range_config or {})
                column_mapping = dict(source.column_mapping or {}) or None
                required_columns = list(source.required_columns or []) or None
                expected_schema_hash = source.schema_hash

        # External read (no DB transaction held open while calling Google APIs).
        try:
            raw_snapshot = await self._snapshot_reader.read_snapshot(
                spreadsheet_id=spreadsheet_id,
                worksheet_name=worksheet_name,
                range_config=range_config,
                column_mapping=column_mapping,
                required_columns=required_columns,
            )
            prepared_rows = validate_and_prepare_rows(raw_snapshot.rows)
        except TransientGoogleAPIError as exc:
            return await self._handle_failure(
                run_id=run_id,
                request_id=request.id,
                source_id=request.source_id,
                error_code="TRANSIENT_GOOGLE_API_ERROR",
                error_message=str(exc),
                retryable=True,
                retry_after_seconds=exc.retry_after_seconds,
                started_monotonic=started_monotonic,
            )
        except PermanentGoogleAPIError as exc:
            return await self._handle_failure(
                run_id=run_id,
                request_id=request.id,
                source_id=request.source_id,
                error_code="PERMANENT_GOOGLE_API_ERROR",
                error_message=str(exc),
                retryable=False,
                retry_after_seconds=None,
                started_monotonic=started_monotonic,
                anomaly_type="schema_change" if exc.__class__.__name__ == "SnapshotSchemaError" else None,
            )
        except Exception as exc:
            return await self._handle_failure(
                run_id=run_id,
                request_id=request.id,
                source_id=request.source_id,
                error_code="SNAPSHOT_READ_ERROR",
                error_message=str(exc),
                retryable=not isinstance(exc, GoogleIntegrationError),
                retry_after_seconds=None,
                started_monotonic=started_monotonic,
            )

        # Schema versioning guard: block on missing required columns; warn & continue on compatible extra columns.
        compatible_schema_warning: Optional[dict[str, object]] = None
        if expected_schema_hash is not None and raw_snapshot.schema_hash != expected_schema_hash:
            effective_required = required_columns or list(REQUIRED_CANONICAL_HEADERS)
            missing_required = [
                col for col in effective_required if col not in raw_snapshot.headers
            ]
            if missing_required:
                return await self._handle_failure(
                    run_id=run_id,
                    request_id=request.id,
                    source_id=request.source_id,
                    error_code="SCHEMA_VALIDATION_FAILED",
                    error_message=(
                        f"Breaking schema change: missing required columns {missing_required}"
                    ),
                    retryable=False,
                    retry_after_seconds=None,
                    started_monotonic=started_monotonic,
                    anomaly_type="schema_change",
                    anomaly_details={
                        "expected_schema_hash": expected_schema_hash,
                        "observed_schema_hash": raw_snapshot.schema_hash,
                        "observed_headers": list(raw_snapshot.headers),
                        "missing_required_columns": missing_required,
                        "compatible": False,
                    },
                )
            compatible_schema_warning = {
                "expected_schema_hash": expected_schema_hash,
                "observed_schema_hash": raw_snapshot.schema_hash,
                "observed_headers": list(raw_snapshot.headers),
                "compatible": True,
            }

        rows_received = len(prepared_rows)
        rows_valid = sum(1 for r in prepared_rows if r.validation_status == "valid")
        rows_invalid = rows_received - rows_valid
        duplicate_id_count = sum(
            1
            for r in prepared_rows
            if any(err.get("code") == "duplicate_source_row_id" for err in r.validation_errors)
        )

        # Transaction B: Persist immutable incoming snapshot and bulk-insert staging rows.
        try:
            async with self._session_factory() as session:
                async with session.begin():
                    renewed = await self._run_repo.renew_lease(
                        session,
                        request_id=request.id,
                        worker_id=worker_id,
                        lease_generation=claim_generation,
                        lease_seconds=self._settings.ingestion_lease_seconds,
                    )
                    if not renewed:
                        return await self._abort_lease_lost(
                            session,
                            run_id=run_id,
                            request_id=request.id,
                            source_id=request.source_id,
                            worker_id=worker_id,
                            claim_generation=claim_generation,
                        )
                    await self._run_repo.update_run_status(
                        session,
                        run_id=run_id,
                        status="staging",
                        consistency_status=raw_snapshot.consistency_status,
                    )
                    snapshot = await self._staging_repo.create_snapshot(
                        session,
                        run_id=run_id,
                        source_revision=raw_snapshot.source_revision,
                        source_revision_before=raw_snapshot.source_revision_before,
                        source_revision_after=raw_snapshot.source_revision_after,
                        consistency_status=raw_snapshot.consistency_status,
                        started_read_at=raw_snapshot.started_read_at,
                        completed_read_at=raw_snapshot.completed_read_at,
                        is_complete=raw_snapshot.is_complete,
                        schema_hash=raw_snapshot.schema_hash,
                        row_count=rows_received,
                        content_hash=raw_snapshot.content_hash,
                    )
                    await self._staging_repo.bulk_insert_staged_rows(
                        session,
                        snapshot_id=snapshot.id,
                        rows=[r.to_db_dict() for r in prepared_rows],
                    )
                    await self._run_repo.update_run_status(
                        session, run_id=run_id, status="reconciling"
                    )
        except Exception as exc:
            return await self._handle_failure(
                run_id=run_id,
                request_id=request.id,
                source_id=request.source_id,
                error_code="STAGING_ERROR",
                error_message=str(exc),
                retryable=True,
                retry_after_seconds=None,
                started_monotonic=started_monotonic,
            )

        # Transaction C: Strict fencing check (worker_id + lease_generation), detect, verify safety, apply.
        try:
            async with self._session_factory() as session:
                async with session.begin():
                    locked = await self._run_repo.try_acquire_source_lock(
                        session, request.source_id
                    )
                    if not locked:
                        raise RuntimeError("Could not acquire source lock for reconciliation commit")
                    current_req = await session.get(
                        ReconciliationRequest, request.id, with_for_update=True
                    )
                    if (
                        current_req is None
                        or current_req.status != "running"
                        or current_req.locked_by != worker_id
                        or current_req.lease_generation != claim_generation
                    ):
                        return await self._abort_lease_lost(
                            session,
                            run_id=run_id,
                            request_id=request.id,
                            source_id=request.source_id,
                            worker_id=worker_id,
                            claim_generation=claim_generation,
                        )
                    checkpoint = await session.get(SourceCheckpoint, request.source_id)
                    if checkpoint is not None:
                        committed_ver = parse_drive_version(checkpoint.last_processed_revision)
                        incoming_ver = parse_drive_version(snapshot.source_revision_after)
                        if (
                            committed_ver is not None
                            and incoming_ver is not None
                            and incoming_ver < committed_ver
                        ):
                            logger.warning(
                                "Rejecting stale snapshot older than committed checkpoint",
                                extra={
                                    "run_id": str(run_id),
                                    "committed_version": committed_ver,
                                    "incoming_version": incoming_ver,
                                },
                            )
                            await self._run_repo.update_run_status(
                                session,
                                run_id=run_id,
                                status="failed",
                                error_code="STALE_SNAPSHOT_VERSION",
                                error_message=(
                                    f"Incoming Drive version {incoming_ver} is older than "
                                    f"committed version {committed_ver}"
                                ),
                                completed_at=utc_now(),
                            )
                            await self._run_repo.complete_request(
                                session,
                                request_id=request.id,
                                rerun_debounce_seconds=self._settings.ingestion_debounce_seconds,
                            )
                            return ReconciliationOutcome(
                                run_id=run_id,
                                source_id=request.source_id,
                                status="skipped_locked",
                                error="Stale snapshot version",
                            )
                    if compatible_schema_warning is not None:
                        session.add(
                            IngestionAnomaly(
                                id=uuid.uuid4(),
                                source_id=request.source_id,
                                run_id=run_id,
                                anomaly_type="schema_change",
                                severity="warning",
                                details=compatible_schema_warning,
                                status="open",
                                created_at=utc_now(),
                            )
                        )
                    db_run = await session.get(IngestionRun, run_id)
                    assert db_run is not None
                    summary = await self._sync_service.apply_snapshot(
                        session,
                        source_id=request.source_id,
                        run=db_run,
                        snapshot=snapshot,
                        rows_received=rows_received,
                        rows_valid=rows_valid,
                        rows_invalid=rows_invalid,
                        duplicate_id_count=duplicate_id_count,
                        missing_confirmation_threshold=self._settings.ingestion_missing_confirmation_threshold,
                        allow_empty_snapshot_deletions=self._settings.ingestion_allow_empty_snapshot_deletions,
                        min_rows_for_drop_anomaly=self._settings.ingestion_min_rows_for_drop_anomaly,
                        max_missing_drop_ratio=self._settings.ingestion_max_missing_drop_ratio,
                        max_invalid_spike_ratio=self._settings.ingestion_max_invalid_spike_ratio,
                        max_duplicate_spike_count=self._settings.ingestion_max_duplicate_spike_count,
                        profile_version=self._settings.intelligence_target_profile_version,
                    )
                    await self._run_repo.complete_request(
                        session,
                        request_id=request.id,
                        rerun_debounce_seconds=self._settings.ingestion_debounce_seconds,
                    )
        except Exception as exc:
            return await self._handle_failure(
                run_id=run_id,
                request_id=request.id,
                source_id=request.source_id,
                error_code="SYNCHRONISATION_ERROR",
                error_message=str(exc),
                retryable=True,
                retry_after_seconds=None,
                started_monotonic=started_monotonic,
            )

        duration = time.monotonic() - started_monotonic
        metrics.inc_runs()
        metrics.observe_duration(duration)
        metrics.add_rows_processed(rows_received)
        logger.info(
            "Reconciliation run completed",
            extra={
                "run_id": str(run_id),
                "source_id": str(request.source_id),
                "worker_id": worker_id,
                "lease_generation": claim_generation,
                "consistency_status": raw_snapshot.consistency_status,
                "duration_s": round(duration, 4),
                "rows_received": summary.rows_received,
                "rows_new": summary.rows_new,
                "rows_modified": summary.rows_modified,
                "rows_unchanged": summary.rows_unchanged,
                "rows_missing": summary.rows_missing,
                "rows_invalid": summary.rows_invalid,
                "deactivated_count": summary.deactivated_count,
                "anomalies_recorded": summary.anomalies_recorded,
                "deletions_held": summary.deletions_held,
                "outbox_events_created": summary.outbox_events_created,
            },
        )
        return ReconciliationOutcome(
            run_id=run_id,
            source_id=request.source_id,
            status="completed",
            summary=summary,
        )

    async def _abort_lease_lost(
        self,
        session: AsyncSession,
        *,
        run_id: uuid.UUID,
        request_id: uuid.UUID,
        source_id: uuid.UUID,
        worker_id: str,
        claim_generation: int,
    ) -> ReconciliationOutcome:
        logger.warning(
            "Aborting stale reconciliation; lease generation superseded",
            extra={
                "run_id": str(run_id),
                "request_id": str(request_id),
                "worker_id": worker_id,
                "lease_generation": claim_generation,
            },
        )
        await self._run_repo.update_run_status(
            session,
            run_id=run_id,
            status="failed",
            error_code="LEASE_LOST",
            error_message="Worker lease expired or generation was superseded before commit",
            completed_at=utc_now(),
        )
        return ReconciliationOutcome(
            run_id=run_id,
            source_id=source_id,
            status="skipped_locked",
            error="Lease lost before commit",
        )

    async def _handle_failure(
        self,
        *,
        run_id: uuid.UUID,
        request_id: uuid.UUID,
        source_id: uuid.UUID,
        error_code: str,
        error_message: str,
        retryable: bool,
        retry_after_seconds: Optional[float],
        started_monotonic: float,
        anomaly_type: Optional[str] = None,
        anomaly_details: Optional[dict[str, object]] = None,
    ) -> ReconciliationOutcome:
        duration = time.monotonic() - started_monotonic
        metrics.inc_runs()
        metrics.inc_failures()
        metrics.observe_duration(duration)

        async with self._session_factory() as session:
            async with session.begin():
                if anomaly_type is not None:
                    session.add(
                        IngestionAnomaly(
                            id=uuid.uuid4(),
                            source_id=source_id,
                            run_id=run_id,
                            anomaly_type=anomaly_type,
                            severity="critical",
                            details=anomaly_details or {"error_message": error_message},
                            status="open",
                            created_at=utc_now(),
                        )
                    )
                final_status = await self._run_repo.mark_request_failed_or_retry(
                    session,
                    request_id=request_id,
                    error_message=error_message,
                    retryable=retryable,
                    max_attempts=self._settings.ingestion_max_attempts,
                    backoff_base_seconds=self._settings.ingestion_backoff_base_seconds,
                    backoff_max_seconds=self._settings.ingestion_backoff_max_seconds,
                    retry_after_seconds=retry_after_seconds,
                )
                await self._run_repo.update_run_status(
                    session,
                    run_id=run_id,
                    status=final_status,
                    error_code=error_code,
                    error_message=error_message,
                    completed_at=utc_now(),
                )

        logger.error(
            "Reconciliation run failed",
            extra={
                "run_id": str(run_id),
                "source_id": str(source_id),
                "error_code": error_code,
                "error_message": error_message,
                "status": final_status,
                "duration_s": round(duration, 4),
            },
        )
        return ReconciliationOutcome(
            run_id=run_id,
            source_id=source_id,
            status=final_status,
            error=error_message,
        )
