import asyncio
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Optional

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings
from app.core.logging import get_logger
from app.database.base import utc_now
from app.integrations.google_sheets.client import GoogleClientFactory
from app.integrations.google_sheets.revision import capture_drive_revision
from app.integrations.google_sheets.snapshot_reader import (
    GoogleSheetsSnapshotReader,
    SnapshotReader,
)
from app.integrations.google_sheets.writer import format_sheet_timestamp
from app.models.source_company_record import SourceCompanyRecord
from app.models.spreadsheet_source import DataSource, SourceCheckpoint
from app.modules.ingestion.repositories.run_repository import RunRepository
from app.modules.ingestion.repositories.source_repository import SourceRepository
from app.modules.ingestion.services.validation_service import validate_and_prepare_rows
from app.modules.ingestion.workers.outbox_worker import OutboxWorker
from app.modules.ingestion.workers.reconciliation_worker import ReconciliationWorker

logger = get_logger(__name__)


async def ensure_active_sources(
    session_factory: async_sessionmaker[AsyncSession],
    settings: Settings,
) -> list[DataSource]:
    """Return active DataSources, auto-registering settings.google_sheet_id if none exist."""
    source_repo = SourceRepository()
    async with session_factory() as session:
        async with session.begin():
            active = await source_repo.list_active_sources(session)
            if active:
                return active
            if not settings.google_sheet_id:
                return []
            existing = await source_repo.get_source_by_spreadsheet_id(
                session, settings.google_sheet_id
            )
            if existing is not None:
                if existing.status != "active":
                    return []
                return [existing]
            source = DataSource(
                name="LH2 Google Sheet",
                provider="google_sheets",
                spreadsheet_id=settings.google_sheet_id,
                worksheet_name=settings.google_sheets_worksheet,
                range_config={"range": settings.google_sheets_range},
                schema_version=1,
                column_mapping={},
                required_columns=["source_row_id", "company_name", "website"],
                status="active",
            )
            session.add(source)
            await session.flush()
            return [source]


@dataclass
class _ProbeCacheEntry:
    cache_key: tuple[int, str, str, str]
    stored_at: float
    payload: dict[str, Any]


class SheetProbeService:
    """Coalesced, short-TTL read-only probe comparing live Google Sheets vs Postgres."""

    def __init__(self, *, cache_ttl_seconds: float = 25.0) -> None:
        self._ttl = cache_ttl_seconds
        self._lock = asyncio.Lock()
        self._cache: Optional[_ProbeCacheEntry] = None

    def invalidate(self) -> None:
        self._cache = None

    async def check_sheet(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        settings: Settings,
        *,
        force: bool = False,
        snapshot_reader: Optional[SnapshotReader] = None,
        client_factory: Optional[GoogleClientFactory] = None,
    ) -> dict[str, Any]:
        async with self._lock:
            now_dt = utc_now()
            tz_name = settings.sheet_timezone

            async with session_factory() as session:
                sources = list(
                    (
                        await session.execute(
                            select(DataSource).order_by(DataSource.created_at.desc())
                        )
                    )
                    .scalars()
                    .all()
                )
                primary = next(
                    (s for s in sources if s.status == "active"),
                    sources[0] if sources else None,
                )
                spreadsheet_id = (
                    primary.spreadsheet_id
                    if primary is not None
                    else (settings.google_sheet_id or "")
                )
                worksheet_name = (
                    primary.worksheet_name
                    if primary is not None
                    else settings.google_sheets_worksheet
                )
                range_config = (
                    dict(primary.range_config or {})
                    if primary is not None
                    else {"range": settings.google_sheets_range}
                )
                range_str = str(range_config.get("range") or settings.google_sheets_range)
                column_mapping = (
                    dict(primary.column_mapping or {}) or None if primary else None
                )
                required_columns = (
                    list(primary.required_columns or []) or None if primary else None
                )

                checkpoint_token: Optional[str] = None
                existing_records: list[SourceCompanyRecord] = []
                if primary is not None:
                    cp = await session.get(SourceCheckpoint, primary.id)
                    checkpoint_token = cp.last_processed_revision if cp else None
                    existing_records = list(
                        (
                            await session.execute(
                                select(SourceCompanyRecord).where(
                                    SourceCompanyRecord.source_id == primary.id
                                )
                            )
                        )
                        .scalars()
                        .all()
                    )

            if not spreadsheet_id or (
                snapshot_reader is None and not settings.google_service_account_json
            ):
                return {
                    "configured": False,
                    "probe_status": "unconfigured",
                    "checked_at": format_sheet_timestamp(now_dt, tz_name),
                    "cached": False,
                    "has_changes": False,
                    "pending_sync_count": 0,
                    "new_count": 0,
                    "modified_count": 0,
                    "metadata_only_count": 0,
                    "unchanged_count": len(existing_records),
                    "missing_count": 0,
                    "invalid_count": 0,
                    "sheet_total_rows": 0,
                    "db_active_count": sum(
                        1 for r in existing_records if r.source_status in {"active", "suspected_missing"}
                    ),
                    "preview_changes": [],
                    "invalid_preview": [],
                    "fast_path": None,
                    "error": "Google Sheet ID or service account credentials not configured.",
                }

            cache_key = (id(session_factory), spreadsheet_id, worksheet_name, range_str)
            if (
                not force
                and snapshot_reader is None
                and self._cache is not None
                and self._cache.cache_key == cache_key
                and (time.monotonic() - self._cache.stored_at) < self._ttl
            ):
                return {**self._cache.payload, "cached": True}

            db_active_count = sum(
                1 for r in existing_records if r.source_status in {"active", "suspected_missing"}
            )

            # Tier 1: Lightweight Drive revision fast-path when checkpoint matches and not forced.
            if (
                not force
                and snapshot_reader is None
                and primary is not None
                and checkpoint_token is not None
            ):
                try:
                    factory = client_factory or GoogleClientFactory(settings=settings)
                    drive_token = await asyncio.to_thread(
                        lambda: capture_drive_revision(
                            factory.build_drive_service(),
                            spreadsheet_id,
                            max_retries=settings.google_sheets_max_retries,
                        ).token()
                    )
                    if drive_token is not None and drive_token == checkpoint_token:
                        payload = {
                            "configured": True,
                            "probe_status": "checked",
                            "checked_at": format_sheet_timestamp(utc_now(), tz_name),
                            "cached": False,
                            "has_changes": False,
                            "pending_sync_count": 0,
                            "new_count": 0,
                            "modified_count": 0,
                            "metadata_only_count": 0,
                            "unchanged_count": db_active_count,
                            "missing_count": 0,
                            "invalid_count": 0,
                            "sheet_total_rows": db_active_count,
                            "db_active_count": db_active_count,
                            "preview_changes": [],
                            "invalid_preview": [],
                            "fast_path": "drive_revision_match",
                            "error": None,
                        }
                        self._cache = _ProbeCacheEntry(
                            cache_key=cache_key,
                            stored_at=time.monotonic(),
                            payload=payload,
                        )
                        return payload
                except Exception as exc:
                    logger.warning("Drive revision probe failed; falling back to snapshot probe", extra={"error": str(exc)})

            # Tier 2: Read snapshot A:E cleanly and compare SHA-256 hashes in memory (read-only).
            try:
                reader = snapshot_reader or GoogleSheetsSnapshotReader(
                    client_factory=client_factory or GoogleClientFactory(settings=settings),
                    max_retries=settings.google_sheets_max_retries,
                    max_revision_retries=settings.ingestion_max_revision_retries,
                )
                raw_snapshot = await reader.read_snapshot(
                    spreadsheet_id=spreadsheet_id,
                    worksheet_name=worksheet_name,
                    range_config=range_config,
                    column_mapping=column_mapping,
                    required_columns=required_columns,
                )
                prepared = validate_and_prepare_rows(raw_snapshot.rows)
            except Exception as exc:
                return {
                    "configured": True,
                    "probe_status": "error",
                    "checked_at": format_sheet_timestamp(utc_now(), tz_name),
                    "cached": False,
                    "has_changes": False,
                    "pending_sync_count": 0,
                    "new_count": 0,
                    "modified_count": 0,
                    "metadata_only_count": 0,
                    "unchanged_count": db_active_count,
                    "missing_count": 0,
                    "invalid_count": 0,
                    "sheet_total_rows": 0,
                    "db_active_count": db_active_count,
                    "preview_changes": [],
                    "invalid_preview": [],
                    "fast_path": None,
                    "error": str(exc),
                }

            existing_by_id = {r.source_row_id: r for r in existing_records}
            seen_ids: set[str] = set()
            preview_changes: list[dict[str, str]] = []
            invalid_preview: list[dict[str, Any]] = []

            new_count = 0
            modified_count = 0
            metadata_only_count = 0
            unchanged_count = 0
            reactivated_count = 0
            invalid_count = 0

            for row in prepared:
                if row.validation_status != "valid":
                    invalid_count += 1
                    if len(invalid_preview) < 5:
                        err_msg = (
                            row.validation_errors[0].get("message", "Invalid row")
                            if row.validation_errors
                            else "Invalid row"
                        )
                        invalid_preview.append(
                            {
                                "row_number": row.row_number,
                                "source_row_id": row.source_row_id,
                                "error": err_msg,
                            }
                        )
                    continue

                seen_ids.add(row.source_row_id)
                norm = row.normalized_data or {}
                existing_rec = existing_by_id.get(row.source_row_id)
                if existing_rec is None:
                    new_count += 1
                    if len(preview_changes) < 6:
                        preview_changes.append(
                            {
                                "source_row_id": row.source_row_id,
                                "company_name": str(norm.get("company_name") or ""),
                                "website": str(norm.get("website") or ""),
                                "change_type": "new",
                            }
                        )
                elif row.company_data_hash != existing_rec.company_data_hash:
                    modified_count += 1
                    if len(preview_changes) < 6:
                        preview_changes.append(
                            {
                                "source_row_id": row.source_row_id,
                                "company_name": str(norm.get("company_name") or ""),
                                "website": str(norm.get("website") or ""),
                                "change_type": "modified",
                            }
                        )
                elif row.metadata_hash != existing_rec.metadata_hash:
                    metadata_only_count += 1
                elif existing_rec.source_status in {"suspected_missing", "inactive"}:
                    reactivated_count += 1
                    if len(preview_changes) < 6:
                        preview_changes.append(
                            {
                                "source_row_id": row.source_row_id,
                                "company_name": str(norm.get("company_name") or ""),
                                "website": str(norm.get("website") or ""),
                                "change_type": "reactivated",
                            }
                        )
                else:
                    unchanged_count += 1

            missing_count = sum(
                1
                for r in existing_records
                if r.source_status in {"active", "suspected_missing"}
                and r.source_row_id not in seen_ids
            )
            pending_sync_count = new_count + modified_count + reactivated_count
            has_changes = (
                pending_sync_count + metadata_only_count + missing_count
            ) > 0

            payload = {
                "configured": True,
                "probe_status": "checked",
                "checked_at": format_sheet_timestamp(utc_now(), tz_name),
                "cached": False,
                "has_changes": has_changes,
                "pending_sync_count": pending_sync_count,
                "new_count": new_count,
                "modified_count": modified_count + reactivated_count,
                "metadata_only_count": metadata_only_count,
                "unchanged_count": unchanged_count,
                "missing_count": missing_count,
                "invalid_count": invalid_count,
                "sheet_total_rows": len(prepared),
                "db_active_count": db_active_count,
                "preview_changes": preview_changes,
                "invalid_preview": invalid_preview,
                "fast_path": "snapshot_diff",
                "error": None,
            }
            if snapshot_reader is None:
                self._cache = _ProbeCacheEntry(
                    cache_key=cache_key,
                    stored_at=time.monotonic(),
                    payload=payload,
                )
            return payload


@dataclass
class _RunnerState:
    running: bool = False
    task_id: Optional[str] = None
    stage: str = "idle"
    started_at: Optional[datetime] = None
    finished_at: Optional[datetime] = None
    last_outcome: Optional[dict[str, Any]] = None
    last_error: Optional[str] = None
    task: Optional[asyncio.Task[None]] = field(default=None, repr=False)


class BackgroundPipelineController:
    """Single-flight background pipeline launcher with graceful FastAPI shutdown."""

    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._state = _RunnerState()

    def get_status(self, *, tz_name: str = "Asia/Kolkata") -> dict[str, Any]:
        return {
            "running": self._state.running,
            "task_id": self._state.task_id,
            "stage": self._state.stage,
            "started_at": format_sheet_timestamp(self._state.started_at, tz_name),
            "finished_at": format_sheet_timestamp(self._state.finished_at, tz_name),
            "last_outcome": self._state.last_outcome,
            "last_error": self._state.last_error,
        }

    async def start(
        self,
        *,
        session_factory: async_sessionmaker[AsyncSession],
        settings: Settings,
        probe_service: Optional[SheetProbeService] = None,
        max_jobs: int = 200,
        max_seconds: float = 1800.0,
    ) -> dict[str, Any]:
        async with self._lock:
            if self._state.running and self._state.task is not None and not self._state.task.done():
                return {
                    "status": "already_running",
                    "active_run": self.get_status(tz_name=settings.sheet_timezone),
                }

            task_id = f"run-{uuid.uuid4().hex[:10]}"
            self._state.running = True
            self._state.task_id = task_id
            self._state.stage = "starting"
            self._state.started_at = utc_now()
            self._state.finished_at = None
            self._state.last_error = None
            self._state.last_outcome = None
            self._state.task = asyncio.create_task(
                self._execute(
                    session_factory=session_factory,
                    settings=settings,
                    probe_service=probe_service,
                    max_jobs=max_jobs,
                    max_seconds=max_seconds,
                )
            )
            return {
                "status": "started",
                "active_run": self.get_status(tz_name=settings.sheet_timezone),
            }

    async def _execute(
        self,
        *,
        session_factory: async_sessionmaker[AsyncSession],
        settings: Settings,
        probe_service: Optional[SheetProbeService],
        max_jobs: int,
        max_seconds: float,
    ) -> None:
        from app.pipeline import IntelligenceWorker, has_any_llm_key

        try:
            self._state.stage = "reconciling"
            run_repo = RunRepository()
            sources = await ensure_active_sources(session_factory, settings)
            sources_enqueued = 0
            if sources:
                async with session_factory() as session:
                    async with session.begin():
                        for src in sources:
                            await run_repo.enqueue_request(
                                session,
                                source_id=src.id,
                                trigger_type="manual",
                                debounce_seconds=0,
                                max_debounce_seconds=settings.ingestion_max_debounce_seconds,
                                priority=20,
                            )
                            sources_enqueued += 1

            reconciler = ReconciliationWorker(session_factory, settings=settings)
            reconcile_outcomes = await reconciler.drain(
                max_items=50,
                max_seconds=min(90.0, max_seconds),
            )
            if probe_service is not None:
                probe_service.invalidate()

            self._state.stage = "dispatching_outbox"
            outbox_worker = OutboxWorker(session_factory, settings=settings)
            outbox_dispatched = await outbox_worker.drain(max_batches=50)

            sheet_retries_synced = 0
            processed_jobs = 0
            skipped_reason: Optional[str] = None

            if not has_any_llm_key(settings):
                skipped_reason = (
                    "No LLM provider configured (Gemini / Groq / Cerebras / OpenRouter / Fallback / Ollama)."
                )
            else:
                self._state.stage = "researching"
                intel_worker = IntelligenceWorker(session_factory, settings=settings)
                sheet_retries_synced = await intel_worker.retry_failed_sheet_syncs()
                outcomes = await intel_worker.run_batch(
                    max_jobs=max_jobs,
                    max_seconds=max_seconds,
                )
                processed_jobs = len(outcomes)

            self._state.last_outcome = {
                "sources_enqueued": sources_enqueued,
                "reconciled_runs": len(reconcile_outcomes),
                "outbox_dispatched": outbox_dispatched,
                "sheet_retries_synced": sheet_retries_synced,
                "processed_jobs": processed_jobs,
                "research_skipped_reason": skipped_reason,
            }
        except asyncio.CancelledError:
            self._state.last_error = "Cancelled during server shutdown"
            raise
        except Exception as exc:
            logger.exception("Background pipeline run failed", extra={"error": str(exc)})
            self._state.last_error = str(exc)
        finally:
            if probe_service is not None:
                probe_service.invalidate()
            self._state.running = False
            self._state.stage = "idle"
            self._state.finished_at = utc_now()

    async def shutdown(self) -> None:
        task = self._state.task
        if task is not None and not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass


sheet_probe_service = SheetProbeService()
pipeline_controller = BackgroundPipelineController()
