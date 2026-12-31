import uuid
from collections.abc import AsyncIterator
from datetime import datetime, timedelta, timezone
from typing import Any, Literal, Optional

from fastapi import APIRouter, Body, Depends, HTTPException, Query, status
from pydantic import BaseModel
from sqlalchemy import and_, desc, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings, get_settings
from app.core.embedded_worker import embedded_worker_controller
from app.core.security import require_admin_api_key, require_dashboard_read_access
from app.database.base import utc_now
from app.database.session import get_session_factory
from app.integrations.google_sheets.client import (
    PermanentGoogleAPIError,
    TransientGoogleAPIError,
)
from app.integrations.google_sheets.snapshot_reader import SnapshotReader
from app.integrations.google_sheets.writer import format_sheet_timestamp
from app.judge import derive_browser_verification_status
from app.models.company_intelligence import (
    EvidenceRecord,
    PipelineBatch,
    ResearchRun,
    SheetSyncLog,
    SignalTask,
    Verdict,
    VerdictEvidence,
)
from app.models.ingestion_run import IngestionRun
from app.models.intelligence_job import IntelligenceJob
from app.models.source_company_record import SourceCompanyRecord
from app.models.reconciliation_request import ReconciliationRequest
from app.models.spreadsheet_source import DataSource
from app.models.sync_run_item import SyncRunItem
from app.modules.ingestion.repositories.run_repository import RunRepository
from app.modules.ingestion.repositories.source_repository import SourceRepository
from app.services.sheet_probe import (
    SheetProbeService,
    connect_and_activate_source,
    ensure_active_sources,
    get_service_account_email,
    sheet_probe_service,
)

router = APIRouter(prefix="/api/v1", tags=["intelligence"])


def get_runtime_session_factory() -> async_sessionmaker[AsyncSession]:
    """Resolve async session factory or return 503 if DATABASE_URL is unset."""
    settings = get_settings()
    if not settings.database_url:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="DATABASE_URL is not configured",
        )
    return get_session_factory()


def get_runtime_settings() -> Settings:
    return get_settings()


def get_probe_service() -> SheetProbeService:
    return sheet_probe_service


def get_connect_snapshot_reader() -> Optional[SnapshotReader]:
    return None


async def get_api_db_session(
    factory: async_sessionmaker[AsyncSession] = Depends(get_runtime_session_factory),
) -> AsyncIterator[AsyncSession]:
    async with factory() as session:
        yield session


class PipelineRunRequest(BaseModel):
    source_id: Optional[uuid.UUID] = None
    enqueue_sources: bool = True


class ConnectSheetRequest(BaseModel):
    sheet_url_or_id: str
    name: Optional[str] = None
    worksheet_name: str = "Sheet1"
    range: str = "A:E"
    enqueue_sync: bool = False


async def _evidence_urls_by_verdict(
    session: AsyncSession, verdict_ids: list[uuid.UUID]
) -> dict[uuid.UUID, list[str]]:
    if not verdict_ids:
        return {}
    rows = (
        await session.execute(
            select(VerdictEvidence.verdict_id, EvidenceRecord.source_url)
            .join(EvidenceRecord, VerdictEvidence.evidence_id == EvidenceRecord.id)
            .where(VerdictEvidence.verdict_id.in_(verdict_ids))
        )
    ).all()
    grouped: dict[uuid.UUID, list[str]] = {}
    for verdict_id, source_url in rows:
        grouped.setdefault(verdict_id, [])
        if source_url not in grouped[verdict_id]:
            grouped[verdict_id].append(source_url)
    return grouped


def _serialize_verdict_summary(
    verdict: Verdict, evidence_urls: list[str]
) -> dict[str, Any]:
    return {
        "id": str(verdict.id),
        "research_run_id": str(verdict.research_run_id),
        "fit": verdict.fit,
        "fit_score": verdict.fit_score,
        "backend_score": float(verdict.backend_score),
        "confidence": verdict.confidence,
        "confidence_score": float(verdict.confidence_score),
        "reasoning": verdict.reasoning,
        "follow_up_question": verdict.follow_up_question,
        "evidence_urls": evidence_urls,
        "profile_version": verdict.profile_version,
        "prompt_version": verdict.prompt_version,
        "llm_provider": verdict.llm_provider,
        "llm_model": verdict.llm_model,
        "evaluated_at": verdict.created_at.isoformat(),
    }


def _latest_job_rows():
    ranked = (
        select(
            IntelligenceJob.source_record_id.label("source_record_id"),
            IntelligenceJob.id.label("job_id"),
            func.row_number()
            .over(
                partition_by=IntelligenceJob.source_record_id,
                order_by=(IntelligenceJob.created_at.desc(), IntelligenceJob.id.desc()),
            )
            .label("row_number"),
        )
        .subquery()
    )
    return (
        select(ranked.c.source_record_id, ranked.c.job_id)
        .where(ranked.c.row_number == 1)
        .subquery()
    )


def _latest_run_rows():
    ranked = (
        select(
            ResearchRun.source_company_record_id.label("source_record_id"),
            ResearchRun.id.label("run_id"),
            func.row_number()
            .over(
                partition_by=ResearchRun.source_company_record_id,
                order_by=(ResearchRun.started_at.desc(), ResearchRun.id.desc()),
            )
            .label("row_number"),
        )
        .subquery()
    )
    return (
        select(ranked.c.source_record_id, ranked.c.run_id)
        .where(ranked.c.row_number == 1)
        .subquery()
    )


def _latest_verdict_rows(latest_runs):
    ranked = (
        select(
            latest_runs.c.source_record_id,
            Verdict.id.label("verdict_id"),
            func.row_number()
            .over(
                partition_by=latest_runs.c.source_record_id,
                order_by=(Verdict.created_at.desc(), Verdict.id.desc()),
            )
            .label("row_number"),
        )
        .join(Verdict, Verdict.research_run_id == latest_runs.c.run_id)
        .subquery()
    )
    return (
        select(ranked.c.source_record_id, ranked.c.verdict_id)
        .where(ranked.c.row_number == 1)
        .subquery()
    )


@router.get("/companies", dependencies=[Depends(require_dashboard_read_access)])
async def list_companies(
    fit: Optional[
        Literal["fit", "partial_fit", "not_fit", "needs_review", "insufficient_data", "pending"]
    ] = Query(default=None),
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    session: AsyncSession = Depends(get_api_db_session),
) -> dict[str, Any]:
    """List companies using only each record's latest job, run, and verdict."""
    latest_jobs = _latest_job_rows()
    latest_runs = _latest_run_rows()
    latest_verdicts = _latest_verdict_rows(latest_runs)
    stmt = (
        select(SourceCompanyRecord, IntelligenceJob, ResearchRun, Verdict)
        .select_from(SourceCompanyRecord)
        .outerjoin(latest_jobs, latest_jobs.c.source_record_id == SourceCompanyRecord.id)
        .outerjoin(IntelligenceJob, IntelligenceJob.id == latest_jobs.c.job_id)
        .outerjoin(latest_runs, latest_runs.c.source_record_id == SourceCompanyRecord.id)
        .outerjoin(ResearchRun, ResearchRun.id == latest_runs.c.run_id)
        .outerjoin(latest_verdicts, latest_verdicts.c.source_record_id == SourceCompanyRecord.id)
        .outerjoin(Verdict, Verdict.id == latest_verdicts.c.verdict_id)
    )
    if fit == "pending":
        stmt = stmt.where(Verdict.id.is_(None))
    elif fit is not None:
        stmt = stmt.where(Verdict.fit == fit)

    total = int(
        (
            await session.execute(
                select(func.count()).select_from(stmt.order_by(None).subquery())
            )
        ).scalar_one()
    )
    rows = (
        await session.execute(
            stmt.order_by(SourceCompanyRecord.updated_at.desc(), SourceCompanyRecord.id.desc())
            .offset(offset)
            .limit(limit)
        )
    ).all()
    verdict_ids = [verdict.id for _, _, _, verdict in rows if verdict is not None]
    urls_by_verdict = await _evidence_urls_by_verdict(session, verdict_ids)
    items = []
    for rec, job, run, verdict in rows:
        items.append(
            {
                "source_row_id": rec.source_row_id,
                "source_id": str(rec.source_id),
                "source_record_id": str(rec.id),
                "company_id": str(rec.company_id) if rec.company_id else None,
                "company_name": rec.source_company_name,
                "website": rec.source_website,
                "notes": rec.source_notes,
                "source_status": rec.source_status,
                "latest_job": (
                    {
                        "id": str(job.id),
                        "status": job.status,
                        "execution_stage": job.execution_stage,
                        "sheet_writeback_status": job.sheet_writeback_status,
                    }
                    if job
                    else None
                ),
                "latest_research_run": (
                    {
                        "id": str(run.id),
                        "status": run.status,
                        "browser_verified": run.browser_verified,
                        "started_at": run.started_at.isoformat(),
                        "completed_at": run.completed_at.isoformat() if run.completed_at else None,
                    }
                    if run
                    else None
                ),
                "latest_verdict": (
                    _serialize_verdict_summary(verdict, urls_by_verdict.get(verdict.id, []))
                    if verdict
                    else None
                ),
            }
        )
    return {"count": total, "items": items}


@router.get("/companies/{source_record_id}", dependencies=[Depends(require_dashboard_read_access)])
async def get_company_detail(
    source_record_id: uuid.UUID,
    session: AsyncSession = Depends(get_api_db_session),
) -> dict[str, Any]:
    """Retrieve a company's research runs, separated signals, evidence, verdict, and sync logs."""
    rec = await session.get(SourceCompanyRecord, source_record_id)
    if rec is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Company record not found",
        )

    latest_job = (
        await session.execute(
            select(IntelligenceJob)
            .where(IntelligenceJob.source_record_id == rec.id)
            .order_by(IntelligenceJob.created_at.desc())
            .limit(1)
        )
    ).scalar_one_or_none()

    latest_run = (
        await session.execute(
            select(ResearchRun)
            .where(ResearchRun.source_company_record_id == rec.id)
            .order_by(ResearchRun.started_at.desc())
            .limit(1)
        )
    ).scalar_one_or_none()

    signal_tasks: list[dict[str, Any]] = []
    evidence: list[dict[str, Any]] = []
    verdict_payload: Optional[dict[str, Any]] = None
    sheet_syncs: list[dict[str, Any]] = []

    if latest_run is not None:
        tasks = (
            await session.execute(
                select(SignalTask)
                .where(SignalTask.research_run_id == latest_run.id)
                .order_by(SignalTask.signal_key.asc())
            )
        ).scalars().all()
        signal_tasks = [
            {
                "signal_key": t.signal_key,
                "collection_method": t.collection_method,
                "status": t.status,
                "attempt_count": t.attempt_count,
                "items_collected": t.items_collected,
                "error_message": t.error_message,
                "metadata": t.metadata_json,
            }
            for t in tasks
        ]

        ev_rows = (
            await session.execute(
                select(EvidenceRecord)
                .where(EvidenceRecord.research_run_id == latest_run.id)
                .order_by(EvidenceRecord.collected_at.asc())
            )
        ).scalars().all()
        evidence = [
            {
                "id": str(ev.id),
                "source_url": ev.source_url,
                "canonical_url": ev.canonical_url,
                "source_domain": ev.source_domain,
                "publisher_name": ev.publisher_name,
                "source_type": ev.source_type,
                "collection_method": ev.collection_method,
                "signal_type": ev.signal_type,
                "normalized_claim": ev.normalized_claim,
                "verification_status": ev.verification_status,
                "is_independent": ev.is_independent,
                "relevance_score": float(ev.relevance_score) if ev.relevance_score is not None else None,
                "criterion_tags": ev.criterion_tags,
                "quality_flags": ev.quality_flags,
            }
            for ev in ev_rows
        ]

        verdict = (
            await session.execute(
                select(Verdict).where(Verdict.research_run_id == latest_run.id).limit(1)
            )
        ).scalar_one_or_none()
        if verdict is not None:
            urls = (await _evidence_urls_by_verdict(session, [verdict.id])).get(verdict.id, [])
            verdict_payload = {
                **_serialize_verdict_summary(verdict, urls),
                "criterion_assessments": verdict.criterion_assessments,
                "missing_information": verdict.missing_information,
            }
            sync_rows = (
                await session.execute(
                    select(SheetSyncLog)
                    .where(SheetSyncLog.verdict_id == verdict.id)
                    .order_by(SheetSyncLog.created_at.desc())
                )
            ).scalars().all()
            sheet_syncs = [
                {
                    "id": str(s.id),
                    "status": s.status,
                    "attempt_count": s.attempt_count,
                    "last_error": s.last_error,
                    "synced_at": s.synced_at.isoformat() if s.synced_at else None,
                }
                for s in sync_rows
            ]

    return {
        "source_row_id": rec.source_row_id,
        "source_id": str(rec.source_id),
        "company_name": rec.source_company_name,
        "website": rec.source_website,
        "notes": rec.source_notes,
        "source_status": rec.source_status,
        "latest_job": (
            {
                "id": str(latest_job.id),
                "status": latest_job.status,
                "execution_stage": latest_job.execution_stage,
                "sheet_writeback_status": latest_job.sheet_writeback_status,
                "last_error": latest_job.last_error,
            }
            if latest_job
            else None
        ),
        "latest_research_run": (
            {
                "id": str(latest_run.id),
                "status": latest_run.status,
                "browser_verified": latest_run.browser_verified,
                "profile_version": latest_run.profile_version,
                "started_at": latest_run.started_at.isoformat(),
                "completed_at": latest_run.completed_at.isoformat() if latest_run.completed_at else None,
                "failure_reason": latest_run.failure_reason,
            }
            if latest_run
            else None
        ),
        "signal_tasks": signal_tasks,
        "evidence": evidence,
        "verdict": verdict_payload,
        "sheet_sync_logs": sheet_syncs,
    }


@router.get("/verdicts", dependencies=[Depends(require_dashboard_read_access)])
async def list_verdicts(
    fit: Optional[
        Literal["fit", "partial_fit", "not_fit", "needs_review", "insufficient_data"]
    ] = Query(default=None),
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    session: AsyncSession = Depends(get_api_db_session),
) -> dict[str, Any]:
    """Query persisted company verdicts ordered newest-first."""
    stmt = (
        select(Verdict, ResearchRun, SourceCompanyRecord)
        .join(ResearchRun, Verdict.research_run_id == ResearchRun.id)
        .join(
            SourceCompanyRecord,
            ResearchRun.source_company_record_id == SourceCompanyRecord.id,
        )
        .order_by(desc(Verdict.created_at))
        .offset(offset)
        .limit(limit)
    )
    count_stmt = select(func.count()).select_from(Verdict)
    if fit is not None:
        stmt = stmt.where(Verdict.fit == fit)
        count_stmt = count_stmt.where(Verdict.fit == fit)

    total = int((await session.execute(count_stmt)).scalar_one() or 0)
    rows = (await session.execute(stmt)).all()
    verdict_ids = [v.id for v, _, _ in rows]
    urls_by_verdict = await _evidence_urls_by_verdict(session, verdict_ids)

    sync_rows = (
        (
            await session.execute(
                select(SheetSyncLog)
                .where(SheetSyncLog.verdict_id.in_(verdict_ids))
                .order_by(SheetSyncLog.created_at.desc())
            )
        )
        .scalars()
        .all()
        if verdict_ids
        else []
    )
    sync_status_by_verdict: dict[uuid.UUID, str] = {}
    for s in sync_rows:
        sync_status_by_verdict.setdefault(s.verdict_id, s.status)

    items = [
        {
            "source_row_id": src.source_row_id,
            "company_name": src.source_company_name,
            "website": src.source_website,
            **_serialize_verdict_summary(verdict, urls_by_verdict.get(verdict.id, [])),
            "browser_verified": run.browser_verified,
            "sheet_sync_status": sync_status_by_verdict.get(verdict.id, "pending"),
        }
        for verdict, run, src in rows
    ]
    return {"count": total, "items": items}


@router.post(
    "/pipeline/run",
    status_code=status.HTTP_202_ACCEPTED,
    dependencies=[Depends(require_admin_api_key)],
)
async def trigger_pipeline_run(
    body: PipelineRunRequest = Body(default_factory=PipelineRunRequest),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_runtime_session_factory),
    settings: Settings = Depends(get_runtime_settings),
) -> dict[str, Any]:
    """Durably enqueue work and return immediately; background workers drain the queues."""
    request_ids: list[str] = []
    if body.enqueue_sources:
        await ensure_active_sources(session_factory, settings)
        source_repo = SourceRepository()
        run_repo = RunRepository()
        async with session_factory() as session:
            async with session.begin():
                if body.source_id is not None:
                    src = await source_repo.get_source(session, body.source_id)
                    if src is None:
                        raise HTTPException(
                            status_code=status.HTTP_404_NOT_FOUND,
                            detail="Source not found",
                        )
                    target_sources = [src]
                else:
                    target_sources = await source_repo.list_active_sources(session)
                for src in target_sources:
                    req = await run_repo.enqueue_request(
                        session,
                        source_id=src.id,
                        trigger_type="manual",
                        debounce_seconds=0,
                        max_debounce_seconds=settings.ingestion_max_debounce_seconds,
                        priority=20,
                    )
                    request_ids.append(str(req.id))

    if request_ids:
        embedded_worker_controller.wake()

    return {
        "status": "accepted",
        "sources_enqueued": len(request_ids),
        "reconciliation_request_ids": request_ids,
        "message": (
            "Work is queued for background workers. Follow dashboard progress for row counts and results."
        ),
    }


@router.get("/sources", dependencies=[Depends(require_admin_api_key)])
async def list_sources(
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_runtime_session_factory),
    settings: Settings = Depends(get_runtime_settings),
) -> dict[str, Any]:
    """List registered Google Sheet sources and non-secret service account sharing email."""
    await ensure_active_sources(session_factory, settings)
    tz_name = settings.sheet_timezone
    async with session_factory() as session:
        sources = list(
            (
                await session.execute(
                    select(DataSource).order_by(DataSource.updated_at.desc(), DataSource.created_at.desc())
                )
            )
            .scalars()
            .all()
        )
        counts_rows = (
            await session.execute(
                select(
                    SourceCompanyRecord.source_id,
                    func.count(SourceCompanyRecord.id),
                )
                .where(SourceCompanyRecord.source_status != "inactive")
                .group_by(SourceCompanyRecord.source_id)
            )
        ).all()
        count_by_source = {src_id: int(cnt) for src_id, cnt in counts_rows}

        run_rows = (
            await session.execute(
                select(IngestionRun).order_by(IngestionRun.started_at.desc())
            )
        ).scalars().all()
        last_run_by_source: dict[uuid.UUID, IngestionRun] = {}
        for r in run_rows:
            last_run_by_source.setdefault(r.source_id, r)

        ordered = sorted(sources, key=lambda s: (0 if s.status == "active" else 1))
        items = []
        for s in ordered:
            last_run = last_run_by_source.get(s.id)
            items.append(
                {
                    "source_id": str(s.id),
                    "name": s.name,
                    "spreadsheet_id": s.spreadsheet_id,
                    "sheet_url": f"https://docs.google.com/spreadsheets/d/{s.spreadsheet_id}/edit",
                    "worksheet_name": s.worksheet_name,
                    "range": str((s.range_config or {}).get("range") or settings.google_sheets_range),
                    "status": s.status,
                    "record_count": count_by_source.get(s.id, 0),
                    "last_synced_at": format_sheet_timestamp(
                        (last_run.completed_at or last_run.started_at) if last_run else None,
                        tz_name,
                    ),
                    "last_sync_status": last_run.status if last_run else None,
                }
            )
    return {
        "service_account_email": get_service_account_email(settings),
        "items": items,
    }


@router.post("/sources/connect", dependencies=[Depends(require_admin_api_key)])
async def connect_google_sheet_source(
    body: ConnectSheetRequest,
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_runtime_session_factory),
    settings: Settings = Depends(get_runtime_settings),
    probe_service: SheetProbeService = Depends(get_probe_service),
    snapshot_reader: Optional[SnapshotReader] = Depends(get_connect_snapshot_reader),
) -> dict[str, Any]:
    """Verify read access to a Google Sheet URL/ID and switch it to active primary source."""
    try:
        result = await connect_and_activate_source(
            session_factory,
            settings,
            sheet_url_or_id=body.sheet_url_or_id,
            name=body.name,
            worksheet_name=body.worksheet_name,
            range_str=body.range,
            enqueue_sync=body.enqueue_sync,
            snapshot_reader=snapshot_reader,
            probe_service=probe_service,
        )
        if body.enqueue_sync and result.get("reconciliation_request_id"):
            embedded_worker_controller.wake()
        return result
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=str(exc),
        ) from exc
    except PermanentGoogleAPIError as exc:
        email = get_service_account_email(settings)
        hint = f" Share the Sheet as Editor with {email}." if email else ""
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"{exc}{hint}",
        ) from exc
    except TransientGoogleAPIError as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"Temporary Google API failure: {exc}",
        ) from exc


async def _load_queue_state(session: AsyncSession) -> dict[str, Any]:
    now = utc_now()
    active_reconcile = int(
        (
            await session.execute(
                select(func.count(ReconciliationRequest.id)).where(
                    or_(
                        ReconciliationRequest.status == "running",
                        and_(
                            ReconciliationRequest.status.in_(("pending", "retry")),
                            ReconciliationRequest.available_at <= now,
                        ),
                    )
                )
            )
        ).scalar_one()
        or 0
    )
    scheduled_reconcile = int(
        (
            await session.execute(
                select(func.count(ReconciliationRequest.id)).where(
                    ReconciliationRequest.status.in_(("pending", "retry")),
                    ReconciliationRequest.available_at > now,
                )
            )
        ).scalar_one()
        or 0
    )
    pending_jobs = int(
        (
            await session.execute(
                select(func.count(IntelligenceJob.id)).where(
                    IntelligenceJob.status == "pending",
                    IntelligenceJob.available_at <= now,
                )
            )
        ).scalar_one()
        or 0
    )
    scheduled_jobs = int(
        (
            await session.execute(
                select(func.count(IntelligenceJob.id)).where(
                    IntelligenceJob.status == "pending",
                    IntelligenceJob.available_at > now,
                )
            )
        ).scalar_one()
        or 0
    )
    running_jobs = int(
        (
            await session.execute(
                select(func.count(IntelligenceJob.id)).where(
                    IntelligenceJob.status == "running"
                )
            )
        ).scalar_one()
        or 0
    )
    return {
        "reconcile_active": active_reconcile > 0,
        "pending_reconcile_requests": active_reconcile,
        "scheduled_reconcile_requests": scheduled_reconcile,
        "pending_jobs": pending_jobs,
        "scheduled_jobs": scheduled_jobs,
        "running_jobs": running_jobs,
    }


def _extract_assessment_lists(assessments: Any) -> tuple[list[str], list[str]]:
    matching: list[str] = []
    missing: list[str] = []
    if not isinstance(assessments, list):
        return matching, missing
    for item in assessments:
        if not isinstance(item, dict):
            continue
        label = str(item.get("criterion") or "").strip()
        status_val = str(item.get("status") or "").strip().lower()
        if not label:
            continue
        if status_val in {"met", "partial"}:
            matching.append(label)
        elif status_val in {"not_met", "unknown"}:
            missing.append(label)
    return matching, missing


async def _load_window_metrics(
    session: AsyncSession,
    *,
    now: datetime,
    remaining_rows: int,
    source_id: Optional[uuid.UUID] = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    cutoff_30s = now - timedelta(seconds=30)
    cutoff_30m = now - timedelta(minutes=30)

    def _as_utc(dt: Optional[datetime]) -> Optional[datetime]:
        if dt is None:
            return None
        return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)

    sync_stmt = select(SyncRunItem.classification, SyncRunItem.created_at).where(
        SyncRunItem.created_at >= cutoff_30m
    )
    if source_id is not None:
        sync_stmt = sync_stmt.join(IngestionRun, SyncRunItem.run_id == IngestionRun.id).where(
            IngestionRun.source_id == source_id
        )
    sync_rows = (await session.execute(sync_stmt)).all()
    new_30s = changed_30s = unchanged_30s = 0
    new_30m = changed_30m = unchanged_30m = 0
    for classification, created_at in sync_rows:
        ts = _as_utc(created_at)
        in_30s = ts is not None and ts >= cutoff_30s
        if classification == "new":
            new_30m += 1
            if in_30s:
                new_30s += 1
        elif classification == "modified":
            changed_30m += 1
            if in_30s:
                changed_30s += 1
        elif classification == "unchanged":
            unchanged_30m += 1
            if in_30s:
                unchanged_30s += 1

    job_stmt = select(
        IntelligenceJob.status,
        IntelligenceJob.completed_at,
        IntelligenceJob.created_at,
    ).where(
        or_(
            IntelligenceJob.completed_at >= cutoff_30m,
            IntelligenceJob.created_at >= cutoff_30m,
        )
    )
    if source_id is not None:
        job_stmt = job_stmt.join(
            SourceCompanyRecord, IntelligenceJob.source_record_id == SourceCompanyRecord.id
        ).where(SourceCompanyRecord.source_id == source_id)
    job_rows = (await session.execute(job_stmt)).all()
    done_30s = failed_30s = 0
    done_30m = failed_30m = 0
    for j_status, comp_at, created_at in job_rows:
        ts = _as_utc(comp_at) or _as_utc(created_at)
        if ts is None or ts < cutoff_30m:
            continue
        in_30s = ts >= cutoff_30s
        if j_status == "completed":
            done_30m += 1
            if in_30s:
                done_30s += 1
        elif j_status == "failed":
            failed_30m += 1
            if in_30s:
                failed_30s += 1

    verdict_stmt = select(Verdict.fit, func.count(Verdict.id)).where(
        Verdict.created_at >= cutoff_30m
    )
    if source_id is not None:
        verdict_stmt = (
            verdict_stmt.join(ResearchRun, Verdict.research_run_id == ResearchRun.id)
            .join(
                SourceCompanyRecord,
                ResearchRun.source_company_record_id == SourceCompanyRecord.id,
            )
            .where(SourceCompanyRecord.source_id == source_id)
        )
    verdict_rows_30m = (await session.execute(verdict_stmt.group_by(Verdict.fit))).all()
    fit_counts_30m = {
        "fit": 0,
        "partial_fit": 0,
        "not_fit": 0,
        "needs_review": 0,
        "insufficient_data": 0,
    }
    for v_fit, cnt in verdict_rows_30m:
        if v_fit in fit_counts_30m:
            fit_counts_30m[v_fit] = int(cnt)

    window_30s = {
        "window_seconds": 30,
        "done": done_30s,
        "failed": failed_30s,
        "new": new_30s,
        "changed": changed_30s,
        "unchanged": unchanged_30s,
    }
    window_30m = {
        "window_minutes": 30,
        "done": done_30m,
        "failed": failed_30m,
        "remaining": remaining_rows,
        "new": new_30m,
        "changed": changed_30m,
        "unchanged": unchanged_30m,
        "fit": fit_counts_30m["fit"],
        "partial_fit": fit_counts_30m["partial_fit"],
        "not_fit": fit_counts_30m["not_fit"],
        "needs_review": fit_counts_30m["needs_review"],
        "insufficient_data": fit_counts_30m["insufficient_data"],
        "rate_per_min": round(done_30m / 30.0, 2),
    }
    return window_30s, window_30m


@router.get("/dashboard/live", dependencies=[Depends(require_dashboard_read_access)])
async def get_live_dashboard(
    fit: Optional[
        Literal["fit", "partial_fit", "not_fit", "needs_review", "insufficient_data", "pending"]
    ] = Query(default=None),
    search: Optional[str] = Query(default=None),
    limit: int = Query(default=250, ge=1, le=1000),
    offset: int = Query(default=0, ge=0),
    session: AsyncSession = Depends(get_api_db_session),
    settings: Settings = Depends(get_runtime_settings),
) -> dict[str, Any]:
    """Return live Google Sheet sync telemetry, row change counts, ETA, and side-by-side rows."""
    now = utc_now()
    tz_name = settings.sheet_timezone

    sources = list(
        (
            await session.execute(
                select(DataSource).order_by(DataSource.created_at.desc())
            )
        )
        .scalars()
        .all()
    )
    primary_source = next((s for s in sources if s.status == "active"), sources[0] if sources else None)

    latest_ingestion: Optional[IngestionRun] = None
    latest_completed_ingestion: Optional[IngestionRun] = None
    if primary_source is not None:
        latest_ingestion = (
            await session.execute(
                select(IngestionRun)
                .where(IngestionRun.source_id == primary_source.id)
                .order_by(IngestionRun.started_at.desc())
                .limit(1)
            )
        ).scalar_one_or_none()
        latest_completed_ingestion = (
            await session.execute(
                select(IngestionRun)
                .where(
                    IngestionRun.source_id == primary_source.id,
                    IngestionRun.status == "completed",
                )
                .order_by(IngestionRun.started_at.desc())
                .limit(1)
            )
        ).scalar_one_or_none()
    else:
        latest_ingestion = (
            await session.execute(
                select(IngestionRun).order_by(IngestionRun.started_at.desc()).limit(1)
            )
        ).scalar_one_or_none()
        latest_completed_ingestion = (
            await session.execute(
                select(IngestionRun)
                .where(IngestionRun.status == "completed")
                .order_by(IngestionRun.started_at.desc())
                .limit(1)
            )
        ).scalar_one_or_none() or latest_ingestion

    latest_jobs = _latest_job_rows()
    latest_runs = _latest_run_rows()
    latest_verdicts = _latest_verdict_rows(latest_runs)

    def latest_rows_query():
        q = (
            select(SourceCompanyRecord, IntelligenceJob, ResearchRun, Verdict)
            .select_from(SourceCompanyRecord)
            .outerjoin(
                latest_jobs,
                latest_jobs.c.source_record_id == SourceCompanyRecord.id,
            )
            .outerjoin(IntelligenceJob, IntelligenceJob.id == latest_jobs.c.job_id)
            .outerjoin(
                latest_runs,
                latest_runs.c.source_record_id == SourceCompanyRecord.id,
            )
            .outerjoin(ResearchRun, ResearchRun.id == latest_runs.c.run_id)
            .outerjoin(
                latest_verdicts,
                latest_verdicts.c.source_record_id == SourceCompanyRecord.id,
            )
            .outerjoin(Verdict, Verdict.id == latest_verdicts.c.verdict_id)
            .where(SourceCompanyRecord.source_status != "inactive")
        )
        if primary_source is not None:
            q = q.where(SourceCompanyRecord.source_id == primary_source.id)
        return q

    stats_rows = (
        await session.execute(
            latest_rows_query()
            .with_only_columns(
                IntelligenceJob.status,
                Verdict.fit,
                func.count(SourceCompanyRecord.id),
            )
            .group_by(IntelligenceJob.status, Verdict.fit)
        )
    ).all()
    completed_rows = pending_rows = running_rows = failed_rows = total_companies = 0
    fit_breakdown = {
        "fit": 0,
        "partial_fit": 0,
        "not_fit": 0,
        "needs_review": 0,
        "insufficient_data": 0,
        "pending": 0,
    }
    for job_status, fit_value, row_count in stats_rows:
        count_value = int(row_count)
        total_companies += count_value
        if job_status == "completed" or (job_status is None and fit_value is not None):
            completed_rows += count_value
        elif job_status == "running":
            running_rows += count_value
        elif job_status in {"failed", "cancelled"}:
            failed_rows += count_value
        else:
            pending_rows += count_value
        bucket = fit_value if fit_value in fit_breakdown else "pending"
        fit_breakdown[bucket] += count_value

    search_needle = search.strip() if search and search.strip() else None
    filtered_stmt = latest_rows_query()
    if fit == "pending":
        filtered_stmt = filtered_stmt.where(Verdict.id.is_(None))
    elif fit is not None:
        filtered_stmt = filtered_stmt.where(Verdict.fit == fit)
    if search_needle is not None:
        pattern = f"%{search_needle}%"
        filtered_stmt = filtered_stmt.where(
            or_(
                SourceCompanyRecord.source_row_id.ilike(pattern),
                SourceCompanyRecord.source_company_name.ilike(pattern),
                SourceCompanyRecord.source_website.ilike(pattern),
            )
        )
    filtered_count = int(
        (
            await session.execute(
                select(func.count()).select_from(filtered_stmt.order_by(None).subquery())
            )
        ).scalar_one()
    )
    page_rows = (
        await session.execute(
            filtered_stmt
            .order_by(SourceCompanyRecord.source_row_id.asc(), SourceCompanyRecord.id.asc())
            .offset(offset)
            .limit(limit)
        )
    ).all()
    run_ids = list({run.id for _, _, run, _ in page_rows if run is not None})
    verdict_ids = list({verdict.id for _, _, _, verdict in page_rows if verdict is not None})
    urls_by_verdict = await _evidence_urls_by_verdict(session, verdict_ids)

    signal_rows = (
        list(
            (
                await session.execute(
                    select(SignalTask).where(
                        SignalTask.research_run_id.in_(run_ids),
                        SignalTask.signal_key == "browser_verification",
                    )
                )
            )
            .scalars()
            .all()
        )
        if run_ids
        else []
    )
    browser_task_by_run = {task.research_run_id: task for task in signal_rows}
    sync_rows = (
        list(
            (
                await session.execute(
                    select(SheetSyncLog)
                    .where(SheetSyncLog.verdict_id.in_(verdict_ids))
                    .order_by(SheetSyncLog.created_at.desc())
                )
            )
            .scalars()
            .all()
        )
        if verdict_ids
        else []
    )
    sync_status_by_verdict: dict[uuid.UUID, str] = {}
    for sync_row in sync_rows:
        sync_status_by_verdict.setdefault(sync_row.verdict_id, sync_row.status)

    all_rows_payload: list[dict[str, Any]] = []
    for idx, (rec, job, run, verdict) in enumerate(page_rows, start=offset + 1):
        browser_task = browser_task_by_run.get(run.id) if run is not None else None
        if job is not None:
            processing_status = "processing" if job.status == "running" else job.status
        elif verdict is not None:
            processing_status = "completed"
        else:
            processing_status = "pending"

        job_verdict = job.verdict if job and isinstance(job.verdict, dict) else {}
        matching_c, missing_c = _extract_assessment_lists(
            verdict.criterion_assessments if verdict is not None else []
        )
        browser_verif = (
            str(job_verdict.get("browser_verification"))
            if job_verdict.get("browser_verification")
            else (
                derive_browser_verification_status(
                    browser_task.status if browser_task else None,
                    bool(run.browser_verified),
                )
                if run is not None
                else "not_attempted"
            )
        )
        evidence_status = (
            str(job_verdict.get("evidence_status"))
            if job_verdict.get("evidence_status")
            else (
                "insufficient"
                if (verdict is not None and verdict.fit == "insufficient_data")
                else ("complete" if (verdict is not None and run and run.browser_verified) else ("partial" if verdict is not None else "insufficient"))
            )
        )
        evaluated_at_dt = verdict.created_at if verdict is not None else None
        processed_at_dt = (job.completed_at if job and job.completed_at else None) or (
            run.completed_at if run and run.completed_at else None
        ) or evaluated_at_dt

        all_rows_payload.append(
            {
                "row_order": idx,
                "source_record_id": str(rec.id),
                "source_id": str(rec.source_id),
                "source_row_id": rec.source_row_id,
                "company_name": rec.source_company_name,
                "website": rec.source_website,
                "description": rec.source_description or "",
                "notes": rec.source_notes or "",
                "source_status": rec.source_status,
                "last_seen_at": format_sheet_timestamp(rec.last_seen_at, tz_name),
                "fit": verdict.fit if verdict is not None else None,
                "fit_score": verdict.fit_score if verdict is not None else None,
                "confidence_score": float(verdict.confidence_score) if verdict is not None else None,
                "reasoning": verdict.reasoning if verdict is not None else "",
                "follow_up_question": verdict.follow_up_question if verdict is not None else "",
                "evidence_urls": urls_by_verdict.get(verdict.id, []) if verdict is not None else [],
                "key_signals": [str(x) for x in job_verdict.get("key_signals", [])],
                "risks": [str(x) for x in job_verdict.get("risks", [])],
                "is_ai_lab": (
                    bool(job_verdict["is_ai_lab"])
                    if "is_ai_lab" in job_verdict
                    else (verdict.fit in {"fit", "partial_fit"} if verdict is not None else None)
                ),
                "profile_version": verdict.profile_version if verdict is not None else None,
                "llm_model": verdict.llm_model if verdict is not None else "",
                "evaluated_at": format_sheet_timestamp(evaluated_at_dt, tz_name),
                "matching_criteria": matching_c,
                "missing_criteria": missing_c,
                "evidence_status": evidence_status if verdict is not None else "insufficient",
                "browser_verification": browser_verif,
                "processing_status": processing_status,
                "last_processed_at": format_sheet_timestamp(processed_at_dt, tz_name),
                "last_error": (job.last_error or "") if job is not None else "",
                "sheet_sync_status": (
                    sync_status_by_verdict.get(verdict.id, "pending")
                    if verdict is not None
                    else "pending"
                ),
            }
        )

    # Batch & ETA estimation (minutes)
    batches = list(
        (
            await session.execute(
                select(PipelineBatch)
                .where(or_(PipelineBatch.total_companies > 0, PipelineBatch.status == "running"))
                .order_by(PipelineBatch.created_at.desc())
                .limit(5)
            )
        )
        .scalars()
        .all()
    )
    latest_batch = batches[0] if batches else None
    remaining_rows = pending_rows + running_rows

    avg_seconds_per_row: Optional[float] = None
    eta_source = "complete"
    if remaining_rows == 0:
        avg_seconds_per_row = 0.0
        eta_seconds = 0.0
        eta_minutes = 0.0
    else:
        if latest_batch and latest_batch.status == "running" and latest_batch.completed_companies >= 2 and latest_batch.started_at:
            started_utc = (
                latest_batch.started_at
                if latest_batch.started_at.tzinfo is not None
                else latest_batch.started_at.replace(tzinfo=timezone.utc)
            )
            elapsed = max(1.0, (now - started_utc).total_seconds())
            avg_seconds_per_row = elapsed / latest_batch.completed_companies
            eta_source = "live_batch_rate"
        else:
            finished_batch = next(
                (b for b in batches if b.completed_companies >= 1 and b.duration_seconds),
                None,
            )
            if finished_batch is not None and finished_batch.duration_seconds:
                avg_seconds_per_row = max(
                    1.0,
                    float(finished_batch.duration_seconds) / max(1, finished_batch.completed_companies),
                )
                eta_source = "last_batch_rate"
            else:
                recent_runs = (
                    await session.execute(
                        select(ResearchRun.started_at, ResearchRun.completed_at)
                        .where(ResearchRun.completed_at.is_not(None))
                        .order_by(ResearchRun.completed_at.desc())
                        .limit(50)
                    )
                ).all()
                durations = [
                    max(1.0, (comp - st).total_seconds())
                    for st, comp in recent_runs
                    if st is not None and comp is not None
                ]
                if durations:
                    per_company_avg = sum(durations) / len(durations)
                    effective_parallel = max(1, min(remaining_rows, settings.intelligence_llm_max_concurrency))
                    avg_seconds_per_row = per_company_avg / effective_parallel
                    eta_source = "historical_run_estimate"
                else:
                    avg_seconds_per_row = 12.0
                    eta_source = "initial_baseline"

        eta_seconds = round(remaining_rows * avg_seconds_per_row, 1)
        eta_minutes = round(eta_seconds / 60.0, 1)

    throughput_rows_per_min = (
        round(60.0 / avg_seconds_per_row, 1)
        if avg_seconds_per_row and avg_seconds_per_row > 0
        else None
    )

    spreadsheet_id = (
        primary_source.spreadsheet_id
        if primary_source is not None
        else (settings.google_sheet_id or "")
    )
    sheet_url = (
        f"https://docs.google.com/spreadsheets/d/{spreadsheet_id}/edit"
        if spreadsheet_id
        else None
    )
    percent_complete = (
        round((completed_rows / total_companies) * 100.0, 1)
        if total_companies > 0
        else 0.0
    )

    window_30s, window_30m = await _load_window_metrics(
        session,
        now=now,
        remaining_rows=remaining_rows,
        source_id=primary_source.id if primary_source is not None else None,
    )

    return {
        "public_read": settings.dashboard_public_read,
        "generated_at": format_sheet_timestamp(now, tz_name),
        "sheet": {
            "source_id": str(primary_source.id) if primary_source else None,
            "name": primary_source.name if primary_source else "Google Sheet Input",
            "spreadsheet_id": spreadsheet_id,
            "sheet_url": sheet_url,
            "service_account_email": get_service_account_email(settings),
            "worksheet_name": (
                primary_source.worksheet_name
                if primary_source
                else settings.google_sheets_worksheet
            ),
            "results_worksheet": settings.intelligence_writeback_worksheet,
            "evidence_worksheet": settings.intelligence_evidence_worksheet,
            "runs_worksheet": settings.intelligence_runs_worksheet,
            "range": (
                str((primary_source.range_config or {}).get("range") or settings.google_sheets_range)
                if primary_source
                else settings.google_sheets_range
            ),
            "status": primary_source.status if primary_source else "unregistered",
            "last_sync_run_id": str(latest_ingestion.id) if latest_ingestion else None,
            "last_sync_status": latest_ingestion.status if latest_ingestion else None,
            "last_sync_trigger": latest_ingestion.trigger_type if latest_ingestion else None,
            "last_synced_at": format_sheet_timestamp(
                (latest_ingestion.completed_at or latest_ingestion.started_at)
                if latest_ingestion
                else None,
                tz_name,
            ),
        },
        "ingestion_stats": {
            "live_total": total_companies,
            "rows_received": (
                latest_completed_ingestion.rows_received
                if latest_completed_ingestion
                else total_companies
            ),
            "rows_new": latest_completed_ingestion.rows_new if latest_completed_ingestion else 0,
            "rows_modified": (
                latest_completed_ingestion.rows_modified if latest_completed_ingestion else 0
            ),
            "rows_unchanged": (
                latest_completed_ingestion.rows_unchanged
                if latest_completed_ingestion
                else total_companies
            ),
            "rows_missing": (
                latest_completed_ingestion.rows_missing if latest_completed_ingestion else 0
            ),
            "rows_invalid": (
                latest_completed_ingestion.rows_invalid if latest_completed_ingestion else 0
            ),
        },
        "progress": {
            "total_companies": total_companies,
            "completed_rows": completed_rows,
            "pending_rows": pending_rows,
            "running_rows": running_rows,
            "failed_rows": failed_rows,
            "remaining_rows": remaining_rows,
            "percent_complete": percent_complete,
            "avg_seconds_per_row": round(avg_seconds_per_row, 2) if avg_seconds_per_row is not None else None,
            "throughput_rows_per_min": throughput_rows_per_min,
            "eta_seconds": eta_seconds,
            "eta_minutes": eta_minutes,
            "eta_source": eta_source,
        },
        "fit_breakdown": fit_breakdown,
        "latest_batch": (
            {
                "batch_number": latest_batch.batch_number,
                "trigger_type": latest_batch.trigger_type,
                "status": latest_batch.status,
                "total_companies": latest_batch.total_companies,
                "completed_companies": latest_batch.completed_companies,
                "failed_companies": latest_batch.failed_companies,
                "needs_review": latest_batch.needs_review,
                "duration_seconds": float(latest_batch.duration_seconds) if latest_batch.duration_seconds is not None else None,
                "started_at": format_sheet_timestamp(latest_batch.started_at, tz_name),
                "completed_at": format_sheet_timestamp(latest_batch.completed_at, tz_name),
            }
            if latest_batch
            else None
        ),
        "active_run": await _load_queue_state(session),
        "window_30s": window_30s,
        "window_30m": window_30m,
        "count": filtered_count,
        "items": all_rows_payload,
    }


@router.get("/dashboard/sheet-status", dependencies=[Depends(require_dashboard_read_access)])
async def get_sheet_change_status(
    force: bool = Query(default=False),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_runtime_session_factory),
    settings: Settings = Depends(get_runtime_settings),
    probe_service: SheetProbeService = Depends(get_probe_service),
) -> dict[str, Any]:
    """Lightweight coalesced probe detecting new/modified Google Sheet rows before ingestion."""
    probe = await probe_service.check_sheet(
        session_factory,
        settings,
        force=force,
    )
    async with session_factory() as session:
        queue_state = await _load_queue_state(session)
    return {
        **probe,
        "active_run": queue_state,
    }
