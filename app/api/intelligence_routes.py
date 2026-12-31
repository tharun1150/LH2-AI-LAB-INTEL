import uuid
from collections.abc import AsyncIterator
from typing import Any, Literal, Optional

from fastapi import APIRouter, Body, Depends, HTTPException, Query, status
from pydantic import BaseModel, Field
from sqlalchemy import desc, func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings, get_settings
from app.core.security import require_admin_api_key
from app.database.session import get_session_factory
from app.models.company_intelligence import (
    EvidenceRecord,
    ResearchRun,
    SheetSyncLog,
    SignalTask,
    Verdict,
    VerdictEvidence,
)
from app.models.intelligence_job import IntelligenceJob
from app.models.source_company_record import SourceCompanyRecord
from app.modules.ingestion.repositories.run_repository import RunRepository
from app.modules.ingestion.repositories.source_repository import SourceRepository
from app.modules.ingestion.workers.outbox_worker import OutboxWorker
from app.modules.ingestion.workers.reconciliation_worker import ReconciliationWorker
from app.pipeline import IntelligenceWorker, has_any_llm_key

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


async def get_api_db_session(
    factory: async_sessionmaker[AsyncSession] = Depends(get_runtime_session_factory),
) -> AsyncIterator[AsyncSession]:
    async with factory() as session:
        yield session


class PipelineRunRequest(BaseModel):
    source_id: Optional[uuid.UUID] = None
    enqueue_sources: bool = True
    run_research: bool = True
    max_reconcile: int = Field(default=50, ge=1, le=200)
    max_jobs: int = Field(default=10, ge=1, le=50)
    max_seconds: float = Field(default=120.0, ge=1.0, le=600.0)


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


@router.get("/companies")
async def list_companies(
    fit: Optional[
        Literal["fit", "partial_fit", "not_fit", "needs_review", "insufficient_data"]
    ] = Query(default=None),
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    session: AsyncSession = Depends(get_api_db_session),
) -> dict[str, Any]:
    """List ingested companies along with their latest intelligence verdict."""
    records = list(
        (
            await session.execute(
                select(SourceCompanyRecord)
                .order_by(SourceCompanyRecord.updated_at.desc())
            )
        )
        .scalars()
        .all()
    )
    if not records:
        return {"count": 0, "items": []}

    src_ids = [r.id for r in records]
    jobs = list(
        (
            await session.execute(
                select(IntelligenceJob)
                .where(IntelligenceJob.source_record_id.in_(src_ids))
                .order_by(IntelligenceJob.created_at.desc())
            )
        )
        .scalars()
        .all()
    )
    latest_job_by_src: dict[uuid.UUID, IntelligenceJob] = {}
    for job in jobs:
        latest_job_by_src.setdefault(job.source_record_id, job)

    runs = list(
        (
            await session.execute(
                select(ResearchRun)
                .where(ResearchRun.source_company_record_id.in_(src_ids))
                .order_by(ResearchRun.started_at.desc())
            )
        )
        .scalars()
        .all()
    )
    latest_run_by_src: dict[uuid.UUID, ResearchRun] = {}
    for run in runs:
        latest_run_by_src.setdefault(run.source_company_record_id, run)

    run_ids = [r.id for r in runs]
    verdicts = (
        list(
            (
                await session.execute(
                    select(Verdict)
                    .where(Verdict.research_run_id.in_(run_ids))
                    .order_by(Verdict.created_at.desc())
                )
            )
            .scalars()
            .all()
        )
        if run_ids
        else []
    )
    verdict_by_run: dict[uuid.UUID, Verdict] = {v.research_run_id: v for v in verdicts}
    latest_verdict_by_src: dict[uuid.UUID, Verdict] = {}
    for run in runs:
        if run.source_company_record_id not in latest_verdict_by_src and run.id in verdict_by_run:
            latest_verdict_by_src[run.source_company_record_id] = verdict_by_run[run.id]

    verdict_ids = [v.id for v in latest_verdict_by_src.values()]
    urls_by_verdict = await _evidence_urls_by_verdict(session, verdict_ids)

    items: list[dict[str, Any]] = []
    for rec in records:
        verdict = latest_verdict_by_src.get(rec.id)
        if fit is not None and (verdict is None or verdict.fit != fit):
            continue
        job = latest_job_by_src.get(rec.id)
        run = latest_run_by_src.get(rec.id)
        items.append(
            {
                "source_row_id": rec.source_row_id,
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

    paged = items[offset : offset + limit]
    return {"count": len(items), "items": paged}


@router.get("/companies/{source_row_id}")
async def get_company_detail(
    source_row_id: str,
    session: AsyncSession = Depends(get_api_db_session),
) -> dict[str, Any]:
    """Retrieve a company's research runs, separated signals, evidence, verdict, and sync logs."""
    rec = (
        await session.execute(
            select(SourceCompanyRecord)
            .where(SourceCompanyRecord.source_row_id == source_row_id)
            .order_by(SourceCompanyRecord.updated_at.desc())
            .limit(1)
        )
    ).scalar_one_or_none()
    if rec is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Company '{source_row_id}' not found",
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


@router.get("/verdicts")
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
    dependencies=[Depends(require_admin_api_key)],
)
async def trigger_pipeline_run(
    body: PipelineRunRequest = Body(default_factory=PipelineRunRequest),
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_runtime_session_factory),
    settings: Settings = Depends(get_runtime_settings),
) -> dict[str, Any]:
    """Run ingestion reconciliation, outbox dispatch, and intelligence jobs on demand."""
    sources_enqueued = 0
    if body.enqueue_sources:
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
                    await run_repo.enqueue_request(
                        session,
                        source_id=src.id,
                        trigger_type="manual",
                        debounce_seconds=0,
                        max_debounce_seconds=settings.ingestion_max_debounce_seconds,
                        priority=20,
                    )
                    sources_enqueued += 1

    reconciliation_worker = ReconciliationWorker(session_factory, settings=settings)
    reconcile_outcomes = await reconciliation_worker.drain(
        max_items=body.max_reconcile,
        max_seconds=min(60.0, body.max_seconds),
    )

    outbox_worker = OutboxWorker(session_factory, settings=settings)
    outbox_dispatched = await outbox_worker.drain(max_batches=20)

    sheet_retries_synced = 0
    intelligence_outcomes: list[dict[str, Any]] = []
    research_skipped_reason: Optional[str] = None

    if body.run_research:
        if not has_any_llm_key(settings):
            research_skipped_reason = "No LLM API key configured (GEMINI_API_KEY / GROQ_API_KEY / CEREBRAS_API_KEY / OPENROUTER_API_KEY / FALLBACK_LLM_API_KEY)"
        else:
            intel_worker = IntelligenceWorker(session_factory, settings=settings)
            sheet_retries_synced = await intel_worker.retry_failed_sheet_syncs()
            outcomes = await intel_worker.run_batch(
                max_jobs=body.max_jobs,
                max_seconds=body.max_seconds,
            )
            intelligence_outcomes = [
                {
                    "job_id": str(o.job_id),
                    "source_row_id": o.source_row_id,
                    "status": o.status,
                    "sheet_writeback_status": o.sheet_writeback_status,
                    "verdict_id": str(o.verdict_id) if o.verdict_id else None,
                    "error": o.error,
                }
                for o in outcomes
            ]

    return {
        "sources_enqueued": sources_enqueued,
        "reconciled": [
            {
                "run_id": str(r.run_id) if r.run_id else None,
                "status": r.status,
                "rows_received": r.summary.rows_received if r.summary else 0,
                "rows_new": r.summary.rows_new if r.summary else 0,
                "rows_modified": r.summary.rows_modified if r.summary else 0,
                "error": r.error,
            }
            for r in reconcile_outcomes
        ],
        "outbox_dispatched": outbox_dispatched,
        "sheet_retries_synced": sheet_retries_synced,
        "intelligence_runs": intelligence_outcomes,
        "research_skipped_reason": research_skipped_reason,
    }
