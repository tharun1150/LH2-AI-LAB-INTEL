import argparse
import asyncio
import os
import signal
import socket
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Awaitable, Callable, Optional

from sqlalchemy import and_, func, or_, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings, get_settings
from app.core.logging import configure_logging, get_logger
from app.core.target_profile import get_target_profile
from app.database.base import utc_now
from app.database.session import dispose_engine, get_session_factory
from app.enrich.browser import WebsiteEvidence, fetch_website_evidence
from app.enrich.evidence import normalize_and_validate_evidence
from app.enrich.news import NewsItem, fetch_company_news
from app.integrations.google_sheets.client import GoogleClientFactory
from app.integrations.google_sheets.writer import GoogleSheetsVerdictWriter, SheetVerdictWriter
from app.judge import (
    PROMPT_VERSION,
    AmbiguousLLMTimeoutError,
    CompanyJudge,
    CompanyVerdict,
    GeminiJudge,
    PermanentLLMError,
    parse_verdict_from_raw,
)
from app.models.company_intelligence import (
    EvidenceRecord,
    ResearchRun,
    SheetSyncLog,
    Verdict,
    VerdictEvidence,
)
from app.models.intelligence_job import IntelligenceJob
from app.models.source_company_record import SourceCompanyRecord
from app.models.spreadsheet_source import DataSource

logger = get_logger(__name__)

EvidenceFetcher = Callable[[str, str], Awaitable[dict[str, Any]]]


async def default_evidence_fetcher(company_name: str, website: str) -> dict[str, Any]:
    site: WebsiteEvidence = await fetch_website_evidence(website)
    news: list[NewsItem] = await fetch_company_news(company_name)
    return {
        "website": {
            "requested_url": site.requested_url,
            "final_url": site.final_url,
            "title": site.title,
            "text_excerpt": site.text_excerpt,
            "fetcher": site.fetcher,
            "error": site.error,
        },
        "news": [item.to_dict() for item in news],
    }


@dataclass(frozen=True)
class JobExecutionOutcome:
    job_id: uuid.UUID
    source_row_id: str
    status: str  # completed | ambiguous_timeout | failed | skipped_budget | lease_lost
    error: Optional[str] = None
    sheet_writeback_status: Optional[str] = None
    research_run_id: Optional[uuid.UUID] = None
    verdict_id: Optional[uuid.UUID] = None


class IntelligenceWorker:
    """Executes Domain 7 research -> evidence -> verdict -> Sheet sync with full persistence."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        worker_id: Optional[str] = None,
        settings: Optional[Settings] = None,
        judge: Optional[CompanyJudge] = None,
        evidence_fetcher: Optional[EvidenceFetcher] = None,
        sheet_writer: Optional[SheetVerdictWriter] = None,
    ) -> None:
        self._session_factory = session_factory
        self._settings = settings or get_settings()
        self._worker_id = worker_id or f"intel-{socket.gethostname()}-{os.getpid()}"
        self._judge = judge or GeminiJudge(
            api_key=self._settings.gemini_api_key,
            model=self._settings.gemini_model,
            timeout_seconds=self._settings.gemini_api_timeout_seconds,
            max_evidence_chars=self._settings.intelligence_max_evidence_chars,
        )
        self._evidence_fetcher = evidence_fetcher or default_evidence_fetcher
        if sheet_writer is not None:
            self._sheet_writer: Optional[SheetVerdictWriter] = sheet_writer
        elif (
            self._settings.intelligence_writeback_enabled
            and self._settings.google_service_account_json
        ):
            self._sheet_writer = GoogleSheetsVerdictWriter(
                GoogleClientFactory(self._settings),
                max_retries=self._settings.google_sheets_max_retries,
            )
        else:
            self._sheet_writer = None

    async def _claim_next_job(self) -> Optional[tuple[uuid.UUID, int]]:
        now = utc_now()
        lease_expiry = now + timedelta(seconds=self._settings.ingestion_lease_seconds)
        async with self._session_factory() as session:
            async with session.begin():
                stmt = (
                    select(IntelligenceJob)
                    .where(
                        or_(
                            and_(
                                IntelligenceJob.status == "pending",
                                IntelligenceJob.available_at <= now,
                            ),
                            and_(
                                IntelligenceJob.status == "running",
                                IntelligenceJob.execution_stage != "ambiguous_timeout",
                                IntelligenceJob.lease_expires_at.is_not(None),
                                IntelligenceJob.lease_expires_at <= now,
                            ),
                        )
                    )
                    .order_by(IntelligenceJob.priority.desc(), IntelligenceJob.available_at.asc())
                    .limit(1)
                    .with_for_update(skip_locked=True)
                )
                job = (await session.execute(stmt)).scalar_one_or_none()
                if job is None:
                    return None
                job.status = "running"
                job.locked_by = self._worker_id
                job.lease_expires_at = lease_expiry
                job.lease_generation += 1
                job.attempt_count += 1
                if job.started_at is None:
                    job.started_at = now
                return job.id, job.lease_generation

    async def _owns_job(
        self, session: AsyncSession, job_id: uuid.UUID, claim_generation: int
    ) -> Optional[IntelligenceJob]:
        job = await session.get(IntelligenceJob, job_id, with_for_update=True)
        if (
            job is None
            or job.status != "running"
            or job.locked_by != self._worker_id
            or job.lease_generation != claim_generation
        ):
            return None
        return job

    async def _within_cost_budget(
        self, session: AsyncSession, company_id: uuid.UUID
    ) -> tuple[bool, str]:
        now = utc_now()
        day_start = datetime(now.year, now.month, now.day, tzinfo=timezone.utc)
        global_calls = (
            await session.execute(
                select(func.count(IntelligenceJob.id)).where(
                    IntelligenceJob.request_started_at >= day_start
                )
            )
        ).scalar_one()
        if global_calls >= self._settings.intelligence_max_llm_calls_per_day:
            return False, f"Global daily LLM limit reached ({global_calls})"

        company_calls = (
            await session.execute(
                select(func.count(IntelligenceJob.id)).where(
                    IntelligenceJob.company_id == company_id,
                    IntelligenceJob.request_started_at >= day_start,
                )
            )
        ).scalar_one()
        if company_calls >= self._settings.intelligence_max_llm_calls_per_company_day:
            return False, f"Per-company daily LLM limit reached ({company_calls})"

        return True, ""

    async def run_once(self) -> Optional[JobExecutionOutcome]:
        claimed = await self._claim_next_job()
        if claimed is None:
            return None
        job_id, claim_generation = claimed

        # Load job context & create research_run row.
        async with self._session_factory() as session:
            async with session.begin():
                job = await self._owns_job(session, job_id, claim_generation)
                if job is None:
                    return JobExecutionOutcome(job_id=job_id, source_row_id="", status="lease_lost")
                src_rec = await session.get(SourceCompanyRecord, job.source_record_id)
                if src_rec is None:
                    job.status = "failed"
                    job.last_error = "Source company record missing"
                    job.locked_by = None
                    job.lease_expires_at = None
                    return JobExecutionOutcome(
                        job_id=job_id, source_row_id="", status="failed", error=job.last_error
                    )
                source = await session.get(DataSource, src_rec.source_id)
                company_id = job.company_id
                source_record_id = src_rec.id
                source_row_id = src_rec.source_row_id
                company_name = src_rec.source_company_name
                website = src_rec.source_website
                spreadsheet_id = source.spreadsheet_id if source is not None else None
                profile_version = job.profile_version
                expected_input_hash = job.input_hash or src_rec.company_data_hash
                evidence_snapshot = job.evidence_snapshot
                raw_response = job.llm_raw_response
                execution_stage = job.execution_stage

                research_run = ResearchRun(
                    id=uuid.uuid4(),
                    company_id=company_id,
                    source_company_record_id=source_record_id,
                    intelligence_job_id=job_id,
                    input_hash=expected_input_hash,
                    profile_version=profile_version,
                    status="collecting_evidence",
                    started_at=utc_now(),
                )
                session.add(research_run)
                await session.flush()
                research_run_id = research_run.id

        # If a previous attempt crashed after request_started with no response, do NOT blindly re-call LLM.
        if execution_stage == "request_started" and raw_response is None:
            async with self._session_factory() as session:
                async with session.begin():
                    job = await self._owns_job(session, job_id, claim_generation)
                    if job is not None:
                        job.execution_stage = "ambiguous_timeout"
                        job.status = "failed"
                        job.last_error = (
                            "Previous attempt crashed after request_started before response_received; "
                            "manual review required to avoid double billing"
                        )
                        job.locked_by = None
                        job.lease_expires_at = None
                    rr = await session.get(ResearchRun, research_run_id)
                    if rr is not None:
                        rr.status = "failed"
                        rr.completed_at = utc_now()
                        rr.failure_reason = "ambiguous_prior_llm_dispatch"
            return JobExecutionOutcome(
                job_id=job_id,
                source_row_id=source_row_id,
                status="ambiguous_timeout",
                error="Ambiguous prior LLM dispatch",
                research_run_id=research_run_id,
            )

        # Stage 1: Independent signal collection + normalization + quality validation + persist evidence_records.
        if evidence_snapshot is None:
            evidence_snapshot = await self._evidence_fetcher(company_name, website)
            async with self._session_factory() as session:
                async with session.begin():
                    job = await self._owns_job(session, job_id, claim_generation)
                    if job is None:
                        return JobExecutionOutcome(
                            job_id=job_id, source_row_id=source_row_id, status="lease_lost"
                        )
                    job.evidence_snapshot = evidence_snapshot
                    job.execution_stage = "evidence_collected"

        profile = get_target_profile(profile_version)
        quality_report = normalize_and_validate_evidence(
            company_name=company_name,
            website=website,
            evidence_snapshot=evidence_snapshot,
            min_evidence_items=profile.decision_rules.min_evidence_items,
        )

        evidence_url_to_id: dict[str, uuid.UUID] = {}
        all_evidence_ids: list[tuple[uuid.UUID, str]] = []
        async with self._session_factory() as session:
            async with session.begin():
                for rec in quality_report.records:
                    ev_id = uuid.uuid4()
                    stmt = (
                        pg_insert(EvidenceRecord)
                        .values(
                            id=ev_id,
                            research_run_id=research_run_id,
                            source_url=rec.source_url,
                            source_domain=rec.source_domain,
                            source_type=rec.source_type,
                            collection_method=rec.collection_method,
                            signal_type=rec.signal_type,
                            normalized_claim=rec.normalized_claim,
                            raw_content_reference=rec.raw_content_reference,
                            content_hash=rec.content_hash,
                            is_independent=rec.is_independent,
                            relevance_score=rec.relevance_score,
                            quality_flags=rec.quality_flags,
                            published_at=rec.published_at,
                            collected_at=utc_now(),
                        )
                        .on_conflict_do_nothing(
                            index_elements=[
                                EvidenceRecord.research_run_id,
                                EvidenceRecord.content_hash,
                            ]
                        )
                        .returning(EvidenceRecord.id)
                    )
                    inserted_id = (await session.execute(stmt)).scalar_one_or_none()
                    if inserted_id is not None:
                        evidence_url_to_id[rec.source_url] = inserted_id
                        all_evidence_ids.append((inserted_id, rec.normalized_claim))

        # Stage 2: Insufficient evidence -> deterministic verdict without spending an LLM call.
        verdict: Optional[CompanyVerdict] = None
        llm_provider = "system"
        llm_model = "insufficient_evidence_rule"
        if raw_response is None and not quality_report.sufficient_evidence:
            verdict = CompanyVerdict(
                is_ai_lab=False,
                fit="insufficient_data",
                fit_score=0,
                category="adjacent",
                confidence="low",
                summary="Insufficient public evidence collected to evaluate company fit.",
                reasoning=(
                    "No usable evidence records passed quality validation. "
                    f"Quality flags: {list(quality_report.quality_flags)}."
                ),
                missing_information=["Official website content", "Independent news signals"],
                follow_up_question=f"Can you confirm the active public website for {company_name}?",
                evidence_urls=[],
            )
        elif raw_response is None:
            # Stage 2b: Check cost guardrails, persist request_started, then invoke LLM.
            async with self._session_factory() as session:
                async with session.begin():
                    job = await self._owns_job(session, job_id, claim_generation)
                    if job is None:
                        return JobExecutionOutcome(
                            job_id=job_id, source_row_id=source_row_id, status="lease_lost"
                        )
                    ok_budget, budget_reason = await self._within_cost_budget(session, company_id)
                    if not ok_budget:
                        job.status = "pending"
                        job.available_at = utc_now() + timedelta(hours=1)
                        job.locked_by = None
                        job.lease_expires_at = None
                        job.last_error = budget_reason
                        rr = await session.get(ResearchRun, research_run_id)
                        if rr is not None:
                            rr.status = "failed"
                            rr.completed_at = utc_now()
                            rr.failure_reason = budget_reason
                        return JobExecutionOutcome(
                            job_id=job_id,
                            source_row_id=source_row_id,
                            status="skipped_budget",
                            error=budget_reason,
                            research_run_id=research_run_id,
                        )
                    job.execution_stage = "request_started"
                    job.request_started_at = utc_now()
                    job.provider_name = self._judge.provider_name
                    job.provider_model = self._judge.provider_model
                    rr = await session.get(ResearchRun, research_run_id)
                    if rr is not None:
                        rr.status = "evaluating"

            try:
                llm_result = await self._judge.evaluate(
                    company_name=company_name,
                    website=website,
                    evidence_snapshot=evidence_snapshot,
                    profile_version=profile_version,
                )
            except AmbiguousLLMTimeoutError as exc:
                async with self._session_factory() as session:
                    async with session.begin():
                        job = await self._owns_job(session, job_id, claim_generation)
                        if job is not None:
                            job.execution_stage = "ambiguous_timeout"
                            job.status = "failed"
                            job.last_error = str(exc)[:4000]
                            job.locked_by = None
                            job.lease_expires_at = None
                        rr = await session.get(ResearchRun, research_run_id)
                        if rr is not None:
                            rr.status = "failed"
                            rr.completed_at = utc_now()
                            rr.failure_reason = str(exc)[:4000]
                return JobExecutionOutcome(
                    job_id=job_id,
                    source_row_id=source_row_id,
                    status="ambiguous_timeout",
                    error=str(exc),
                    research_run_id=research_run_id,
                )
            except PermanentLLMError as exc:
                async with self._session_factory() as session:
                    async with session.begin():
                        job = await self._owns_job(session, job_id, claim_generation)
                        if job is not None:
                            job.status = "failed"
                            job.last_error = str(exc)[:4000]
                            job.locked_by = None
                            job.lease_expires_at = None
                        rr = await session.get(ResearchRun, research_run_id)
                        if rr is not None:
                            rr.status = "failed"
                            rr.completed_at = utc_now()
                            rr.failure_reason = str(exc)[:4000]
                return JobExecutionOutcome(
                    job_id=job_id,
                    source_row_id=source_row_id,
                    status="failed",
                    error=str(exc),
                    research_run_id=research_run_id,
                )

            raw_response = llm_result.raw_response
            llm_provider = llm_result.provider_name
            llm_model = llm_result.provider_model
            async with self._session_factory() as session:
                async with session.begin():
                    job = await self._owns_job(session, job_id, claim_generation)
                    if job is None:
                        return JobExecutionOutcome(
                            job_id=job_id, source_row_id=source_row_id, status="lease_lost"
                        )
                    job.execution_stage = "response_received"
                    job.response_received_at = utc_now()
                    job.provider_name = llm_result.provider_name
                    job.provider_model = llm_result.provider_model
                    job.provider_request_id = llm_result.provider_request_id
                    job.llm_raw_response = raw_response
        else:
            llm_provider = self._judge.provider_name
            llm_model = self._judge.provider_model

        # Stage 3: Validate & persist structured verdict + verdict_evidence links.
        if verdict is None:
            try:
                assert raw_response is not None
                verdict = parse_verdict_from_raw(raw_response)
            except Exception as exc:
                async with self._session_factory() as session:
                    async with session.begin():
                        job = await self._owns_job(session, job_id, claim_generation)
                        if job is not None:
                            job.status = "failed"
                            job.last_error = f"Invalid verdict JSON: {exc}"[:4000]
                            job.locked_by = None
                            job.lease_expires_at = None
                        rr = await session.get(ResearchRun, research_run_id)
                        if rr is not None:
                            rr.status = "failed"
                            rr.completed_at = utc_now()
                            rr.failure_reason = f"Invalid verdict JSON: {exc}"[:4000]
                return JobExecutionOutcome(
                    job_id=job_id,
                    source_row_id=source_row_id,
                    status="failed",
                    error=f"Invalid verdict JSON: {exc}",
                    research_run_id=research_run_id,
                )

        evaluated_at = utc_now()
        resolved_fit = verdict.resolved_fit()
        verdict_dict = {
            **verdict.model_dump(),
            "fit": resolved_fit,
            "profile_version": profile_version,
            "prompt_version": PROMPT_VERSION,
            "model": llm_model,
            "evaluated_at": evaluated_at.isoformat(),
        }

        verdict_id = uuid.uuid4()
        async with self._session_factory() as session:
            async with session.begin():
                job = await self._owns_job(session, job_id, claim_generation)
                if job is None:
                    return JobExecutionOutcome(
                        job_id=job_id, source_row_id=source_row_id, status="lease_lost"
                    )
                session.add(
                    Verdict(
                        id=verdict_id,
                        research_run_id=research_run_id,
                        fit=resolved_fit,
                        confidence=verdict.confidence,
                        fit_score=verdict.fit_score,
                        reasoning=verdict.resolved_reasoning(),
                        criterion_assessments=verdict.criterion_assessments,
                        missing_information=verdict.missing_information,
                        follow_up_question=verdict.follow_up_question,
                        llm_provider=llm_provider,
                        llm_model=llm_model,
                        prompt_version=PROMPT_VERSION,
                        profile_version=profile_version,
                        created_at=evaluated_at,
                    )
                )
                await session.flush()

                # Link verdict_evidence rows (matching cited URLs first, else all collected evidence).
                linked_ids: list[tuple[uuid.UUID, str]] = []
                for url in verdict.evidence_urls:
                    ev_id = evidence_url_to_id.get(url)
                    if ev_id is not None:
                        linked_ids.append((ev_id, f"Cited URL supporting verdict: {url}"))
                if not linked_ids:
                    linked_ids = [
                        (ev_id, claim[:300]) for ev_id, claim in all_evidence_ids
                    ]
                for ev_id, supported in linked_ids:
                    await session.execute(
                        pg_insert(VerdictEvidence)
                        .values(
                            id=uuid.uuid4(),
                            verdict_id=verdict_id,
                            evidence_id=ev_id,
                            claim_supported=supported,
                        )
                        .on_conflict_do_nothing(
                            index_elements=[
                                VerdictEvidence.verdict_id,
                                VerdictEvidence.evidence_id,
                            ]
                        )
                    )

                rr = await session.get(ResearchRun, research_run_id)
                if rr is not None:
                    rr.status = (
                        "insufficient_data" if resolved_fit == "insufficient_data" else "completed"
                    )
                    rr.completed_at = evaluated_at

                job.verdict = verdict_dict
                job.execution_stage = "result_persisted"
                job.result_persisted_at = evaluated_at
                job.status = "completed"
                job.completed_at = evaluated_at
                job.locked_by = None
                job.lease_expires_at = None
                job.last_error = None

        # Stage 4: Stale-input check + Google Sheets Results write-back + sheet_sync_logs audit.
        writeback_status = "skipped"
        sync_log_status = "pending"
        sync_error: Optional[str] = None

        async with self._session_factory() as session:
            current_src = await session.get(SourceCompanyRecord, source_record_id)
            input_changed = (
                current_src is not None
                and bool(job_input_hash := expected_input_hash)
                and len(job_input_hash) == 64
                and current_src.company_data_hash != job_input_hash
            )

        if input_changed:
            writeback_status = "skipped"
            sync_log_status = "skipped_stale"
            sync_error = "Company input_hash changed during research; skipped stale Sheet write-back"
        elif self._sheet_writer is not None and spreadsheet_id is not None:
            row_values = [
                source_row_id,
                company_name,
                website,
                verdict.is_ai_lab,
                verdict.fit_score,
                verdict.category,
                verdict.confidence,
                verdict.summary,
                "; ".join(verdict.key_signals),
                "; ".join(verdict.risks),
                "; ".join(verdict.evidence_urls),
                profile_version,
                llm_model,
                evaluated_at.isoformat(),
            ]
            try:
                await self._sheet_writer.upsert_verdict(
                    spreadsheet_id=spreadsheet_id,
                    worksheet_name=self._settings.intelligence_writeback_worksheet,
                    source_row_id=source_row_id,
                    row_values=row_values,
                )
                writeback_status = "written"
                sync_log_status = "synced"
            except Exception as exc:
                logger.warning(
                    "Sheet write-back failed after verdict persistence",
                    extra={"job_id": str(job_id), "source_row_id": source_row_id, "error": str(exc)},
                )
                writeback_status = "failed"
                sync_log_status = "failed"
                sync_error = str(exc)[:4000]
        else:
            sync_log_status = "pending"

        async with self._session_factory() as session:
            async with session.begin():
                session.add(
                    SheetSyncLog(
                        id=uuid.uuid4(),
                        verdict_id=verdict_id,
                        source_company_record_id=source_record_id,
                        status=sync_log_status,
                        attempt_count=1 if sync_log_status in {"synced", "failed"} else 0,
                        last_error=sync_error,
                        synced_at=utc_now() if sync_log_status == "synced" else None,
                        created_at=utc_now(),
                    )
                )
                await session.execute(
                    update(IntelligenceJob)
                    .where(IntelligenceJob.id == job_id)
                    .values(
                        sheet_writeback_status=writeback_status,
                        sheet_written_at=utc_now() if writeback_status == "written" else None,
                    )
                )

        logger.info(
            "Intelligence job completed",
            extra={
                "job_id": str(job_id),
                "research_run_id": str(research_run_id),
                "verdict_id": str(verdict_id),
                "source_row_id": source_row_id,
                "fit": resolved_fit,
                "fit_score": verdict.fit_score,
                "sheet_sync_status": sync_log_status,
            },
        )
        return JobExecutionOutcome(
            job_id=job_id,
            source_row_id=source_row_id,
            status="completed",
            sheet_writeback_status=writeback_status,
            research_run_id=research_run_id,
            verdict_id=verdict_id,
        )

    async def run_batch(self, max_jobs: Optional[int] = None) -> list[JobExecutionOutcome]:
        limit = max_jobs or self._settings.intelligence_max_jobs_per_run
        outcomes: list[JobExecutionOutcome] = []
        for _ in range(limit):
            outcome = await self.run_once()
            if outcome is None:
                break
            outcomes.append(outcome)
            if outcome.status == "skipped_budget":
                break
        return outcomes


async def _main(once: bool) -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    if not settings.gemini_api_key:
        logger.warning("GEMINI_API_KEY is not configured; skipping intelligence worker execution")
        return
    worker = IntelligenceWorker(get_session_factory(), settings=settings)
    if once:
        await worker.run_batch()
        await dispose_engine()
        return

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop_event.set)
    try:
        while not stop_event.is_set():
            outcomes = await worker.run_batch()
            if not outcomes:
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=5.0)
                except asyncio.TimeoutError:
                    continue
    finally:
        await dispose_engine()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run the Company Intelligence Agent worker")
    parser.add_argument("--once", action="store_true", help="Process up to max_jobs_per_run and exit")
    args = parser.parse_args()
    asyncio.run(_main(args.once))
