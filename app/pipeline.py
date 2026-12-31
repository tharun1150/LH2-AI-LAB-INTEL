import argparse
import asyncio
import hashlib
import json
import os
import signal
import socket
import time
import uuid
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from typing import Any, Awaitable, Callable, Optional

from sqlalchemy import and_, func, or_, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings, get_settings
from app.core.logging import configure_logging, get_logger
from app.core.target_profile import (
    ensure_target_profile_persisted,
    get_target_profile,
    load_company_requirements,
)
from app.database.base import sanitize_pg_json, sanitize_pg_text, utc_now
from app.database.session import dispose_engine, get_session_factory
from app.enrich.browser import (
    BrowserVerificationResult,
    SharedBrowserPool,
    run_browser_verification,
)
from app.enrich.collector_runtime import (
    AdaptiveConcurrencyController,
    DomainCache,
    PerDomainLimiter,
)
from app.enrich.evidence import normalize_and_validate_evidence
from app.enrich.http_collector import HttpCollectionResult, collect_official_website_http
from app.enrich.news import NewsItem, fetch_company_news
from app.integrations.google_sheets.client import GoogleClientFactory
from app.integrations.google_sheets.writer import (
    GoogleSheetsVerdictWriter,
    SheetVerdictWriter,
    build_results_row,
)
from app.judge import (
    PROMPT_VERSION,
    AmbiguousLLMTimeoutError,
    CompanyJudge,
    CompanyVerdict,
    FinalVerdictDecision,
    GeminiJudge,
    OpenAICompatibleJudge,
    PermanentLLMError,
    RateLimitLLMError,
    compute_backend_verdict,
    parse_batch_verdicts_from_raw,
    parse_verdict_from_raw,
)
from app.llm_gateway import NoBatchCapacityError, ProviderQuotaState, QuotaAwareLLMGateway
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
from app.models.spreadsheet_source import DataSource

logger = get_logger(__name__)

EvidenceFetcher = Callable[[str, str], Awaitable[dict[str, Any]]]


async def default_signal_collector(
    company_name: str,
    website: str,
    *,
    cache: Optional[DomainCache] = None,
    domain_limiter: Optional[PerDomainLimiter] = None,
    adaptive_limiter: Optional[AdaptiveConcurrencyController] = None,
    browser_pool: Optional[SharedBrowserPool] = None,
    topic_keywords: Optional[tuple[str, ...]] = None,
    requirements_path: Optional[str] = None,
) -> dict[str, Any]:
    """Run S1 (HTTPX+BS4), S2 (External RSS+articles), and S3 (two-level Playwright) in parallel."""
    resolved_keywords = topic_keywords
    if resolved_keywords is None:
        _, _, resolved_keywords = load_company_requirements(requirements_path)
    http_task = collect_official_website_http(
        website,
        cache=cache,
        domain_limiter=domain_limiter,
        adaptive_limiter=adaptive_limiter,
    )
    news_task = fetch_company_news(company_name, topic_keywords=resolved_keywords)
    browser_task = run_browser_verification(website, pool=browser_pool, deep_if_thin=True)

    http_res, news_items, browser_res = await asyncio.gather(
        http_task, news_task, browser_task, return_exceptions=True
    )

    if isinstance(http_res, Exception):
        http_payload: dict[str, Any] = {
            "status": "failed",
            "collection_method": "httpx",
            "error": str(http_res),
            "pages": [],
        }
    else:
        assert isinstance(http_res, HttpCollectionResult)
        http_payload = {
            "status": http_res.status,
            "collection_method": "httpx",
            "error": http_res.error,
            "pages": [
                {
                    "requested_url": p.requested_url,
                    "final_url": p.final_url,
                    "canonical_url": p.canonical_url,
                    "page_title": p.page_title,
                    "text_excerpt": p.text_excerpt,
                    "source_type": p.source_type,
                    "collection_method": p.collection_method,
                }
                for p in http_res.pages
            ],
        }

    if isinstance(news_items, Exception):
        news_payload: list[dict[str, str]] = []
        news_status = "failed"
        news_error: Optional[str] = str(news_items)
    else:
        news_payload = [item.to_dict() for item in news_items]
        news_status = "completed"
        news_error = None

    if isinstance(browser_res, Exception):
        browser_payload: dict[str, Any] = {
            "status": "failed",
            "collection_method": "playwright",
            "error": str(browser_res),
        }
    else:
        assert isinstance(browser_res, BrowserVerificationResult)
        browser_payload = {
            "status": browser_res.status,
            "collection_method": "playwright",
            "depth": browser_res.depth,
            "requested_url": browser_res.requested_url,
            "final_url": browser_res.final_url,
            "title": browser_res.title,
            "text_excerpt": browser_res.text_excerpt,
            "error": browser_res.error,
        }

    return {
        "http": http_payload,
        "news": news_payload,
        "news_meta": {"status": news_status, "error": news_error},
        "browser": browser_payload,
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


def has_any_llm_key(settings: Settings) -> bool:
    return any(
        [
            bool(settings.gemini_api_key and settings.gemini_api_key != "your_gemini_api_key_here"),
            bool(settings.groq_api_key),
            bool(settings.cerebras_api_key),
            bool(settings.openrouter_api_key),
            bool(
                settings.fallback_llm_api_key
                and settings.fallback_llm_base_url
                and settings.fallback_llm_model
            ),
            bool(
                settings.local_llm_enabled
                and settings.local_llm_base_url
                and settings.local_llm_model
            ),
        ]
    )


def build_default_llm_gateway(settings: Settings) -> QuotaAwareLLMGateway:
    """Build RPM/TPM-aware gateway across up to 5 free-tier APIs plus optional local LLM (Ollama)."""
    providers: list[tuple[CompanyJudge, ProviderQuotaState]] = []

    if settings.gemini_api_key and settings.gemini_api_key != "your_gemini_api_key_here":
        primary = GeminiJudge(
            api_key=settings.gemini_api_key,
            model=settings.gemini_model,
            timeout_seconds=settings.gemini_api_timeout_seconds,
            max_evidence_chars=settings.intelligence_max_evidence_chars,
            requirements_path=settings.company_requirements_path,
        )
        providers.append(
            (
                primary,
                ProviderQuotaState(
                    name=primary.provider_name,
                    model=primary.provider_model,
                    rpm_limit=settings.gemini_rpm_limit,
                    tpm_limit=settings.gemini_tpm_limit,
                    daily_limit=settings.intelligence_max_llm_calls_per_day,
                    tier=1,
                    max_batch_size=settings.intelligence_llm_batch_size,
                ),
            )
        )

    optional_openai_providers = [
        (
            "groq",
            settings.groq_api_key,
            settings.groq_base_url,
            settings.groq_model,
            settings.groq_rpm_limit,
            settings.groq_tpm_limit,
            settings.groq_daily_limit,
        ),
        (
            "cerebras",
            settings.cerebras_api_key,
            settings.cerebras_base_url,
            settings.cerebras_model,
            settings.cerebras_rpm_limit,
            settings.cerebras_tpm_limit,
            settings.cerebras_daily_limit,
        ),
        (
            "openrouter",
            settings.openrouter_api_key,
            settings.openrouter_base_url,
            settings.openrouter_model,
            settings.openrouter_rpm_limit,
            settings.openrouter_tpm_limit,
            settings.openrouter_daily_limit,
        ),
        (
            settings.fallback_llm_provider_name,
            settings.fallback_llm_api_key,
            settings.fallback_llm_base_url,
            settings.fallback_llm_model,
            settings.fallback_llm_rpm_limit,
            settings.fallback_llm_tpm_limit,
            settings.fallback_llm_daily_limit,
        ),
    ]
    for name, api_key, base_url, model, rpm, tpm, daily in optional_openai_providers:
        if api_key and base_url and model:
            adapter = OpenAICompatibleJudge(
                provider_name=name,
                api_key=api_key,
                base_url=base_url,
                model=model,
                timeout_seconds=settings.gemini_api_timeout_seconds,
                max_evidence_chars=settings.intelligence_max_evidence_chars,
                requirements_path=settings.company_requirements_path,
            )
            providers.append(
                (
                    adapter,
                    ProviderQuotaState(
                        name=name,
                        model=model,
                        rpm_limit=rpm,
                        tpm_limit=tpm,
                        daily_limit=daily,
                        tier=1,
                        max_batch_size=settings.intelligence_llm_batch_size,
                    ),
                )
            )

    if (
        settings.local_llm_enabled
        and settings.local_llm_base_url
        and settings.local_llm_model
    ):
        local_adapter = OpenAICompatibleJudge(
            provider_name=settings.local_llm_provider_name,
            api_key=settings.local_llm_api_key,
            base_url=settings.local_llm_base_url,
            model=settings.local_llm_model,
            timeout_seconds=settings.local_llm_timeout_seconds,
            max_evidence_chars=settings.intelligence_max_evidence_chars,
            requirements_path=settings.company_requirements_path,
        )
        providers.append(
            (
                local_adapter,
                ProviderQuotaState(
                    name=settings.local_llm_provider_name,
                    model=settings.local_llm_model,
                    rpm_limit=settings.local_llm_rpm_limit,
                    tpm_limit=settings.local_llm_tpm_limit,
                    daily_limit=settings.local_llm_daily_limit,
                    tier=2,
                    max_batch_size=1,
                ),
            )
        )

    if not providers:
        # Keep placeholder Gemini judge so callers get clean PermanentLLMError if misconfigured.
        fallback_gemini = GeminiJudge(
            api_key=settings.gemini_api_key,
            model=settings.gemini_model,
            timeout_seconds=settings.gemini_api_timeout_seconds,
            max_evidence_chars=settings.intelligence_max_evidence_chars,
            requirements_path=settings.company_requirements_path,
        )
        providers.append(
            (
                fallback_gemini,
                ProviderQuotaState(
                    name=fallback_gemini.provider_name,
                    model=fallback_gemini.provider_model,
                    rpm_limit=settings.gemini_rpm_limit,
                    tpm_limit=settings.gemini_tpm_limit,
                    daily_limit=settings.intelligence_max_llm_calls_per_day,
                ),
            )
        )
    return QuotaAwareLLMGateway(providers)


class IntelligenceWorker:
    """Executes Domain 7 research -> evidence -> verified package -> Gemini -> backend score -> Sheet sync."""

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
        self._judge = judge or build_default_llm_gateway(self._settings)
        self._evidence_fetcher = evidence_fetcher or default_signal_collector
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

    async def _sync_source_sheet_entries(
        self,
        spreadsheet_id: str,
        entries_with_ws: list[tuple[str, Optional[str], list[Any]]],
    ) -> None:
        """Mirror verdict output columns back onto matching rows of the source input worksheet(s)."""
        if not (
            self._settings.intelligence_writeback_source_sheet
            and self._sheet_writer is not None
            and hasattr(self._sheet_writer, "batch_upsert_source_verdicts")
        ):
            return
        by_src_ws: dict[str, list[tuple[str, list[Any]]]] = {}
        for source_row_id, src_ws, row_values in entries_with_ws:
            if src_ws and src_ws != self._settings.intelligence_writeback_worksheet:
                by_src_ws.setdefault(src_ws, []).append((source_row_id, row_values))
        for src_ws, src_entries in by_src_ws.items():
            await self._sheet_writer.batch_upsert_source_verdicts(
                spreadsheet_id=spreadsheet_id,
                worksheet_name=src_ws,
                entries=src_entries,
            )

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

    async def _seed_gateway_daily_counts(self) -> None:
        """Seed in-memory provider daily counters from today's persisted Neon LLM responses."""
        if not hasattr(self._judge, "seed_daily_counts"):
            return
        now = utc_now()
        day_start = datetime(now.year, now.month, now.day, tzinfo=timezone.utc)
        seen_hashes: dict[tuple[str, str], set[str]] = {}
        try:
            async with self._session_factory() as session:
                rows = (
                    await session.execute(
                        select(
                            IntelligenceJob.id,
                            IntelligenceJob.provider_name,
                            IntelligenceJob.provider_model,
                            IntelligenceJob.llm_raw_response,
                        ).where(
                            func.coalesce(
                                IntelligenceJob.request_started_at,
                                IntelligenceJob.result_persisted_at,
                            )
                            >= day_start,
                            IntelligenceJob.provider_name.is_not(None),
                            IntelligenceJob.provider_name != "deterministic",
                        )
                    )
                ).all()
            for jid, prov, model, raw_resp in rows:
                if not prov or not model:
                    continue
                key = (prov, model)
                if raw_resp is not None:
                    sig = hashlib.sha256(
                        json.dumps(raw_resp, sort_keys=True, default=str).encode("utf-8")
                    ).hexdigest()
                else:
                    sig = f"job:{jid}"
                seen_hashes.setdefault(key, set()).add(sig)
            counts = {k: len(v) for k, v in seen_hashes.items()}
            if counts:
                self._judge.seed_daily_counts(counts)
        except Exception as exc:
            logger.warning(
                "Could not seed gateway daily counts from DB; continuing with fresh counters",
                extra={"error": str(exc)},
            )

    def _effective_global_daily_cap(self) -> int:
        if hasattr(self._judge, "total_daily_capacity"):
            return max(
                self._settings.intelligence_max_llm_calls_per_day,
                int(self._judge.total_daily_capacity()),
            )
        return self._settings.intelligence_max_llm_calls_per_day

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
        global_cap = self._effective_global_daily_cap()
        if global_calls >= global_cap:
            return False, f"Global daily LLM limit reached ({global_calls}/{global_cap})"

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

        # Load job context, ensure target profile persisted, and create research_run.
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
                source_worksheet_name = source.worksheet_name if source is not None else None
                profile_version = job.profile_version
                expected_input_hash = job.input_hash or src_rec.company_data_hash
                evidence_snapshot = job.evidence_snapshot
                raw_response = job.llm_raw_response
                execution_stage = job.execution_stage

                profile = get_target_profile(
                    profile_version,
                    requirements_path=self._settings.company_requirements_path,
                )
                await ensure_target_profile_persisted(session, profile)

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

        # If a prior worker crashed after request_started with no response, stop to prevent double billing.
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

        # Stage 1: Collect 3 independent signals, record signal_tasks, normalize, validate quality.
        if evidence_snapshot is None:
            evidence_snapshot = sanitize_pg_json(await self._evidence_fetcher(company_name, website))
            async with self._session_factory() as session:
                async with session.begin():
                    job = await self._owns_job(session, job_id, claim_generation)
                    if job is None:
                        return JobExecutionOutcome(
                            job_id=job_id, source_row_id=source_row_id, status="lease_lost"
                        )
                    job.evidence_snapshot = evidence_snapshot
                    job.execution_stage = "evidence_collected"

        profile = get_target_profile(
            profile_version,
            requirements_path=self._settings.company_requirements_path,
        )
        quality_report = normalize_and_validate_evidence(
            company_name=company_name,
            website=website,
            evidence_snapshot=evidence_snapshot,
            profile=profile,
        )

        # Persist signal_tasks + evidence_records with deterministic EV-001..EV-N references.
        http_block = evidence_snapshot.get("http") or {}
        news_list = evidence_snapshot.get("news") or []
        news_meta = evidence_snapshot.get("news_meta") or {}
        browser_block = evidence_snapshot.get("browser") or {}
        now = utc_now()

        ev_ref_to_db: dict[str, tuple[uuid.UUID, str, str]] = {}  # EV-001 -> (uuid, url, claim)
        ordered_package_items: list[dict[str, Any]] = []

        async with self._session_factory() as session:
            async with session.begin():
                rr = await session.get(ResearchRun, research_run_id)
                if rr is not None:
                    rr.browser_verified = quality_report.browser_verified

                http_status = str(http_block.get("status") or ("completed" if http_block.get("pages") or (evidence_snapshot.get("website") or {}).get("text_excerpt") else "failed"))
                browser_status = str(browser_block.get("status") or ("completed" if quality_report.browser_verified else "failed"))
                news_status = str(news_meta.get("status") or "completed")

                session.add_all(
                    [
                        SignalTask(
                            id=uuid.uuid4(),
                            research_run_id=research_run_id,
                            signal_key="official_website",
                            collection_method="httpx",
                            status=http_status if http_status in {"completed", "failed"} else "completed",
                            attempt_count=1,
                            items_collected=len(http_block.get("pages") or []),
                            error_message=http_block.get("error"),
                            started_at=now,
                            completed_at=now,
                        ),
                        SignalTask(
                            id=uuid.uuid4(),
                            research_run_id=research_run_id,
                            signal_key="external_market",
                            collection_method="rss",
                            status=news_status if news_status in {"completed", "failed"} else "completed",
                            attempt_count=1,
                            items_collected=len(news_list),
                            error_message=news_meta.get("error"),
                            started_at=now,
                            completed_at=now,
                        ),
                        SignalTask(
                            id=uuid.uuid4(),
                            research_run_id=research_run_id,
                            signal_key="browser_verification",
                            collection_method="playwright",
                            status="completed" if quality_report.browser_verified else ("failed" if browser_status == "failed" else "completed"),
                            attempt_count=1,
                            items_collected=1 if quality_report.browser_verified else 0,
                            error_message=browser_block.get("error"),
                            started_at=now,
                            completed_at=now,
                        ),
                    ]
                )

                for idx, rec in enumerate(quality_report.records, start=1):
                    ev_id = uuid.uuid4()
                    stmt = (
                        pg_insert(EvidenceRecord)
                        .values(
                            id=ev_id,
                            research_run_id=research_run_id,
                            source_url=rec.source_url,
                            canonical_url=rec.canonical_url,
                            source_domain=rec.source_domain,
                            publisher_name=rec.publisher_name,
                            origin_group=rec.origin_group,
                            page_title=rec.page_title,
                            source_type=rec.source_type,
                            collection_method=rec.collection_method,
                            signal_type=rec.signal_type,
                            normalized_claim=rec.normalized_claim,
                            source_excerpt=rec.source_excerpt,
                            raw_content_reference=rec.raw_content_reference,
                            content_hash=rec.content_hash,
                            is_independent=rec.is_independent,
                            relevance_score=rec.relevance_score,
                            verification_status=rec.verification_status,
                            criterion_tags=rec.criterion_tags,
                            quality_flags=rec.quality_flags,
                            published_at=rec.published_at,
                            collected_at=now,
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
                        ev_ref = f"EV-{idx:03d}"
                        ev_ref_to_db[ev_ref] = (inserted_id, rec.source_url, rec.normalized_claim)
                        ordered_package_items.append(
                            {
                                "evidence_id": ev_ref,
                                "source_url": rec.source_url,
                                "source_type": rec.source_type,
                                "publisher_name": rec.publisher_name,
                                "origin_group": rec.origin_group,
                                "collection_method": rec.collection_method,
                                "verification_status": rec.verification_status,
                                "is_independent": rec.is_independent,
                                "criterion_tags": rec.criterion_tags,
                                "quality_flags": rec.quality_flags,
                                "published_at": rec.published_at.isoformat() if rec.published_at else None,
                                "excerpt": rec.source_excerpt,
                            }
                        )

        evidence_package = {
            "evidence_items": ordered_package_items,
            "quality_summary": {
                "independent_origin_count": quality_report.independent_origin_count,
                "criteria_covered": list(quality_report.criteria_covered),
                "browser_verified": quality_report.browser_verified,
                "has_conflicts": quality_report.has_conflicts,
                "quality_flags": list(quality_report.quality_flags),
            },
        }

        # Stage 2: Evidence sufficiency gate (never waste LLM calls on empty evidence).
        verdict: Optional[CompanyVerdict] = None
        decision: Optional[FinalVerdictDecision] = None
        llm_provider = "system"
        llm_model = "insufficient_evidence_rule"

        if raw_response is None and not quality_report.sufficient_evidence:
            verdict = CompanyVerdict(
                is_ai_lab=False,
                fit="insufficient_data",
                fit_score=0,
                category="adjacent",
                confidence=0.1,
                summary="Insufficient verified evidence to evaluate company against target profile.",
                reasoning=(
                    "No usable evidence passed quality checks. "
                    f"Quality flags: {list(quality_report.quality_flags)}."
                ),
                missing_information=["Accessible official website content", "Independent external signals"],
                follow_up_question=f"Can you confirm the active public website for {company_name}?",
                evidence_ids=[],
            )
            decision = FinalVerdictDecision(
                fit="insufficient_data",
                fit_score=0,
                backend_score=0.0,
                confidence_label="low",
                confidence_score=0.1,
                cited_evidence_ids=(),
            )
        elif raw_response is None:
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
                    evidence_package=evidence_package,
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
            except RateLimitLLMError as exc:
                async with self._session_factory() as session:
                    async with session.begin():
                        job = await self._owns_job(session, job_id, claim_generation)
                        if job is not None:
                            exhausted = job.attempt_count >= self._settings.ingestion_max_attempts
                            # Evidence snapshot is preserved; revert stage so retry won't trigger double-billing crash guard.
                            job.execution_stage = "evidence_collected"
                            job.status = "failed" if exhausted else "pending"
                            job.available_at = utc_now() + timedelta(seconds=exc.retry_after_seconds)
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
                    status="rate_limited",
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
                    job.llm_raw_response = sanitize_pg_json(raw_response)
        else:
            llm_provider = self._judge.provider_name
            llm_model = self._judge.provider_model

        # Stage 3: Strict Pydantic validation + evidence ID ownership check + backend scoring.
        if verdict is None or decision is None:
            try:
                assert raw_response is not None
                verdict = parse_verdict_from_raw(raw_response)
                decision = compute_backend_verdict(
                    verdict=verdict,
                    profile=profile,
                    valid_evidence_ids=set(ev_ref_to_db.keys()),
                    browser_verified=quality_report.browser_verified,
                    has_conflicts=quality_report.has_conflicts,
                )
            except Exception as exc:
                async with self._session_factory() as session:
                    async with session.begin():
                        job = await self._owns_job(session, job_id, claim_generation)
                        if job is not None:
                            job.status = "failed"
                            job.last_error = f"Verdict validation failed: {exc}"[:4000]
                            job.locked_by = None
                            job.lease_expires_at = None
                        rr = await session.get(ResearchRun, research_run_id)
                        if rr is not None:
                            rr.status = "failed"
                            rr.completed_at = utc_now()
                            rr.failure_reason = f"Verdict validation failed: {exc}"[:4000]
                return JobExecutionOutcome(
                    job_id=job_id,
                    source_row_id=source_row_id,
                    status="failed",
                    error=f"Verdict validation failed: {exc}",
                    research_run_id=research_run_id,
                )

        evaluated_at = utc_now()
        resolved_urls = [
            ev_ref_to_db[eid][1] for eid in decision.cited_evidence_ids if eid in ev_ref_to_db
        ] or [url for _, url, _ in ev_ref_to_db.values()]
        verdict_dict = {
            **verdict.model_dump(),
            "fit": decision.fit,
            "fit_score": decision.fit_score,
            "backend_score": decision.backend_score,
            "confidence": decision.confidence_label,
            "confidence_score": decision.confidence_score,
            "evidence_urls": resolved_urls,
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
                        fit=decision.fit,
                        confidence=decision.confidence_label,
                        confidence_score=decision.confidence_score,
                        fit_score=decision.fit_score,
                        backend_score=decision.backend_score,
                        reasoning=verdict.resolved_reasoning(),
                        criterion_assessments=[ca.model_dump() for ca in verdict.criterion_assessments],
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

                # Link strictly validated evidence_ids (or all collected evidence if uncited).
                link_refs = list(decision.cited_evidence_ids) or list(ev_ref_to_db.keys())
                for ref in link_refs:
                    if ref not in ev_ref_to_db:
                        continue
                    ev_uuid, _, claim_txt = ev_ref_to_db[ref]
                    await session.execute(
                        pg_insert(VerdictEvidence)
                        .values(
                            id=uuid.uuid4(),
                            verdict_id=verdict_id,
                            evidence_id=ev_uuid,
                            claim_supported=f"[{ref}] {claim_txt[:280]}",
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
                        "insufficient_data" if decision.fit == "insufficient_data" else "completed"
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
                and bool(expected_input_hash)
                and len(expected_input_hash) == 64
                and current_src.company_data_hash != expected_input_hash
            )

        if input_changed:
            writeback_status = "skipped"
            sync_log_status = "skipped_stale"
            sync_error = "Company input_hash changed during research; skipped stale Sheet write-back"
        elif self._sheet_writer is not None and spreadsheet_id is not None:
            row_values = build_results_row(
                source_row_id=source_row_id,
                company_name=company_name,
                website=website,
                fit=decision.fit,
                fit_score=decision.fit_score,
                confidence_score=decision.confidence_score,
                reasoning=verdict.resolved_reasoning(),
                follow_up_question=verdict.follow_up_question,
                evidence_urls=resolved_urls,
                key_signals=verdict.key_signals,
                risks=verdict.risks,
                is_ai_lab=verdict.is_ai_lab,
                profile_version=profile_version,
                model=llm_model,
                evaluated_at_iso=evaluated_at.isoformat(),
            )
            try:
                await self._sheet_writer.upsert_verdict(
                    spreadsheet_id=spreadsheet_id,
                    worksheet_name=self._settings.intelligence_writeback_worksheet,
                    source_row_id=source_row_id,
                    row_values=row_values,
                )
                await self._sync_source_sheet_entries(
                    spreadsheet_id, [(source_row_id, source_worksheet_name, row_values)]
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
                "fit": decision.fit,
                "backend_score": decision.backend_score,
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

    async def retry_failed_sheet_syncs(self, *, limit: int = 50) -> int:
        """Retry failed Sheet write-backs from persisted verdicts without re-running Gemini."""
        if self._sheet_writer is None:
            return 0
        synced_count = 0
        async with self._session_factory() as session:
            rows = (
                await session.execute(
                    select(SheetSyncLog, Verdict, SourceCompanyRecord, DataSource, IntelligenceJob)
                    .join(Verdict, SheetSyncLog.verdict_id == Verdict.id)
                    .join(
                        SourceCompanyRecord,
                        SheetSyncLog.source_company_record_id == SourceCompanyRecord.id,
                    )
                    .join(DataSource, SourceCompanyRecord.source_id == DataSource.id)
                    .outerjoin(ResearchRun, Verdict.research_run_id == ResearchRun.id)
                    .outerjoin(IntelligenceJob, ResearchRun.intelligence_job_id == IntelligenceJob.id)
                    .where(SheetSyncLog.status == "failed")
                    .order_by(SheetSyncLog.created_at.asc())
                    .limit(limit)
                )
            ).all()

        pending_by_sheet: dict[str, list[tuple[uuid.UUID, str, Optional[str], list[Any]]]] = {}
        for sync_log, verdict, src_rec, source, job in rows:
            ev_urls: list[str] = []
            async with self._session_factory() as session:
                ev_urls = list(
                    (
                        await session.execute(
                            select(EvidenceRecord.source_url)
                            .join(
                                VerdictEvidence,
                                VerdictEvidence.evidence_id == EvidenceRecord.id,
                            )
                            .where(VerdictEvidence.verdict_id == verdict.id)
                        )
                    )
                    .scalars()
                    .all()
                )
            job_verdict = job.verdict if job and isinstance(job.verdict, dict) else {}
            row_values = build_results_row(
                source_row_id=src_rec.source_row_id,
                company_name=src_rec.source_company_name,
                website=src_rec.source_website,
                fit=verdict.fit,
                fit_score=verdict.fit_score,
                confidence_score=float(verdict.confidence_score),
                reasoning=verdict.reasoning,
                follow_up_question=verdict.follow_up_question,
                evidence_urls=ev_urls,
                key_signals=[str(x) for x in job_verdict.get("key_signals", [])],
                risks=[str(x) for x in job_verdict.get("risks", [])],
                is_ai_lab=bool(job_verdict.get("is_ai_lab", verdict.fit in {"fit", "partial_fit"})),
                profile_version=verdict.profile_version,
                model=verdict.llm_model,
                evaluated_at_iso=verdict.created_at.isoformat(),
            )
            pending_by_sheet.setdefault(source.spreadsheet_id, []).append(
                (sync_log.id, src_rec.source_row_id, source.worksheet_name, row_values)
            )

        for spreadsheet_id, group in pending_by_sheet.items():
            if hasattr(self._sheet_writer, "batch_upsert_verdicts"):
                try:
                    await self._sheet_writer.batch_upsert_verdicts(
                        spreadsheet_id=spreadsheet_id,
                        worksheet_name=self._settings.intelligence_writeback_worksheet,
                        entries=[(sid, rvals) for _, sid, _, rvals in group],
                    )
                    await self._sync_source_sheet_entries(
                        spreadsheet_id,
                        [(sid, src_ws, rvals) for _, sid, src_ws, rvals in group],
                    )
                    async with self._session_factory() as session:
                        async with session.begin():
                            for log_id, _, _ in group:
                                db_log = await session.get(SheetSyncLog, log_id)
                                if db_log is not None:
                                    db_log.status = "synced"
                                    db_log.attempt_count += 1
                                    db_log.last_error = None
                                    db_log.synced_at = utc_now()
                    synced_count += len(group)
                    continue
                except Exception as exc:
                    err_msg = str(exc)[:4000]
                    async with self._session_factory() as session:
                        async with session.begin():
                            for log_id, _, _ in group:
                                db_log = await session.get(SheetSyncLog, log_id)
                                if db_log is not None:
                                    db_log.attempt_count += 1
                                    db_log.last_error = err_msg
                    continue

            for log_id, source_row_id, _, row_values in group:
                try:
                    await self._sheet_writer.upsert_verdict(
                        spreadsheet_id=spreadsheet_id,
                        worksheet_name=self._settings.intelligence_writeback_worksheet,
                        source_row_id=source_row_id,
                        row_values=row_values,
                    )
                    async with self._session_factory() as session:
                        async with session.begin():
                            db_log = await session.get(SheetSyncLog, log_id)
                            if db_log is not None:
                                db_log.status = "synced"
                                db_log.attempt_count += 1
                                db_log.last_error = None
                                db_log.synced_at = utc_now()
                    synced_count += 1
                except Exception as exc:
                    async with self._session_factory() as session:
                        async with session.begin():
                            db_log = await session.get(SheetSyncLog, log_id)
                            if db_log is not None:
                                db_log.attempt_count += 1
                                db_log.last_error = str(exc)[:4000]
        return synced_count

    async def _claim_batch_jobs(self, limit: int) -> list[tuple[uuid.UUID, int]]:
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
                    .limit(limit)
                    .with_for_update(skip_locked=True)
                )
                jobs = list((await session.execute(stmt)).scalars().all())
                claimed: list[tuple[uuid.UUID, int]] = []
                for job in jobs:
                    job.status = "running"
                    job.locked_by = self._worker_id
                    job.lease_expires_at = lease_expiry
                    job.lease_generation += 1
                    job.attempt_count += 1
                    if job.started_at is None:
                        job.started_at = now
                    claimed.append((job.id, job.lease_generation))
                return claimed

    async def _requeue_job(
        self,
        job_id: uuid.UUID,
        claim_generation: int,
        *,
        error: str,
        delay_seconds: int = 30,
        research_run_id: Optional[uuid.UUID] = None,
        has_evidence: bool = False,
    ) -> None:
        async with self._session_factory() as session:
            async with session.begin():
                job = await self._owns_job(session, job_id, claim_generation)
                if job is not None:
                    exhausted = job.attempt_count >= self._settings.ingestion_max_attempts
                    job.execution_stage = "evidence_collected" if has_evidence else "queued"
                    job.status = "failed" if exhausted else "pending"
                    job.available_at = utc_now() + timedelta(seconds=delay_seconds)
                    job.last_error = error[:4000]
                    job.locked_by = None
                    job.lease_expires_at = None
                if research_run_id is not None:
                    rr = await session.get(ResearchRun, research_run_id)
                    if rr is not None:
                        rr.status = "failed"
                        rr.completed_at = utc_now()
                        rr.failure_reason = error[:4000]

    async def _persist_verdict_only(
        self,
        *,
        ctx: dict[str, Any],
        verdict: CompanyVerdict,
        decision: FinalVerdictDecision,
        llm_provider: str,
        llm_model: str,
        raw_response: Optional[dict[str, Any]],
    ) -> tuple[Optional[uuid.UUID], Optional[str], Optional[list[Any]], bool]:
        """Persist verdict + links + job state in Postgres; return info for bulk Sheet sync."""
        evaluated_at = utc_now()
        ev_map: dict[str, tuple[uuid.UUID, str, str]] = ctx["ev_ref_to_db"]
        resolved_urls = [
            ev_map[eid][1] for eid in decision.cited_evidence_ids if eid in ev_map
        ] or [url for _, url, _ in ev_map.values()]
        verdict_dict = {
            **verdict.model_dump(),
            "fit": decision.fit,
            "fit_score": decision.fit_score,
            "backend_score": decision.backend_score,
            "confidence": decision.confidence_label,
            "confidence_score": decision.confidence_score,
            "evidence_urls": resolved_urls,
            "profile_version": ctx["profile_version"],
            "prompt_version": PROMPT_VERSION,
            "model": llm_model,
            "evaluated_at": evaluated_at.isoformat(),
        }
        verdict_id = uuid.uuid4()
        async with self._session_factory() as session:
            async with session.begin():
                job = await self._owns_job(session, ctx["job_id"], ctx["claim_generation"])
                if job is None:
                    return None, None, None, False
                session.add(
                    Verdict(
                        id=verdict_id,
                        research_run_id=ctx["research_run_id"],
                        fit=decision.fit,
                        confidence=decision.confidence_label,
                        confidence_score=decision.confidence_score,
                        fit_score=decision.fit_score,
                        backend_score=decision.backend_score,
                        reasoning=verdict.resolved_reasoning(),
                        criterion_assessments=[ca.model_dump() for ca in verdict.criterion_assessments],
                        missing_information=verdict.missing_information,
                        follow_up_question=verdict.follow_up_question,
                        llm_provider=llm_provider,
                        llm_model=llm_model,
                        prompt_version=PROMPT_VERSION,
                        profile_version=ctx["profile_version"],
                        created_at=evaluated_at,
                    )
                )
                await session.flush()
                for ref in list(decision.cited_evidence_ids) or list(ev_map.keys()):
                    if ref not in ev_map:
                        continue
                    ev_uuid, _, claim_txt = ev_map[ref]
                    await session.execute(
                        pg_insert(VerdictEvidence)
                        .values(
                            id=uuid.uuid4(),
                            verdict_id=verdict_id,
                            evidence_id=ev_uuid,
                            claim_supported=f"[{ref}] {claim_txt[:280]}",
                        )
                        .on_conflict_do_nothing(
                            index_elements=[VerdictEvidence.verdict_id, VerdictEvidence.evidence_id]
                        )
                    )
                rr = await session.get(ResearchRun, ctx["research_run_id"])
                if rr is not None:
                    rr.status = "insufficient_data" if decision.fit == "insufficient_data" else "completed"
                    rr.completed_at = evaluated_at

                if raw_response is not None:
                    job.llm_raw_response = sanitize_pg_json(raw_response)
                    job.response_received_at = evaluated_at
                job.provider_name = llm_provider
                job.provider_model = llm_model
                job.verdict = sanitize_pg_json(verdict_dict)
                job.execution_stage = "result_persisted"
                job.result_persisted_at = evaluated_at
                job.status = "completed"
                job.completed_at = evaluated_at
                job.locked_by = None
                job.lease_expires_at = None
                job.last_error = None

                current_src = await session.get(SourceCompanyRecord, ctx["source_record_id"])
                expected_hash = ctx["expected_input_hash"]
                input_changed = (
                    current_src is not None
                    and bool(expected_hash)
                    and len(expected_hash) == 64
                    and current_src.company_data_hash != expected_hash
                )
                if input_changed:
                    session.add(
                        SheetSyncLog(
                            id=uuid.uuid4(),
                            verdict_id=verdict_id,
                            source_company_record_id=ctx["source_record_id"],
                            status="skipped_stale",
                            attempt_count=0,
                            last_error="Company input_hash changed during research; skipped stale Sheet write-back",
                            created_at=utc_now(),
                        )
                    )
                    job.sheet_writeback_status = "skipped"
                    return verdict_id, None, None, True

        row_values = build_results_row(
            source_row_id=ctx["source_row_id"],
            company_name=ctx["company_name"],
            website=ctx["website"],
            fit=decision.fit,
            fit_score=decision.fit_score,
            confidence_score=decision.confidence_score,
            reasoning=verdict.resolved_reasoning(),
            follow_up_question=verdict.follow_up_question,
            evidence_urls=resolved_urls,
            key_signals=verdict.key_signals,
            risks=verdict.risks,
            is_ai_lab=verdict.is_ai_lab,
            profile_version=ctx["profile_version"],
            model=llm_model,
            evaluated_at_iso=evaluated_at.isoformat(),
        )
        return verdict_id, ctx["spreadsheet_id"], row_values, False

    async def run_optimized_batch(
        self,
        max_jobs: int,
        *,
        max_seconds: Optional[float] = None,
    ) -> list[JobExecutionOutcome]:
        """Run safe checkpoint waves (default 25 jobs/wave) sharing one browser pool & cache."""
        await self._seed_gateway_daily_counts()
        deadline = time.monotonic() + max_seconds if max_seconds is not None else None
        wave_size = max(1, min(self._settings.intelligence_wave_size, max_jobs))
        cache = DomainCache(ttl_seconds=float(self._settings.intelligence_domain_cache_ttl_seconds))
        domain_limiter = PerDomainLimiter(max_per_domain=self._settings.intelligence_per_domain_concurrency)
        adaptive_limiter = AdaptiveConcurrencyController(
            min_limit=4,
            initial_limit=min(12, self._settings.intelligence_http_max_concurrency),
            max_limit=self._settings.intelligence_http_max_concurrency,
        )
        use_default_fetcher = self._evidence_fetcher is default_signal_collector
        all_outcomes: list[JobExecutionOutcome] = []
        remaining = max_jobs

        async def _execute_waves(browser_pool: Optional[SharedBrowserPool]) -> None:
            nonlocal remaining
            while remaining > 0:
                if deadline is not None and time.monotonic() >= deadline:
                    break
                wave_outcomes = await self._run_optimized_wave(
                    min(remaining, wave_size),
                    cache=cache,
                    domain_limiter=domain_limiter,
                    adaptive_limiter=adaptive_limiter,
                    browser_pool=browser_pool,
                    deadline=deadline,
                )
                if not wave_outcomes:
                    break
                all_outcomes.extend(wave_outcomes)
                remaining -= len(wave_outcomes)
                if any(o.status in {"rate_limited", "skipped_budget"} for o in wave_outcomes):
                    break

        if use_default_fetcher:
            async with SharedBrowserPool(
                max_concurrent_pages=self._settings.intelligence_browser_max_pages
            ) as pool:
                await _execute_waves(pool)
        else:
            await _execute_waves(None)
        return all_outcomes

    async def _run_optimized_wave(
        self,
        max_jobs: int,
        *,
        cache: DomainCache,
        domain_limiter: PerDomainLimiter,
        adaptive_limiter: AdaptiveConcurrencyController,
        browser_pool: Optional[SharedBrowserPool],
        deadline: Optional[float] = None,
    ) -> list[JobExecutionOutcome]:
        """Parallel collection + compact LLM batching + Neon commit + bulk Sheet sync for one wave."""
        claimed = await self._claim_batch_jobs(max_jobs)
        if not claimed:
            return []

        collect_sem = asyncio.Semaphore(self._settings.intelligence_http_max_concurrency)
        outcomes: list[JobExecutionOutcome] = []
        eligible: list[dict[str, Any]] = []
        sheet_queue: list[tuple[dict[str, Any], uuid.UUID, str, list[Any]]] = []

        use_default_fetcher = self._evidence_fetcher is default_signal_collector

        async def _prepare_one(
            job_id: uuid.UUID, claim_gen: int, browser_pool: Optional[SharedBrowserPool]
        ) -> Optional[dict[str, Any]]:
            async with self._session_factory() as session:
                async with session.begin():
                    job = await self._owns_job(session, job_id, claim_gen)
                    if job is None:
                        return None
                    src_rec = await session.get(SourceCompanyRecord, job.source_record_id)
                    if src_rec is None:
                        job.status = "failed"
                        job.last_error = "Source company record missing"
                        job.locked_by = None
                        job.lease_expires_at = None
                        return None
                    source = await session.get(DataSource, src_rec.source_id)
                    profile = get_target_profile(
                        job.profile_version,
                        requirements_path=self._settings.company_requirements_path,
                    )
                    await ensure_target_profile_persisted(session, profile)
                    rr = ResearchRun(
                        id=uuid.uuid4(),
                        company_id=job.company_id,
                        source_company_record_id=src_rec.id,
                        intelligence_job_id=job_id,
                        input_hash=job.input_hash or src_rec.company_data_hash,
                        profile_version=job.profile_version,
                        status="collecting_evidence",
                        started_at=utc_now(),
                    )
                    session.add(rr)
                    await session.flush()
                    ctx = {
                        "job_id": job_id,
                        "claim_generation": claim_gen,
                        "company_id": job.company_id,
                        "source_record_id": src_rec.id,
                        "source_row_id": src_rec.source_row_id,
                        "company_name": src_rec.source_company_name,
                        "website": src_rec.source_website,
                        "spreadsheet_id": source.spreadsheet_id if source else None,
                        "source_worksheet_name": source.worksheet_name if source else None,
                        "profile_version": job.profile_version,
                        "expected_input_hash": job.input_hash or src_rec.company_data_hash,
                        "evidence_snapshot": job.evidence_snapshot,
                        "raw_response": job.llm_raw_response,
                        "execution_stage": job.execution_stage,
                        "research_run_id": rr.id,
                        "profile": profile,
                    }

            if ctx["execution_stage"] == "request_started" and ctx["raw_response"] is None:
                async with self._session_factory() as session:
                    async with session.begin():
                        job = await self._owns_job(session, job_id, claim_gen)
                        if job is not None:
                            job.execution_stage = "ambiguous_timeout"
                            job.status = "failed"
                            job.last_error = "Prior attempt crashed after request_started; manual review required"
                            job.locked_by = None
                            job.lease_expires_at = None
                outcomes.append(
                    JobExecutionOutcome(
                        job_id=job_id,
                        source_row_id=ctx["source_row_id"],
                        status="ambiguous_timeout",
                        error="Ambiguous prior LLM dispatch",
                        research_run_id=ctx["research_run_id"],
                    )
                )
                return None

            try:
                if ctx["evidence_snapshot"] is None:
                    async with collect_sem:
                        if use_default_fetcher:
                            snap = await default_signal_collector(
                                ctx["company_name"],
                                ctx["website"],
                                cache=cache,
                                domain_limiter=domain_limiter,
                                adaptive_limiter=adaptive_limiter,
                                browser_pool=browser_pool,
                                topic_keywords=ctx["profile"].custom_keywords,
                                requirements_path=self._settings.company_requirements_path,
                            )
                        else:
                            snap = await self._evidence_fetcher(ctx["company_name"], ctx["website"])
                    ctx["evidence_snapshot"] = sanitize_pg_json(snap)
                    async with self._session_factory() as session:
                        async with session.begin():
                            job = await self._owns_job(session, job_id, claim_gen)
                            if job is None:
                                return None
                            job.evidence_snapshot = ctx["evidence_snapshot"]
                            job.execution_stage = "evidence_collected"

                report = normalize_and_validate_evidence(
                    company_name=ctx["company_name"],
                    website=ctx["website"],
                    evidence_snapshot=ctx["evidence_snapshot"],
                    profile=ctx["profile"],
                )
                now = utc_now()
                http_block = ctx["evidence_snapshot"].get("http") or {}
                news_list = ctx["evidence_snapshot"].get("news") or []
                news_meta = ctx["evidence_snapshot"].get("news_meta") or {}
                browser_block = ctx["evidence_snapshot"].get("browser") or {}
                ev_map: dict[str, tuple[uuid.UUID, str, str]] = {}
                pkg_items: list[dict[str, Any]] = []

                async with self._session_factory() as session:
                    async with session.begin():
                        rr = await session.get(ResearchRun, ctx["research_run_id"])
                        if rr is not None:
                            rr.browser_verified = report.browser_verified
                        http_st = str(http_block.get("status") or ("completed" if http_block.get("pages") else "failed"))
                        br_st = str(browser_block.get("status") or ("completed" if report.browser_verified else "failed"))
                        nw_st = str(news_meta.get("status") or "completed")
                        session.add_all(
                            [
                                SignalTask(
                                    id=uuid.uuid4(),
                                    research_run_id=ctx["research_run_id"],
                                    signal_key="official_website",
                                    collection_method="httpx",
                                    status=http_st if http_st in {"completed", "failed"} else "completed",
                                    attempt_count=1,
                                    items_collected=len(http_block.get("pages") or []),
                                    error_message=http_block.get("error"),
                                    started_at=now,
                                    completed_at=now,
                                ),
                                SignalTask(
                                    id=uuid.uuid4(),
                                    research_run_id=ctx["research_run_id"],
                                    signal_key="external_market",
                                    collection_method="rss",
                                    status=nw_st if nw_st in {"completed", "failed"} else "completed",
                                    attempt_count=1,
                                    items_collected=len(news_list),
                                    error_message=news_meta.get("error"),
                                    started_at=now,
                                    completed_at=now,
                                ),
                                SignalTask(
                                    id=uuid.uuid4(),
                                    research_run_id=ctx["research_run_id"],
                                    signal_key="browser_verification",
                                    collection_method="playwright",
                                    status=br_st if br_st in {"completed", "failed"} else "completed",
                                    attempt_count=1,
                                    items_collected=1 if report.browser_verified else 0,
                                    error_message=browser_block.get("error"),
                                    metadata_json={"depth": browser_block.get("depth", "lightweight")},
                                    started_at=now,
                                    completed_at=now,
                                ),
                            ]
                        )
                        for idx, rec in enumerate(report.records, start=1):
                            ev_id = uuid.uuid4()
                            ref = f"EV-{idx:03d}"
                            await session.execute(
                                pg_insert(EvidenceRecord)
                                .values(
                                    id=ev_id,
                                    research_run_id=ctx["research_run_id"],
                                    source_url=rec.source_url,
                                    canonical_url=rec.canonical_url,
                                    source_domain=rec.source_domain,
                                    publisher_name=rec.publisher_name,
                                    origin_group=rec.origin_group,
                                    page_title=rec.page_title,
                                    source_type=rec.source_type,
                                    collection_method=rec.collection_method,
                                    signal_type=rec.signal_type,
                                    normalized_claim=rec.normalized_claim,
                                    source_excerpt=rec.source_excerpt,
                                    raw_content_reference=rec.raw_content_reference,
                                    content_hash=rec.content_hash,
                                    is_independent=rec.is_independent,
                                    relevance_score=rec.relevance_score,
                                    verification_status=rec.verification_status,
                                    criterion_tags=rec.criterion_tags,
                                    quality_flags=rec.quality_flags,
                                    published_at=rec.published_at,
                                    collected_at=now,
                                )
                                .on_conflict_do_nothing(
                                    index_elements=[EvidenceRecord.research_run_id, EvidenceRecord.content_hash]
                                )
                            )
                            stored = (
                                await session.execute(
                                    select(EvidenceRecord.id).where(
                                        EvidenceRecord.research_run_id == ctx["research_run_id"],
                                        EvidenceRecord.content_hash == rec.content_hash,
                                    )
                                )
                            ).scalar_one()
                            ev_map[ref] = (stored, rec.source_url, rec.normalized_claim)
                            pkg_items.append(
                                {
                                    "evidence_id": ref,
                                    "source_type": rec.source_type,
                                    "collection_method": rec.collection_method,
                                    "publisher": rec.publisher_name,
                                    "source_url": rec.source_url,
                                    "is_independent": rec.is_independent,
                                    "verification_status": rec.verification_status,
                                    "criterion_tags": rec.criterion_tags,
                                    "claim": rec.normalized_claim,
                                }
                            )

                ctx["quality_report"] = report
                ctx["ev_ref_to_db"] = ev_map
                ctx["evidence_package"] = {
                    "browser_verified": report.browser_verified,
                    "independent_origin_count": report.independent_origin_count,
                    "criteria_covered": list(report.criteria_covered),
                    "has_conflicts": report.has_conflicts,
                    "quality_flags": list(report.quality_flags),
                    "evidence": pkg_items,
                }
                return ctx
            except Exception as exc:
                err_msg = sanitize_pg_text(f"Preparation failed: {exc}")[:4000]
                logger.warning(
                    "Company signal preparation failed; isolating failure",
                    extra={"source_row_id": ctx["source_row_id"], "error": err_msg},
                )
                async with self._session_factory() as session:
                    async with session.begin():
                        job = await self._owns_job(session, job_id, claim_gen)
                        if job is not None:
                            job.status = "failed"
                            job.last_error = err_msg
                            job.locked_by = None
                            job.lease_expires_at = None
                        rr = await session.get(ResearchRun, ctx["research_run_id"])
                        if rr is not None:
                            rr.status = "failed"
                            rr.completed_at = utc_now()
                            rr.failure_reason = err_msg
                outcomes.append(
                    JobExecutionOutcome(
                        job_id=job_id,
                        source_row_id=ctx["source_row_id"],
                        status="failed",
                        error=err_msg,
                        research_run_id=ctx["research_run_id"],
                    )
                )
                return None

        batch_size = max(1, self._settings.intelligence_llm_batch_size)
        llm_sem = asyncio.Semaphore(max(1, self._settings.intelligence_llm_max_concurrency))
        rate_limited_event = asyncio.Event()
        outcome_by_job_id: dict[uuid.UUID, JobExecutionOutcome] = {}

        async def _process_chunk(chunk: list[dict[str, Any]]) -> None:
            async with llm_sem:
                if rate_limited_event.is_set() or (deadline is not None and time.monotonic() >= deadline):
                    for ctx in chunk:
                        await self._requeue_job(
                            ctx["job_id"],
                            ctx["claim_generation"],
                            error="Deferred due to rate limit or batch deadline",
                            delay_seconds=30,
                            research_run_id=ctx["research_run_id"],
                            has_evidence=True,
                        )
                    return

                budget_ok_chunk: list[dict[str, Any]] = []
                async with self._session_factory() as session:
                    async with session.begin():
                        for ctx in chunk:
                            ok, reason = await self._within_cost_budget(session, ctx["company_id"])
                            if not ok:
                                job = await self._owns_job(session, ctx["job_id"], ctx["claim_generation"])
                                if job is not None:
                                    job.execution_stage = "evidence_collected"
                                    job.status = "pending"
                                    job.available_at = utc_now() + timedelta(hours=1)
                                    job.last_error = reason
                                    job.locked_by = None
                                    job.lease_expires_at = None
                                out = JobExecutionOutcome(
                                    job_id=ctx["job_id"],
                                    source_row_id=ctx["source_row_id"],
                                    status="skipped_budget",
                                    error=reason,
                                    research_run_id=ctx["research_run_id"],
                                )
                                outcomes.append(out)
                                outcome_by_job_id[out.job_id] = out
                            else:
                                budget_ok_chunk.append(ctx)

                if not budget_ok_chunk:
                    return

                valid_verdicts: dict[str, tuple[CompanyVerdict, str, str, dict[str, Any]]] = {}
                missing_ctxs: list[dict[str, Any]] = []
                if len(budget_ok_chunk) > 1 and hasattr(self._judge, "evaluate_batch"):
                    try:
                        batch_items = [
                            {
                                "company_id": c["source_row_id"],
                                "company_name": c["company_name"],
                                "website": c["website"],
                                "evidence_package": c["evidence_package"],
                            }
                            for c in budget_ok_chunk
                        ]
                        batch_res = await self._judge.evaluate_batch(
                            batch_items=batch_items,
                            profile_version=budget_ok_chunk[0]["profile_version"],
                        )
                        parsed_map, _ = parse_batch_verdicts_from_raw(
                            batch_res.raw_response,
                            [c["source_row_id"] for c in budget_ok_chunk],
                        )
                        for c in budget_ok_chunk:
                            sid_key = c["source_row_id"]
                            if sid_key in parsed_map:
                                valid_verdicts[sid_key] = (
                                    parsed_map[sid_key],
                                    batch_res.provider_name,
                                    batch_res.provider_model,
                                    batch_res.raw_response,
                                )
                            else:
                                missing_ctxs.append(c)
                    except NoBatchCapacityError:
                        # Only single-item providers (e.g. local 3B backup) are ready; evaluate individually.
                        missing_ctxs = list(budget_ok_chunk)
                    except RateLimitLLMError as exc:
                        rate_limited_event.set()
                        for c in budget_ok_chunk:
                            await self._requeue_job(
                                c["job_id"],
                                c["claim_generation"],
                                error=str(exc),
                                delay_seconds=exc.retry_after_seconds,
                                research_run_id=c["research_run_id"],
                                has_evidence=True,
                            )
                            out = JobExecutionOutcome(
                                job_id=c["job_id"],
                                source_row_id=c["source_row_id"],
                                status="rate_limited",
                                error=str(exc),
                                research_run_id=c["research_run_id"],
                            )
                            outcomes.append(out)
                            outcome_by_job_id[out.job_id] = out
                        return
                    except Exception:
                        missing_ctxs = list(budget_ok_chunk)
                else:
                    missing_ctxs = list(budget_ok_chunk)

                # Retry ONLY missing/invalid companies individually.
                for c in missing_ctxs:
                    if rate_limited_event.is_set():
                        await self._requeue_job(
                            c["job_id"],
                            c["claim_generation"],
                            error="Deferred due to rate limit across all LLM providers",
                            delay_seconds=30,
                            research_run_id=c["research_run_id"],
                            has_evidence=True,
                        )
                        continue
                    try:
                        res = await self._judge.evaluate(
                            company_name=c["company_name"],
                            website=c["website"],
                            evidence_package=c["evidence_package"],
                            profile_version=c["profile_version"],
                        )
                        v = parse_verdict_from_raw(res.raw_response)
                        valid_verdicts[c["source_row_id"]] = (
                            v,
                            res.provider_name,
                            res.provider_model,
                            res.raw_response,
                        )
                    except RateLimitLLMError as exc:
                        rate_limited_event.set()
                        await self._requeue_job(
                            c["job_id"],
                            c["claim_generation"],
                            error=str(exc),
                            delay_seconds=exc.retry_after_seconds,
                            research_run_id=c["research_run_id"],
                            has_evidence=True,
                        )
                        out = JobExecutionOutcome(
                            job_id=c["job_id"],
                            source_row_id=c["source_row_id"],
                            status="rate_limited",
                            error=str(exc),
                            research_run_id=c["research_run_id"],
                        )
                        outcomes.append(out)
                        outcome_by_job_id[out.job_id] = out
                    except Exception as exc:
                        async with self._session_factory() as session:
                            async with session.begin():
                                job = await self._owns_job(session, c["job_id"], c["claim_generation"])
                                if job is not None:
                                    job.status = "failed"
                                    job.last_error = str(exc)[:4000]
                                    job.locked_by = None
                                    job.lease_expires_at = None
                        out = JobExecutionOutcome(
                            job_id=c["job_id"],
                            source_row_id=c["source_row_id"],
                            status="failed",
                            error=str(exc),
                            research_run_id=c["research_run_id"],
                        )
                        outcomes.append(out)
                        outcome_by_job_id[out.job_id] = out

                for c in budget_ok_chunk:
                    if c["source_row_id"] not in valid_verdicts:
                        continue
                    v, prov, model_name, raw_resp = valid_verdicts[c["source_row_id"]]
                    try:
                        dec = compute_backend_verdict(
                            verdict=v,
                            profile=c["profile"],
                            valid_evidence_ids=set(c["ev_ref_to_db"].keys()),
                            browser_verified=c["quality_report"].browser_verified,
                            has_conflicts=c["quality_report"].has_conflicts,
                        )
                    except Exception as exc:
                        async with self._session_factory() as session:
                            async with session.begin():
                                job = await self._owns_job(session, c["job_id"], c["claim_generation"])
                                if job is not None:
                                    job.status = "failed"
                                    job.last_error = f"Verdict validation failed: {exc}"[:4000]
                                    job.locked_by = None
                                    job.lease_expires_at = None
                        out = JobExecutionOutcome(
                            job_id=c["job_id"],
                            source_row_id=c["source_row_id"],
                            status="failed",
                            error=f"Verdict validation failed: {exc}",
                            research_run_id=c["research_run_id"],
                        )
                        outcomes.append(out)
                        outcome_by_job_id[out.job_id] = out
                        continue

                    vid, sid, rvals, skipped_stale = await self._persist_verdict_only(
                        ctx=c,
                        verdict=v,
                        decision=dec,
                        llm_provider=prov,
                        llm_model=model_name,
                        raw_response=raw_resp,
                    )
                    if vid is not None:
                        if not skipped_stale and sid and rvals is not None:
                            sheet_queue.append((c, vid, sid, rvals))
                        out = JobExecutionOutcome(
                            job_id=c["job_id"],
                            source_row_id=c["source_row_id"],
                            status="completed",
                            sheet_writeback_status="skipped" if skipped_stale else "pending",
                            research_run_id=c["research_run_id"],
                            verdict_id=vid,
                        )
                        outcomes.append(out)
                        outcome_by_job_id[out.job_id] = out

        # Overlap scraping and LLM evaluation: dispatch each batch of 5 immediately as companies finish scraping.
        prepare_tasks = [
            asyncio.create_task(
                _prepare_one(jid, gen, browser_pool if use_default_fetcher else None)
            )
            for jid, gen in claimed
        ]
        ready_buffer: list[dict[str, Any]] = []
        llm_tasks: list[asyncio.Task[None]] = []
        for finished in asyncio.as_completed(prepare_tasks):
            ctx = await finished
            if ctx is None:
                continue
            report = ctx["quality_report"]
            if not report.sufficient_evidence:
                v = CompanyVerdict(
                    is_ai_lab=False,
                    fit="insufficient_data",
                    fit_score=0,
                    category="not_ai",
                    confidence=0.1,
                    summary="Insufficient verified public evidence collected across signals.",
                    reasoning=(
                        "No usable evidence passed quality checks. "
                        f"Quality flags: {list(report.quality_flags)}."
                    ),
                    missing_information=[
                        "Accessible official website content",
                        "Independent external signals",
                    ],
                    follow_up_question=f"Can you confirm the active public website for {ctx['company_name']}?",
                    evidence_ids=[],
                )
                dec = FinalVerdictDecision(
                    fit="insufficient_data",
                    fit_score=0,
                    backend_score=0.0,
                    confidence_label="low",
                    confidence_score=0.1,
                    cited_evidence_ids=(),
                )
                vid, sid, rvals, skipped_stale = await self._persist_verdict_only(
                    ctx=ctx,
                    verdict=v,
                    decision=dec,
                    llm_provider="deterministic",
                    llm_model="evidence_gate",
                    raw_response=None,
                )
                if vid is not None:
                    if not skipped_stale and sid and rvals is not None:
                        sheet_queue.append((ctx, vid, sid, rvals))
                    out = JobExecutionOutcome(
                        job_id=ctx["job_id"],
                        source_row_id=ctx["source_row_id"],
                        status="completed",
                        sheet_writeback_status="skipped" if skipped_stale else "pending",
                        research_run_id=ctx["research_run_id"],
                        verdict_id=vid,
                    )
                    outcomes.append(out)
                    outcome_by_job_id[out.job_id] = out
            else:
                ready_buffer.append(ctx)
                if len(ready_buffer) >= batch_size:
                    chunk = ready_buffer[:batch_size]
                    ready_buffer = ready_buffer[batch_size:]
                    llm_tasks.append(asyncio.create_task(_process_chunk(chunk)))

        if ready_buffer:
            llm_tasks.append(asyncio.create_task(_process_chunk(ready_buffer)))

        if llm_tasks:
            await asyncio.gather(*llm_tasks)

        # Bulk Google Sheets Results write-back grouped by spreadsheet_id (with 1 inline retry).
        if sheet_queue and self._sheet_writer is not None:
            by_sheet: dict[str, list[tuple[dict[str, Any], uuid.UUID, list[Any]]]] = {}
            for ctx, vid, sid, rvals in sheet_queue:
                by_sheet.setdefault(sid, []).append((ctx, vid, rvals))
            for sid, group in by_sheet.items():
                sync_status = "synced"
                sync_err: Optional[str] = None
                attempts = 0
                for attempt in range(2):
                    attempts = attempt + 1
                    try:
                        if hasattr(self._sheet_writer, "batch_upsert_verdicts"):
                            await self._sheet_writer.batch_upsert_verdicts(
                                spreadsheet_id=sid,
                                worksheet_name=self._settings.intelligence_writeback_worksheet,
                                entries=[(ctx["source_row_id"], rvals) for ctx, _, rvals in group],
                            )
                        else:
                            for ctx, _, rvals in group:
                                await self._sheet_writer.upsert_verdict(
                                    spreadsheet_id=sid,
                                    worksheet_name=self._settings.intelligence_writeback_worksheet,
                                    source_row_id=ctx["source_row_id"],
                                    row_values=rvals,
                                )
                        await self._sync_source_sheet_entries(
                            sid,
                            [
                                (ctx["source_row_id"], ctx.get("source_worksheet_name"), rvals)
                                for ctx, _, rvals in group
                            ],
                        )
                        sync_status = "synced"
                        sync_err = None
                        break
                    except Exception as exc:
                        sync_status = "failed"
                        sync_err = str(exc)[:4000]
                        if attempt == 0:
                            await asyncio.sleep(1.5)
                final_wb_status = "written" if sync_status == "synced" else "failed"
                async with self._session_factory() as session:
                    async with session.begin():
                        for ctx, vid, _ in group:
                            session.add(
                                SheetSyncLog(
                                    id=uuid.uuid4(),
                                    verdict_id=vid,
                                    source_company_record_id=ctx["source_record_id"],
                                    status=sync_status,
                                    attempt_count=attempts,
                                    last_error=sync_err,
                                    synced_at=utc_now() if sync_status == "synced" else None,
                                    created_at=utc_now(),
                                )
                            )
                            await session.execute(
                                update(IntelligenceJob)
                                .where(IntelligenceJob.id == ctx["job_id"])
                                .values(
                                    sheet_writeback_status=final_wb_status,
                                    sheet_written_at=utc_now() if sync_status == "synced" else None,
                                )
                            )
                synced_job_ids = {ctx["job_id"] for ctx, _, _ in group}
                for idx, existing in enumerate(outcomes):
                    if existing.job_id in synced_job_ids:
                        updated = replace(existing, sheet_writeback_status=final_wb_status)
                        outcomes[idx] = updated
                        outcome_by_job_id[existing.job_id] = updated

        gateway_snapshot = (
            self._judge.snapshot() if hasattr(self._judge, "snapshot") else {}
        )
        logger.info(
            "Optimized batch completed",
            extra={
                "claimed": len(claimed),
                "completed": sum(1 for o in outcomes if o.status == "completed"),
                "failed": sum(1 for o in outcomes if o.status == "failed"),
                "rate_limited": sum(1 for o in outcomes if o.status == "rate_limited"),
                "cache_hits": cache.hits,
                "cache_misses": cache.misses,
                "adaptive_http_limit": adaptive_limiter.current_limit,
                "sheet_synced_count": len(sheet_queue),
                "llm_gateway_snapshot": gateway_snapshot,
            },
        )
        return outcomes

    async def run_batch(
        self,
        max_jobs: Optional[int] = None,
        *,
        max_seconds: Optional[float] = None,
    ) -> list[JobExecutionOutcome]:
        limit = max_jobs or self._settings.intelligence_max_jobs_per_run
        if limit > 1 and hasattr(self._judge, "evaluate_batch"):
            return await self.run_optimized_batch(limit, max_seconds=max_seconds)
        deadline = time.monotonic() + max_seconds if max_seconds is not None else None
        outcomes: list[JobExecutionOutcome] = []
        for _ in range(limit):
            if deadline is not None and time.monotonic() >= deadline:
                break
            outcome = await self.run_once()
            if outcome is None:
                break
            outcomes.append(outcome)
            if outcome.status in {"skipped_budget", "rate_limited"}:
                break
        return outcomes


async def _main(once: bool, max_jobs: Optional[int], max_seconds: float) -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    if not has_any_llm_key(settings):
        logger.warning("No LLM API key configured; skipping intelligence worker execution")
        return
    worker = IntelligenceWorker(get_session_factory(), settings=settings)
    if once:
        await worker.retry_failed_sheet_syncs()
        await worker.run_batch(max_jobs=max_jobs, max_seconds=max_seconds)
        await dispose_engine()
        return

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop_event.set)
    try:
        while not stop_event.is_set():
            await worker.retry_failed_sheet_syncs()
            outcomes = await worker.run_batch(max_jobs=max_jobs, max_seconds=max_seconds)
            if not outcomes:
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=5.0)
                except asyncio.TimeoutError:
                    continue
    finally:
        await dispose_engine()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run the Company Intelligence Agent worker")
    parser.add_argument("--once", action="store_true", help="Drain up to max_jobs within deadline and exit")
    parser.add_argument("--max-jobs", type=int, default=50, help="Maximum jobs per drain run")
    parser.add_argument("--max-seconds", type=float, default=600.0, help="Maximum seconds per drain run")
    args = parser.parse_args()
    asyncio.run(_main(args.once, args.max_jobs, args.max_seconds))
