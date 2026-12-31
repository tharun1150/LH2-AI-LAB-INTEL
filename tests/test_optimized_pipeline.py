import asyncio
import json
import os
import subprocess
import sys
import time
import uuid
from typing import Any
from unittest.mock import MagicMock

import pytest
import pytest_asyncio
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings
from app.database.session import build_async_engine, dispose_engine
from app.enrich.browser import pick_deep_browser_link
from app.enrich.collector_runtime import (
    AdaptiveConcurrencyController,
    CachedHttpPage,
    DomainCache,
    PerDomainLimiter,
    canonicalize_cache_url,
)
from app.integrations.google_sheets.snapshot_reader import RawSnapshot, parse_sheet_values
from app.integrations.google_sheets.writer import GoogleSheetsVerdictWriter, RESULTS_HEADERS
from app.judge import (
    LLMCallResult,
    RateLimitLLMError,
    parse_batch_verdicts_from_raw,
)
from app.llm_gateway import ProviderQuotaState, QuotaAwareLLMGateway
from app.models import (
    DataSource,
    IntelligenceJob,
    PipelineBatch,
    SheetSyncLog,
    Verdict,
)
from app.modules.ingestion.repositories.run_repository import RunRepository
from app.modules.ingestion.workers.outbox_worker import OutboxWorker
from app.modules.ingestion.workers.reconciliation_worker import ReconciliationWorker
from app.pipeline import IntelligenceWorker, build_default_llm_gateway

TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL")


@pytest.mark.asyncio
async def test_domain_cache_per_domain_limiter_and_adaptive_controller() -> None:
    assert canonicalize_cache_url("HTTPS://Example.COM/About/") == "https://example.com/About"

    cache = DomainCache(ttl_seconds=60.0)
    assert cache.get("https://example.com/") is None
    cache.set(
        "https://example.com/",
        CachedHttpPage(
            final_url="https://example.com",
            canonical_url="https://example.com",
            page_title="Example",
            text_excerpt="AI platform",
            source_type="official_website",
            cached_at=time.monotonic(),
        ),
    )
    hit = cache.get("https://example.com")
    assert hit is not None and hit.page_title == "Example"
    assert cache.hits == 1 and cache.misses == 1

    limiter = PerDomainLimiter(max_per_domain=2)
    async with limiter.slot("https://example.com/a"):
        pass

    adaptive = AdaptiveConcurrencyController(min_limit=2, initial_limit=4, max_limit=6)
    for _ in range(5):
        await adaptive.record_success()
    assert adaptive.current_limit == 5
    await adaptive.record_throttle()
    assert adaptive.current_limit == 2


def test_pick_deep_browser_link_prefers_same_domain_product_pages() -> None:
    hrefs = [
        "#section",
        "mailto:hi@example.ai",
        "https://external.com/products",
        "/about",
        "/products/platform",
    ]
    assert pick_deep_browser_link("https://example.ai", hrefs) == "https://example.ai/products/platform"
    assert pick_deep_browser_link("https://example.ai", ["/"]) is None


def test_parse_batch_verdicts_isolates_missing_and_duplicate_companies() -> None:
    def _v(cid: str) -> dict[str, Any]:
        return {
            "company_id": cid,
            "is_ai_lab": True,
            "category": "applied_ai",
            "confidence": 0.85,
            "summary": f"{cid} summary",
            "reasoning": f"{cid} reasoning",
            "criterion_assessments": [
                {"criterion": "core_ai_product", "assessment": "supported", "score": 90, "evidence_ids": ["EV-001"]},
                {"criterion": "b2b_enterprise_readiness", "assessment": "supported", "score": 80, "evidence_ids": ["EV-001"]},
                {"criterion": "technical_depth", "assessment": "supported", "score": 75, "evidence_ids": ["EV-001"]},
                {"criterion": "market_traction", "assessment": "supported", "score": 70, "evidence_ids": ["EV-001"]},
            ],
            "follow_up_question": "Pricing?",
            "evidence_ids": ["EV-001"],
        }

    raw = {
        "candidates": [
            {
                "content": {
                    "parts": [
                        {
                            "text": json.dumps(
                                {
                                    "results": [
                                        _v("CMP-001"),
                                        _v("CMP-002"),
                                        _v("CMP-002"),  # duplicate must be flagged missing!
                                        {"company_id": "CMP-003", "confidence": "invalid"},
                                    ]
                                }
                            )
                        }
                    ]
                }
            }
        ]
    }
    valid, missing = parse_batch_verdicts_from_raw(raw, ["CMP-001", "CMP-002", "CMP-003", "CMP-004"])
    assert list(valid.keys()) == ["CMP-001"]
    assert missing == ["CMP-002", "CMP-003", "CMP-004"]


@pytest.mark.asyncio
async def test_quota_aware_llm_gateway_fails_over_on_rate_limit() -> None:
    class _RateLimitedPrimary:
        provider_name = "gemini"
        provider_model = "primary"

        async def evaluate(self, **kwargs):
            raise RateLimitLLMError("HTTP 429", retry_after_seconds=60)

        async def evaluate_batch(self, **kwargs):
            raise RateLimitLLMError("HTTP 429", retry_after_seconds=60)

    class _HealthyFallback:
        provider_name = "groq"
        provider_model = "fallback"

        async def evaluate(self, **kwargs):
            return LLMCallResult(
                provider_name="groq",
                provider_model="fallback",
                provider_request_id="fb-1",
                raw_response={"candidates": [{"content": {"parts": [{"text": "{}"}]}}]},
            )

        async def evaluate_batch(self, **kwargs):
            return await self.evaluate(**kwargs)

    gateway = QuotaAwareLLMGateway(
        [
            (_RateLimitedPrimary(), ProviderQuotaState("gemini", "primary", rpm_limit=10, tpm_limit=100000, daily_limit=100)),
            (_HealthyFallback(), ProviderQuotaState("groq", "fallback", rpm_limit=10, tpm_limit=100000, daily_limit=100)),
        ],
        max_quota_wait_seconds=0.1,
    )
    res = await gateway.evaluate(
        company_name="Acme", website="https://acme.ai", evidence_package={}, profile_version=1
    )
    assert res.provider_name == "groq"
    snap = gateway.snapshot()
    assert snap["gemini:primary"]["cooldown_remaining_s"] > 0
    assert snap["groq:fallback"]["daily_requests"] == 1


@pytest.mark.asyncio
async def test_batch_upsert_verdicts_uses_single_batch_update_and_append() -> None:
    values_api = MagicMock()
    values_api.get.side_effect = [
        MagicMock(execute=lambda: {"values": [RESULTS_HEADERS]}),
        MagicMock(execute=lambda: {"values": [["Company ID"], ["CMP-001"]]}),
    ]
    batch_update_mock = MagicMock(execute=lambda: {})
    append_mock = MagicMock(execute=lambda: {})
    values_api.batchUpdate.return_value = batch_update_mock
    values_api.append.return_value = append_mock

    sheets_svc = MagicMock()
    sheets_svc.spreadsheets.return_value.get.return_value.execute.return_value = {
        "sheets": [{"properties": {"title": "Results"}}]
    }
    sheets_svc.spreadsheets.return_value.values.return_value = values_api

    factory = MagicMock()
    factory.build_sheets_writer_service.return_value = sheets_svc

    writer = GoogleSheetsVerdictWriter(client_factory=factory, max_retries=0)
    count = await writer.batch_upsert_verdicts(
        spreadsheet_id="sheet-1",
        worksheet_name="Results",
        entries=[
            ("CMP-001", ["CMP-001"] + ["x"] * (len(RESULTS_HEADERS) - 1)),
            ("CMP-002", ["CMP-002"] + ["y"] * (len(RESULTS_HEADERS) - 1)),
        ],
    )
    assert count == 2
    values_api.batchUpdate.assert_called_once()
    values_api.append.assert_called_once()


@pytest.fixture(scope="module")
def _opt_migrated_schema() -> None:
    if not TEST_DATABASE_URL:
        pytest.skip("TEST_DATABASE_URL not set")
    env = {**os.environ, "DATABASE_URL": TEST_DATABASE_URL}
    subprocess.run([sys.executable, "-m", "alembic", "upgrade", "head"], check=True, env=env, capture_output=True)


@pytest_asyncio.fixture(scope="function")
async def opt_db_factory(_opt_migrated_schema):
    engine = build_async_engine(TEST_DATABASE_URL or "", pool_size=4, max_overflow=4)
    factory = async_sessionmaker(bind=engine, class_=AsyncSession, expire_on_commit=False)
    try:
        yield factory
    finally:
        async with factory() as session:
            async with session.begin():
                await session.execute(
                    text(
                        "TRUNCATE TABLE "
                        "stage_runs, batches, "
                        "sheet_sync_logs, verdict_evidence, verdicts, evidence_records, signal_tasks, research_runs, "
                        "target_profile_versions, target_profiles, "
                        "ingestion_anomalies, intelligence_jobs, outbox_events, company_change_history, "
                        "sync_run_items, source_company_records, companies, "
                        "staged_company_records, ingestion_snapshots, ingestion_runs, "
                        "reconciliation_requests, notification_events, source_checkpoints, "
                        "source_channels, data_sources CASCADE"
                    )
                )
        await engine.dispose()
        await dispose_engine()


@pytest.mark.asyncio
@pytest.mark.skipif(not TEST_DATABASE_URL, reason="TEST_DATABASE_URL not set")
async def test_optimized_batch_retries_only_missing_company_and_bulk_syncs_sheet(opt_db_factory) -> None:
    settings = Settings(
        _env_file=None,
        database_url=TEST_DATABASE_URL,
        ingestion_debounce_seconds=0,
        intelligence_llm_batch_size=5,
    )
    async with opt_db_factory() as session:
        async with session.begin():
            src = DataSource(
                name="LH2 Sheet",
                provider="google_sheets",
                spreadsheet_id="sheet-opt-1",
                worksheet_name="Sheet1",
                range_config={"range": "A:E"},
                status="active",
            )
            session.add(src)
            await session.flush()
            await RunRepository().enqueue_request(
                session, source_id=src.id, trigger_type="manual", debounce_seconds=0
            )

    class _SnapReader:
        async def read_snapshot(self, **kwargs) -> RawSnapshot:
            from app.database.base import utc_now

            now = utc_now()
            return parse_sheet_values(
                spreadsheet_id=kwargs["spreadsheet_id"],
                worksheet_name=kwargs["worksheet_name"],
                values=[
                    ["Company ID", "Company", "Website"],
                    ["CMP-001", "Alpha AI", "https://alpha.ai"],
                    ["CMP-002", "Beta AI", "https://beta.ai"],
                    ["CMP-003", "Gamma AI", "https://gamma.ai"],
                ],
                source_revision="1|t1|",
                started_read_at=now,
                completed_read_at=now,
                consistency_status="verified",
            )

    await ReconciliationWorker(opt_db_factory, worker_id="w-opt", snapshot_reader=_SnapReader(), settings=settings).drain()
    assert await OutboxWorker(opt_db_factory, worker_id="ob-opt", settings=settings).drain() == 3

    def _verdict_json(cid: str | None = None) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "is_ai_lab": True,
            "category": "applied_ai",
            "confidence": 0.9,
            "summary": "Strong AI company",
            "reasoning": "Good fit for requirements with verified browser and site signals.",
            "criterion_assessments": [
                {"criterion": "core_ai_product", "assessment": "supported", "score": 90, "evidence_ids": ["EV-001"]},
                {"criterion": "b2b_enterprise_readiness", "assessment": "supported", "score": 85, "evidence_ids": ["EV-001"]},
                {"criterion": "technical_depth", "assessment": "supported", "score": 80, "evidence_ids": ["EV-001"]},
                {"criterion": "market_traction", "assessment": "supported", "score": 75, "evidence_ids": ["EV-001"]},
            ],
            "follow_up_question": "Enterprise SLA?",
            "evidence_ids": ["EV-001"],
        }
        if cid is not None:
            payload["company_id"] = cid
        return payload

    class _PartialBatchJudge:
        provider_name = "gemini"
        provider_model = "fake-batch"
        batch_calls = 0
        single_calls = 0

        async def evaluate_batch(self, *, batch_items, profile_version):
            self.batch_calls += 1
            # Omit CMP-003 intentionally so only CMP-003 retries individually.
            rows = [_verdict_json("CMP-001"), _verdict_json("CMP-002")]
            return LLMCallResult(
                provider_name="gemini",
                provider_model="fake-batch",
                provider_request_id="b-1",
                raw_response={"candidates": [{"content": {"parts": [{"text": json.dumps({"results": rows})}]}}]},
            )

        async def evaluate(self, *, company_name, website, evidence_package, profile_version):
            self.single_calls += 1
            return LLMCallResult(
                provider_name="gemini",
                provider_model="fake-single",
                provider_request_id="s-1",
                raw_response={"candidates": [{"content": {"parts": [{"text": json.dumps(_verdict_json())}]}}]},
            )

    class _BulkWriter:
        def __init__(self) -> None:
            self.batch_calls = 0
            self.written_ids: list[str] = []

        async def upsert_verdict(self, **kwargs) -> None:
            raise AssertionError("Should use batch_upsert_verdicts")

        async def batch_upsert_verdicts(self, *, spreadsheet_id, worksheet_name, entries) -> int:
            self.batch_calls += 1
            self.written_ids.extend([sid for sid, _ in entries])
            return len(entries)

    async def _signals(name: str, url: str) -> dict[str, Any]:
        return {
            "http": {
                "status": "completed",
                "pages": [
                    {
                        "final_url": url,
                        "canonical_url": url,
                        "page_title": name,
                        "text_excerpt": f"{name} builds core artificial intelligence enterprise APIs and research.",
                        "source_type": "official_website",
                        "collection_method": "httpx",
                    }
                ],
            },
            "browser": {
                "status": "completed",
                "collection_method": "playwright",
                "depth": "lightweight",
                "final_url": url,
                "title": name,
                "text_excerpt": f"{name} rendered enterprise AI platform.",
            },
            "news": [],
            "news_meta": {"status": "completed", "error": None},
        }

    judge = _PartialBatchJudge()
    writer = _BulkWriter()
    outcomes = await IntelligenceWorker(
        opt_db_factory,
        worker_id="intel-opt",
        settings=settings,
        judge=judge,
        evidence_fetcher=_signals,
        sheet_writer=writer,
    ).run_batch(max_jobs=10)

    assert len(outcomes) == 3
    assert all(o.status == "completed" for o in outcomes)
    assert judge.batch_calls == 1
    assert judge.single_calls == 1  # ONLY CMP-003 retried!
    assert writer.batch_calls == 1  # Single bulk Sheet write!
    assert sorted(writer.written_ids) == ["CMP-001", "CMP-002", "CMP-003"]

    async with opt_db_factory() as session:
        from app.models.company_intelligence import PipelineBatch, StageRun

        assert (await session.execute(select(func.count(Verdict.id)))).scalar_one() == 3
        assert (await session.execute(select(func.count(SheetSyncLog.id)).where(SheetSyncLog.status == "synced"))).scalar_one() == 3
        assert (await session.execute(select(func.count(IntelligenceJob.id)).where(IntelligenceJob.status == "completed"))).scalar_one() == 3
        batches = (await session.execute(select(PipelineBatch))).scalars().all()
        assert len(batches) == 1
        assert batches[0].status == "completed"
        assert batches[0].total_companies == 3
        assert batches[0].completed_companies == 3
        assert float(batches[0].duration_seconds or 0.0) >= 0.0
        stages = (await session.execute(select(StageRun.stage_name))).scalars().all()
        assert set(stages) >= {"enrichment", "browser", "evaluation", "sheet_sync"}


def test_smart_evidence_trimming_prioritizes_verified_independent_items() -> None:
    from app.judge import select_evidence_within_budget

    pkg = {
        "browser_verified": True,
        "evidence": [
            {"evidence_id": "EV-001", "verification_status": "weak", "is_independent": False, "criterion_tags": [], "claim": "w" * 400},
            {"evidence_id": "EV-002", "verification_status": "verified", "is_independent": False, "criterion_tags": ["a"], "claim": "official claim"},
            {"evidence_id": "EV-003", "verification_status": "verified", "is_independent": True, "criterion_tags": ["a", "b"], "claim": "independent verified claim"},
        ],
    }
    trimmed = select_evidence_within_budget(pkg, max_chars=450)
    ids = [i["evidence_id"] for i in trimmed["evidence"]]
    assert "EV-003" in ids
    assert "EV-001" not in ids


@pytest.mark.asyncio
async def test_five_distinct_providers_gateway_and_round_robin() -> None:
    from app.pipeline import build_default_llm_gateway, has_any_llm_key

    s = Settings(
        _env_file=None,
        gemini_api_key="g-key",
        groq_api_key="q-key",
        cerebras_api_key="c-key",
        openrouter_api_key="o-key",
        fallback_llm_api_key="f-key",
        fallback_llm_base_url="https://api.example.com/v1",
        fallback_llm_model="custom-model",
    )
    assert has_any_llm_key(s) is True
    gw = build_default_llm_gateway(s)
    assert gw.provider_count == 5
    keys = list(gw.snapshot().keys())
    assert any(k.startswith("gemini:") for k in keys)
    assert any(k.startswith("groq:") for k in keys)
    assert any(k.startswith("cerebras:") for k in keys)
    assert any(k.startswith("openrouter:") for k in keys)
    assert any(k.startswith("fallback:") for k in keys)


@pytest.mark.asyncio
async def test_local_ollama_provider_optional_and_connect_error_fails_over(monkeypatch) -> None:
    import httpx
    from app.judge import OpenAICompatibleJudge
    from app.pipeline import build_default_llm_gateway, has_any_llm_key

    # Disabled by default so Render/CI never hit localhost
    disabled = Settings(_env_file=None, gemini_api_key=None)
    assert has_any_llm_key(disabled) is False

    # Enabled works even without any cloud API key
    local_only = Settings(_env_file=None, gemini_api_key=None, local_llm_enabled=True)
    assert has_any_llm_key(local_only) is True
    gw = build_default_llm_gateway(local_only)
    assert gw.provider_count == 1
    assert list(gw.snapshot().keys()) == ["ollama:qwen2.5:3b"]

    # Unreachable local server triggers clean cooldown failover instead of crashing the batch
    async def _fail_connect(self, *args, **kwargs):
        raise httpx.ConnectError("Connection refused")

    monkeypatch.setattr(httpx.AsyncClient, "post", _fail_connect)
    local_adapter = OpenAICompatibleJudge(
        provider_name="ollama",
        api_key=None,
        base_url="http://localhost:11434/v1",
        model="qwen2.5:3b",
    )

    class _CloudFallback:
        provider_name = "gemini"
        provider_model = "gemini-3.1-flash-lite"

        async def evaluate(self, **kwargs):
            return LLMCallResult(
                provider_name="gemini",
                provider_model="gemini-3.1-flash-lite",
                provider_request_id="cloud-1",
                raw_response={"candidates": [{"content": {"parts": [{"text": "{}"}]}}]},
            )

        async def evaluate_batch(self, **kwargs):
            return await self.evaluate(**kwargs)

    failover_gw = QuotaAwareLLMGateway(
        [
            (local_adapter, ProviderQuotaState("ollama", "qwen2.5:3b", rpm_limit=30, tpm_limit=100000, daily_limit=5000)),
            (_CloudFallback(), ProviderQuotaState("gemini", "gemini-3.1-flash-lite", rpm_limit=10, tpm_limit=200000, daily_limit=100)),
        ],
        max_quota_wait_seconds=0.1,
    )
    res = await failover_gw.evaluate(
        company_name="Acme", website="https://acme.ai", evidence_package={}, profile_version=1
    )
    assert res.provider_name == "gemini"
    assert failover_gw.snapshot()["ollama:qwen2.5:3b"]["cooldown_remaining_s"] > 0


@pytest.mark.asyncio
async def test_tiered_gateway_cloud_first_timeout_failover_and_batch_split() -> None:
    from app.judge import AmbiguousLLMTimeoutError, PermanentLLMError
    from app.llm_gateway import NoBatchCapacityError

    calls: list[str] = []

    class _MockJudge:
        def __init__(self, name: str, model: str, err: Exception | None = None) -> None:
            self.provider_name = name
            self.provider_model = model
            self._err = err

        async def evaluate(self, **kwargs):
            calls.append(f"{self.provider_name}:single")
            if self._err is not None:
                raise self._err
            return LLMCallResult(
                provider_name=self.provider_name,
                provider_model=self.provider_model,
                provider_request_id="ok-1",
                raw_response={"candidates": [{"content": {"parts": [{"text": "{}"}]}}]},
            )

        async def evaluate_batch(self, **kwargs):
            calls.append(f"{self.provider_name}:batch")
            if self._err is not None:
                raise self._err
            return LLMCallResult(
                provider_name=self.provider_name,
                provider_model=self.provider_model,
                provider_request_id="ok-b",
                raw_response={"candidates": [{"content": {"parts": [{"text": "{}"}]}}]},
            )

    # 1. Cloud tier 1 round-robins and never touches local tier 2 while healthy.
    cloud1 = _MockJudge("gemini", "g1")
    cloud2 = _MockJudge("groq", "q1")
    local1 = _MockJudge("ollama", "qwen2.5:3b")
    gw = QuotaAwareLLMGateway(
        [
            (cloud1, ProviderQuotaState("gemini", "g1", 10, 100000, 100, tier=1, max_batch_size=5)),
            (cloud2, ProviderQuotaState("groq", "q1", 10, 100000, 1000, tier=1, max_batch_size=5)),
            (local1, ProviderQuotaState("ollama", "qwen2.5:3b", 30, 100000, 5000, tier=2, max_batch_size=1)),
        ],
        max_quota_wait_seconds=0.1,
    )
    assert gw.total_daily_capacity() == 6100
    gw.seed_daily_counts({("gemini", "g1"): 7})
    assert gw.snapshot()["gemini:g1"]["daily_requests"] == 7

    for _ in range(3):
        await gw.evaluate_batch(batch_items=[{"company_id": "1"}, {"company_id": "2"}], profile_version=1)
    assert calls == ["gemini:batch", "groq:batch", "gemini:batch"]
    assert gw.snapshot()["gemini:g1"]["success_count"] == 2
    assert gw.snapshot()["ollama:qwen2.5:3b"]["success_count"] == 0

    # 2. Timeout and PermanentLLMError fail over to the next healthy provider.
    calls.clear()
    timeout_gw = QuotaAwareLLMGateway(
        [
            (_MockJudge("gemini", "g1", AmbiguousLLMTimeoutError("slow")), ProviderQuotaState("gemini", "g1", 10, 100000, 100, tier=1)),
            (_MockJudge("groq", "q1", PermanentLLMError("bad json mode")), ProviderQuotaState("groq", "q1", 10, 100000, 100, tier=1)),
            (_MockJudge("openrouter", "o1"), ProviderQuotaState("openrouter", "o1", 10, 100000, 100, tier=1)),
        ],
        max_quota_wait_seconds=0.1,
    )
    res = await timeout_gw.evaluate(company_name="A", website="https://a.ai", evidence_package={}, profile_version=1)
    assert res.provider_name == "openrouter"
    assert timeout_gw.snapshot()["gemini:g1"]["failure_count"] == 1
    assert timeout_gw.snapshot()["groq:q1"]["failure_count"] == 1

    # 3. Single-provider gateway still raises PermanentLLMError cleanly.
    solo_gw = QuotaAwareLLMGateway(
        [(_MockJudge("gemini", "g1", PermanentLLMError("bad key")), ProviderQuotaState("gemini", "g1", 10, 100000, 100))],
        max_quota_wait_seconds=0.1,
    )
    with pytest.raises(PermanentLLMError):
        await solo_gw.evaluate(company_name="A", website="https://a.ai", evidence_package={}, profile_version=1)

    # 4. When cloud is rate-limited and only local max_batch_size=1 is ready, raise NoBatchCapacityError
    #    so worker splits into single-item evaluate() calls handled by Ollama.
    split_gw = QuotaAwareLLMGateway(
        [
            (_MockJudge("gemini", "g1", RateLimitLLMError("429", retry_after_seconds=60)), ProviderQuotaState("gemini", "g1", 10, 100000, 100, tier=1, max_batch_size=5)),
            (_MockJudge("ollama", "qwen2.5:3b"), ProviderQuotaState("ollama", "qwen2.5:3b", 30, 100000, 5000, tier=2, max_batch_size=1)),
        ],
        max_quota_wait_seconds=0.1,
    )
    with pytest.raises(NoBatchCapacityError):
        await split_gw.evaluate_batch(batch_items=[{"company_id": "1"}, {"company_id": "2"}], profile_version=1)
    single_res = await split_gw.evaluate(company_name="A", website="https://a.ai", evidence_package={}, profile_version=1)
    assert single_res.provider_name == "ollama"


def test_dynamic_news_queries_and_local_tier_assignment() -> None:
    from app.enrich.news import build_news_queries
    from app.pipeline import build_default_llm_gateway

    assert build_news_queries("Acme Corp", ("enterprise", "fintech", "cloud")) == [
        '"Acme Corp" (enterprise OR fintech)',
        '"Acme Corp"',
    ]
    assert build_news_queries("Acme Corp", ()) == ['"Acme Corp"']

    s = Settings(
        _env_file=None,
        gemini_api_key="g-key",
        groq_api_key="q-key",
        local_llm_enabled=True,
    )
    snap = build_default_llm_gateway(s).snapshot()
    assert snap["gemini:gemini-3.1-flash-lite"]["tier"] == 1
    assert snap["gemini:gemini-3.1-flash-lite"]["max_batch_size"] == 5
    assert snap["groq:openai/gpt-oss-120b"]["tier"] == 1
    assert snap["ollama:qwen2.5:3b"]["tier"] == 2
    assert snap["ollama:qwen2.5:3b"]["max_batch_size"] == 1


def test_verdict_clamps_long_lists_and_matches_criterion_display_names() -> None:
    from app.core.target_profile import DEFAULT_TARGET_PROFILE
    from app.judge import CompanyVerdict, compute_backend_verdict

    verdict = CompanyVerdict.model_validate(
        {
            "is_ai_lab": False,
            "category": "applied_ai",
            "confidence": 0.85,
            "summary": "Mature B2B applied AI platform.",
            "reasoning": "Strong enterprise traction and AI product integration.",
            "criterion_assessments": [
                {"criterion": "Core AI Product or Research", "assessment": "supported", "score": 75, "evidence_ids": ["EV-001"]},
                {"criterion": "B2B & Enterprise Readiness", "assessment": "supported", "score": 90, "evidence_ids": ["EV-001"]},
                {"criterion": "Technical Depth & Research Signals", "assessment": "partially_supported", "score": 50, "evidence_ids": ["EV-001"]},
                {"criterion": "Independent Market & News Signals", "assessment": "supported", "score": 85, "evidence_ids": ["EV-001"]},
            ],
            "follow_up_question": "What AI deployment metrics exist?",
            "key_signals": [f"Signal {i}" for i in range(12)],
            "risks": [f"Risk {i}" for i in range(10)],
            "missing_information": [f"Missing {i}" for i in range(15)],
            "evidence_ids": ["EV-001"],
        }
    )
    assert len(verdict.key_signals) == 8
    assert len(verdict.risks) == 8
    assert len(verdict.missing_information) == 12

    dec = compute_backend_verdict(
        verdict=verdict,
        profile=DEFAULT_TARGET_PROFILE,
        valid_evidence_ids={"EV-001"},
        browser_verified=True,
        has_conflicts=False,
    )
    assert dec.backend_score == 75.75
    assert dec.fit_score == 76
    assert dec.fit == "fit"


@pytest.mark.asyncio
async def test_in_row_source_sheet_writeback_and_loop_protection() -> None:
    from datetime import datetime, timezone
    from app.integrations.google_sheets.writer import IN_ROW_OUTPUT_HEADERS

    # 1. Writing IN_ROW_OUTPUT_HEADERS onto Sheet1 must NEVER change schema_hash or content_hash.
    now = datetime.now(timezone.utc)
    base_values = [
        [],
        [],
        [],
        ["company_name", "website_url", "linkedin_url", "Company ID"],
        ["Sarvam AI", "https://www.sarvam.ai", "https://linkedin.com/company/sarvam-ai", "CMP-001"],
    ]
    with_outputs = [
        [],
        [],
        [],
        ["company_name", "website_url", "linkedin_url", "Company ID", ""] + IN_ROW_OUTPUT_HEADERS,
        ["Sarvam AI", "https://www.sarvam.ai", "https://linkedin.com/company/sarvam-ai", "CMP-001", ""]
        + ["x"] * len(IN_ROW_OUTPUT_HEADERS),
    ]
    snap_before = parse_sheet_values(
        spreadsheet_id="s1",
        worksheet_name="Sheet1",
        values=base_values,
        source_revision="1",
        started_read_at=now,
        completed_read_at=now,
    )
    snap_after = parse_sheet_values(
        spreadsheet_id="s1",
        worksheet_name="Sheet1",
        values=with_outputs,
        source_revision="2",
        started_read_at=now,
        completed_read_at=now,
    )
    assert snap_before.headers == snap_after.headers == ("company_name", "website", "notes", "source_row_id")
    assert snap_before.schema_hash == snap_after.schema_hash
    assert snap_before.content_hash == snap_after.content_hash

    # 2. batch_upsert_source_verdicts locates Company ID in Col D (Row 4) and updates exact F..Q cells.
    values_api = MagicMock()
    values_api.get.return_value = MagicMock(execute=lambda: {"values": base_values})
    batch_update_mock = MagicMock(execute=lambda: {})
    values_api.batchUpdate.return_value = batch_update_mock

    sheets_svc = MagicMock()
    sheets_svc.spreadsheets.return_value.values.return_value = values_api
    factory = MagicMock()
    factory.build_sheets_writer_service.return_value = sheets_svc

    writer = GoogleSheetsVerdictWriter(client_factory=factory, max_retries=0)
    matched = await writer.batch_upsert_source_verdicts(
        spreadsheet_id="s1",
        worksheet_name="Sheet1",
        entries=[
            ("CMP-001", ["CMP-001", "Sarvam AI", "https://www.sarvam.ai"] + ["x"] * len(IN_ROW_OUTPUT_HEADERS)),
            ("UNKNOWN-ID", ["UNKNOWN-ID", "Ghost", "https://ghost.ai"] + ["y"] * len(IN_ROW_OUTPUT_HEADERS)),
        ],
    )
    assert matched == 1
    body = values_api.batchUpdate.call_args.kwargs["body"]
    ranges = [d["range"] for d in body["data"]]
    assert ranges == ["'Sheet1'!F4:X4", "'Sheet1'!F5:X5"]


@pytest.mark.asyncio
async def test_ewma_latency_routing_prefers_fast_providers_and_keeps_slow_as_backup() -> None:
    class _TimedJudge:
        def __init__(self, name: str, model: str, err: Exception | None = None) -> None:
            self.provider_name = name
            self.provider_model = model
            self._err = err

        async def evaluate(self, **kwargs):
            if self._err:
                raise self._err
            return LLMCallResult(
                provider_name=self.provider_name,
                provider_model=self.provider_model,
                provider_request_id="t1",
                raw_response={"candidates": [{"content": {"parts": [{"text": "{}"}]}}]},
            )

    fast_state = ProviderQuotaState("gemini", "g1", 20, 200000, 100, tier=1)
    fast_state.record_success(4800.0)
    slow_state = ProviderQuotaState("openrouter", "slow-model", 20, 100000, 200, tier=1)
    slow_state.record_success(150000.0)

    gw = QuotaAwareLLMGateway(
        [
            (_TimedJudge("openrouter", "slow-model"), slow_state),
            (_TimedJudge("gemini", "g1"), fast_state),
        ],
        max_quota_wait_seconds=0.1,
    )
    providers_used = [
        (
            await gw.evaluate(
                company_name="Acme", website="https://acme.ai", evidence_package={}, profile_version=1
            )
        ).provider_name
        for _ in range(3)
    ]
    assert providers_used == ["gemini", "gemini", "gemini"]

    # When fast lane hits rate limit, slow provider seamlessly handles fallback.
    fallback_gw = QuotaAwareLLMGateway(
        [
            (_TimedJudge("gemini", "g1", RateLimitLLMError("429", retry_after_seconds=60)), fast_state),
            (_TimedJudge("openrouter", "slow-model"), slow_state),
        ],
        max_quota_wait_seconds=0.1,
    )
    res = await fallback_gw.evaluate(
        company_name="Acme", website="https://acme.ai", evidence_package={}, profile_version=1
    )
    assert res.provider_name == "openrouter"


def test_sanitize_pg_json_strips_nul_bytes_and_lone_surrogates() -> None:
    from app.database.base import sanitize_pg_json, sanitize_pg_text

    assert sanitize_pg_text("hello\x00world\ud800!") == "helloworld!"
    dirty = {"http": {"pages": [{"text": "Databricks\x00 saw 30\u201340%"}]}}
    cleaned = sanitize_pg_json(dirty)
    assert "\x00" not in str(cleaned)
    assert "Databricks saw 30\u201340%" == cleaned["http"]["pages"][0]["text"]


def test_ist_timestamps_criteria_breakdown_and_blocked_browser_statuses() -> None:
    from datetime import datetime, timezone
    from app.core.target_profile import DEFAULT_TARGET_PROFILE
    from app.enrich.browser import _detect_blocked_reason
    from app.integrations.google_sheets.writer import (
        EVIDENCE_HEADERS,
        PIPELINE_RUNS_HEADERS,
        build_evidence_sheet_row,
        build_pipeline_run_sheet_row,
        format_sheet_timestamp,
    )
    from app.judge import (
        CompanyVerdict,
        derive_browser_verification_status,
        derive_evidence_status,
        extract_criteria_lists,
    )

    utc_dt = datetime(2026, 12, 31, 13, 12, 17, tzinfo=timezone.utc)
    assert format_sheet_timestamp(utc_dt, "Asia/Kolkata") == "2026-12-31T18:42:17+05:30"

    assert _detect_blocked_reason(403, "Forbidden", "") == "Blocked HTTP 403 by target site"
    assert _detect_blocked_reason(200, "Just a moment...", "Verify you are human") is not None
    assert _detect_blocked_reason(200, "Sarvam AI", "Enterprise AI platform") is None

    assert derive_browser_verification_status("completed", True) == "verified"
    assert derive_browser_verification_status("blocked", False) == "blocked"
    assert derive_browser_verification_status("failed", False) == "failed"
    assert derive_browser_verification_status(None, False) == "not_attempted"

    assert derive_evidence_status(sufficient_evidence=True, browser_verified=True, independent_origin_count=2) == "complete"
    assert derive_evidence_status(sufficient_evidence=True, browser_verified=False, independent_origin_count=1) == "partial"
    assert derive_evidence_status(sufficient_evidence=False, browser_verified=False, independent_origin_count=0) == "insufficient"

    v = CompanyVerdict.model_validate(
        {
            "is_ai_lab": True,
            "category": "applied_ai",
            "confidence": 0.9,
            "summary": "Matches core AI & B2B.",
            "criterion_assessments": [
                {"criterion": "core_ai_product", "assessment": "supported", "score": 90},
                {"criterion": "b2b_enterprise_readiness", "assessment": "partially_supported", "score": 65},
                {"criterion": "technical_depth", "assessment": "unknown", "score": 0},
                {"criterion": "market_traction", "assessment": "unsupported", "score": 10},
            ],
            "follow_up_question": "Tech architecture?",
        }
    )
    matching, missing = extract_criteria_lists(v, DEFAULT_TARGET_PROFILE)
    assert matching == ["Core AI Product or Research", "B2B & Enterprise Readiness"]
    assert missing == ["Technical Depth & Research Signals", "Independent Market & News Signals"]

    ev_row = build_evidence_sheet_row(
        evidence_id="EV-001",
        source_row_id="CMP-001",
        company_name="Sarvam AI",
        signal_type="ai_product",
        source_url="https://www.sarvam.ai",
        collection_method="playwright",
        evidence_summary="Rendered product overview",
        verification_status="verified",
        collected_at_iso="2026-12-31T18:42:17+05:30",
        content_hash="abc123def456",
    )
    assert len(ev_row) == len(EVIDENCE_HEADERS)

    run_row = build_pipeline_run_sheet_row(
        batch_number="BATCH-20261231-001",
        run_id="RUN-001",
        source_row_id="CMP-001",
        trigger_type="on_demand",
        ingestion_status="completed",
        http_status="completed",
        browser_status="completed",
        evaluation_status="completed",
        sheet_sync_status="completed",
        overall_status="completed",
        started_at_iso="2026-12-31T18:40:00+05:30",
        completed_at_iso="2026-12-31T18:40:35+05:30",
        duration_seconds=35.0,
    )
    assert len(run_row) == len(PIPELINE_RUNS_HEADERS)


@pytest.mark.asyncio
async def test_evidence_and_pipeline_runs_tabs_upsert_and_append() -> None:
    values_api = MagicMock()
    values_api.get.side_effect = [
        MagicMock(execute=lambda: {"values": []}),  # Evidence header check
        MagicMock(execute=lambda: {"values": [["Evidence ID", "Company ID"], ["EV-001", "CMP-001"]]}),
        MagicMock(execute=lambda: {"values": []}),  # Pipeline Runs header check
    ]
    batch_update_mock = MagicMock(execute=lambda: {})
    append_mock = MagicMock(execute=lambda: {})
    update_mock = MagicMock(execute=lambda: {})
    values_api.batchUpdate.return_value = batch_update_mock
    values_api.append.return_value = append_mock
    values_api.update.return_value = update_mock

    sheets_svc = MagicMock()
    sheets_svc.spreadsheets.return_value.get.return_value.execute.return_value = {
        "sheets": [{"properties": {"title": "Evidence"}}, {"properties": {"title": "Pipeline Runs"}}]
    }
    sheets_svc.spreadsheets.return_value.values.return_value = values_api
    factory = MagicMock()
    factory.build_sheets_writer_service.return_value = sheets_svc

    writer = GoogleSheetsVerdictWriter(client_factory=factory, max_retries=0)
    ev_count = await writer.batch_upsert_evidence_rows(
        spreadsheet_id="s1",
        worksheet_name="Evidence",
        rows=[
            ["EV-001", "CMP-001", "Sarvam AI", "product", "https://sarvam.ai", "playwright", "Updated", "verified", "2026-12-31T18:42:17+05:30", "hash1"],
            ["EV-002", "CMP-001", "Sarvam AI", "news", "https://news.example", "rss", "New item", "verified", "2026-12-31T18:42:17+05:30", "hash2"],
        ],
    )
    assert ev_count == 2
    values_api.batchUpdate.assert_called_once()
    assert values_api.append.call_count == 1

    run_count = await writer.batch_append_pipeline_runs(
        spreadsheet_id="s1",
        worksheet_name="Pipeline Runs",
        rows=[["BATCH-1", "RUN-1", "CMP-001", "on_demand", "completed", "completed", "completed", "completed", "completed", "completed", "t1", "t2", 12.5, ""]],
    )
    assert run_count == 1
    assert values_api.append.call_count == 2

    # Second write on same cached tab skips redundant spreadsheets().get() metadata check.
    calls_before = sheets_svc.spreadsheets.return_value.get.call_count
    await writer.batch_append_pipeline_runs(
        spreadsheet_id="s1",
        worksheet_name="Pipeline Runs",
        rows=[["BATCH-2", "RUN-2", "CMP-002", "on_demand", "completed", "completed", "completed", "completed", "completed", "completed", "t1", "t2", 8.0, ""]],
    )
    assert sheets_svc.spreadsheets.return_value.get.call_count == calls_before


def test_build_default_llm_gateway_disables_inline_sleep_when_failover_exists() -> None:
    cfg = Settings(
        _env_file=None,
        gemini_api_key="gem-key",
        groq_api_key="groq-key",
    )
    gw = build_default_llm_gateway(cfg)
    assert gw.provider_count >= 2
    assert getattr(gw.primary, "_max_inline_rate_limit_wait_seconds") == 0


@pytest.mark.asyncio
@pytest.mark.skipif(not TEST_DATABASE_URL, reason="TEST_DATABASE_URL not set")
async def test_empty_queue_skips_pipeline_batch_creation(opt_db_factory) -> None:
    settings = Settings(_env_file=None, database_url=TEST_DATABASE_URL, gemini_api_key="test-key")
    worker = IntelligenceWorker(
        opt_db_factory,
        worker_id="empty-poll-worker",
        settings=settings,
    )
    outcomes = await worker.run_optimized_batch(max_jobs=10)
    assert outcomes == []
    async with opt_db_factory() as session:
        count = int((await session.execute(select(func.count(PipelineBatch.id)))).scalar_one())
        assert count == 0


@pytest.mark.asyncio
@pytest.mark.skipif(not TEST_DATABASE_URL, reason="TEST_DATABASE_URL not set")
async def test_concurrent_missing_recovery_and_progressive_sheet_flush(opt_db_factory) -> None:
    settings = Settings(
        _env_file=None,
        database_url=TEST_DATABASE_URL,
        ingestion_debounce_seconds=0,
        intelligence_llm_batch_size=5,
        intelligence_writeback_source_sheet=True,
    )
    async with opt_db_factory() as session:
        async with session.begin():
            src = DataSource(
                name="Concurrent Test Sheet",
                provider="google_sheets",
                spreadsheet_id="sheet-conc-1",
                worksheet_name="Sheet1",
                range_config={"range": "A:E"},
                status="active",
            )
            session.add(src)
            await session.flush()
            await RunRepository().enqueue_request(
                session, source_id=src.id, trigger_type="manual", debounce_seconds=0
            )

    class _Reader:
        async def read_snapshot(self, **kwargs) -> RawSnapshot:
            from app.database.base import utc_now

            now = utc_now()
            return parse_sheet_values(
                spreadsheet_id=kwargs["spreadsheet_id"],
                worksheet_name=kwargs["worksheet_name"],
                values=[
                    ["Company ID", "Company", "Website"],
                    ["C-1", "One AI", "https://one.ai"],
                    ["C-2", "Two AI", "https://two.ai"],
                    ["C-3", "Three AI", "https://three.ai"],
                ],
                source_revision="1|t1|",
                started_read_at=now,
                completed_read_at=now,
                consistency_status="verified",
            )

    await ReconciliationWorker(
        opt_db_factory, worker_id="w-conc", snapshot_reader=_Reader(), settings=settings
    ).drain()
    assert await OutboxWorker(opt_db_factory, worker_id="ob-conc", settings=settings).drain() == 3

    class _ConcMissingJudge:
        provider_name = "gemini"
        provider_model = "fast-test"
        in_flight = 0
        max_in_flight = 0

        async def evaluate_batch(self, *, batch_items, profile_version):
            # Trigger missing-company recovery for all 3 items cleanly.
            return LLMCallResult(
                provider_name="gemini",
                provider_model="fast-test",
                provider_request_id="b-empty",
                raw_response={"candidates": [{"content": {"parts": [{"text": "{}"}]}}]},
            )

        async def evaluate(self, *, company_name, website, evidence_package, profile_version):
            self.in_flight += 1
            if self.in_flight > self.max_in_flight:
                self.max_in_flight = self.in_flight
            try:
                await asyncio.sleep(0.05)
                payload = {
                    "is_ai_lab": True,
                    "category": "applied_ai",
                    "confidence": 0.9,
                    "summary": f"{company_name} summary",
                    "reasoning": f"{company_name} verified reasoning",
                    "criterion_assessments": [
                        {"criterion": "core_ai_product", "assessment": "supported", "score": 90, "evidence_ids": ["EV-001"]},
                        {"criterion": "b2b_enterprise_readiness", "assessment": "supported", "score": 85, "evidence_ids": ["EV-001"]},
                        {"criterion": "technical_depth", "assessment": "supported", "score": 80, "evidence_ids": ["EV-001"]},
                        {"criterion": "market_traction", "assessment": "supported", "score": 80, "evidence_ids": ["EV-001"]},
                    ],
                    "follow_up_question": "SLA?",
                    "evidence_ids": ["EV-001"],
                }
                return LLMCallResult(
                    provider_name="gemini",
                    provider_model="fast-test",
                    provider_request_id=f"s-{company_name}",
                    raw_response={"candidates": [{"content": {"parts": [{"text": json.dumps(payload)}]}}]},
                )
            finally:
                self.in_flight -= 1

    class _ParallelWriter:
        def __init__(self) -> None:
            self.tabs_written: list[str] = []

        async def upsert_verdict(self, **kwargs) -> None:
            raise AssertionError("Should use batch writer")

        async def batch_upsert_verdicts(self, *, spreadsheet_id, worksheet_name, entries) -> int:
            self.tabs_written.append(worksheet_name)
            return len(entries)

        async def batch_upsert_source_verdicts(self, *, spreadsheet_id, worksheet_name, entries) -> int:
            self.tabs_written.append(worksheet_name)
            return len(entries)

        async def batch_upsert_evidence_rows(self, *, spreadsheet_id, worksheet_name, rows) -> int:
            self.tabs_written.append(worksheet_name)
            return len(rows)

        async def batch_append_pipeline_runs(self, *, spreadsheet_id, worksheet_name, rows) -> int:
            self.tabs_written.append(worksheet_name)
            return len(rows)

    async def _signals(name: str, url: str) -> dict[str, Any]:
        return {
            "http": {
                "status": "completed",
                "pages": [
                    {
                        "final_url": url,
                        "canonical_url": url,
                        "page_title": name,
                        "text_excerpt": f"{name} builds core artificial intelligence enterprise APIs and research.",
                        "source_type": "official_website",
                        "collection_method": "httpx",
                    }
                ],
            },
            "browser": {
                "status": "completed",
                "collection_method": "playwright",
                "depth": "lightweight",
                "final_url": url,
                "title": name,
                "text_excerpt": f"{name} rendered enterprise AI platform.",
            },
            "news": [],
            "news_meta": {"status": "completed", "error": None},
        }

    judge = _ConcMissingJudge()
    writer = _ParallelWriter()
    outcomes = await IntelligenceWorker(
        opt_db_factory,
        worker_id="intel-conc",
        settings=settings,
        judge=judge,
        evidence_fetcher=_signals,
        sheet_writer=writer,
    ).run_batch(max_jobs=10)

    assert len(outcomes) == 3
    assert all(o.status == "completed" and o.sheet_writeback_status == "written" for o in outcomes)
    assert judge.max_in_flight >= 2  # Missing retries ran concurrently, not sequentially!
    assert {"Results", "Sheet1", "Evidence", "Pipeline Runs"}.issubset(set(writer.tabs_written))


@pytest.mark.asyncio
async def test_embedded_coordinator_starts_wakes_and_stops(monkeypatch) -> None:
    from app.core.embedded_worker import EmbeddedPipelineCoordinator

    assert Settings(_env_file=None).enable_embedded_workers is False

    coord = EmbeddedPipelineCoordinator()
    calls = 0
    done_event = asyncio.Event()

    async def _fake_cycle(self, session_factory, settings, *, force_safety_scan=False):
        nonlocal calls
        calls += 1
        if calls >= 2:
            done_event.set()
        return {"reconciled": 0, "outbox": 0, "retried_syncs": 0, "intelligence_processed": 0}

    monkeypatch.setattr(EmbeddedPipelineCoordinator, "run_once_cycle", _fake_cycle)
    cfg = Settings(_env_file=None, enable_embedded_workers=True, embedded_worker_poll_seconds=60.0)
    await coord.start(object(), cfg)
    try:
        assert coord.is_running() is True
        await asyncio.sleep(2.15)  # wait past initial 2s health grace delay
        coord.wake(delay_seconds=0.02)
        await asyncio.wait_for(done_event.wait(), timeout=2.0)
        assert calls >= 2
    finally:
        await coord.stop()
        assert coord.is_running() is False


@pytest.mark.asyncio
async def test_embedded_coordinator_real_cycle_handles_list_reconcile_outcomes(monkeypatch) -> None:
    """Regression test: ReconciliationWorker.drain returns list[ReconciliationOutcome], not int."""
    import app.core.embedded_worker as ew
    from app.modules.ingestion.services.reconciliation_service import ReconciliationOutcome

    async def _fake_ensure(session_factory, settings):
        return []

    class _FakeSafetyScan:
        def __init__(self, session_factory, *, settings=None) -> None:
            pass

        async def enqueue_all_active_sources(self) -> int:
            return 1

    class _FakeReconciler:
        def __init__(self, session_factory, *, worker_id=None, settings=None) -> None:
            pass

        async def drain(self, *, max_items=20, max_seconds=120.0):
            return [
                ReconciliationOutcome(
                    run_id=uuid.uuid4(),
                    source_id=uuid.uuid4(),
                    status="completed",
                )
            ]

    class _FakeOutbox:
        def __init__(self, session_factory, *, worker_id=None, settings=None) -> None:
            pass

        async def drain(self, *, batch_size=50, max_batches=20) -> int:
            return 2

    class _FakeIntel:
        def __init__(self, session_factory, *, worker_id=None, settings=None) -> None:
            pass

        async def retry_failed_sheet_syncs(self, *, limit=25) -> int:
            return 1

        async def run_batch(self, *, max_jobs=15, max_seconds=300.0):
            return [MagicMock(status="completed"), MagicMock(status="completed"), MagicMock(status="completed")]

    monkeypatch.setattr(ew, "ensure_active_sources", _fake_ensure)
    monkeypatch.setattr(ew, "SafetyScanWorker", _FakeSafetyScan)
    monkeypatch.setattr(ew, "ReconciliationWorker", _FakeReconciler)
    monkeypatch.setattr(ew, "OutboxWorker", _FakeOutbox)
    monkeypatch.setattr(ew, "IntelligenceWorker", _FakeIntel)

    coord = ew.EmbeddedPipelineCoordinator()
    errors: list[BaseException] = []
    loop_passed = asyncio.Event()
    real_run_once = ew.EmbeddedPipelineCoordinator.run_once_cycle

    async def _spied_cycle(self, session_factory, settings, *, force_safety_scan=False):
        try:
            res = await real_run_once(self, session_factory, settings, force_safety_scan=force_safety_scan)
            assert res == {
                "reconciled": 1,
                "outbox": 2,
                "retried_syncs": 1,
                "intelligence_processed": 3,
            }
            return res
        finally:
            loop_passed.set()

    def _capture_exc(msg, *args, **kwargs):
        errors.append(RuntimeError(str(msg)))

    monkeypatch.setattr(ew.logger, "exception", _capture_exc)
    monkeypatch.setattr(ew.EmbeddedPipelineCoordinator, "run_once_cycle", _spied_cycle)

    cfg = Settings(
        _env_file=None,
        enable_embedded_workers=True,
        embedded_worker_poll_seconds=60.0,
        gemini_api_key="test-key",
    )
    await coord.start(object(), cfg)
    try:
        await asyncio.wait_for(loop_passed.wait(), timeout=4.0)
        await asyncio.sleep(0.05)  # allow _run_loop lines after run_once_cycle to complete
        assert errors == []
    finally:
        await coord.stop()
