import json
import os
import subprocess
import sys
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

import httpx
import pytest
import pytest_asyncio
from pydantic import ValidationError
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.api import intelligence_routes
from app.api.intelligence_routes import (
    get_connect_snapshot_reader,
    get_probe_service,
    get_runtime_session_factory,
    get_runtime_settings,
)
from app.services.sheet_probe import (
    SheetProbeService,
    extract_spreadsheet_id,
    get_service_account_email,
)
from app.core.config import Settings
from app.core.security import generate_channel_token, hash_channel_token
from app.core.target_profile import get_target_profile
from app.database.base import utc_now
from app.database.session import build_async_engine, dispose_engine
from app.enrich.browser import run_browser_verification
from app.enrich.evidence import normalize_and_validate_evidence
from app.integrations.google_sheets.client import PermanentGoogleAPIError
from app.integrations.google_sheets.revision import parse_drive_version
from app.integrations.google_sheets.snapshot_reader import RawSnapshot, parse_sheet_values
from app.integrations.google_sheets.writer import RESULTS_HEADERS, build_results_row
from app.judge import (
    GeminiJudge,
    LLMCallResult,
    RateLimitLLMError,
    build_judge_prompt,
    compute_backend_verdict,
    parse_verdict_from_raw,
)
from app.models import (
    DataSource,
    EvidenceRecord,
    IntelligenceJob,
    ResearchRun,
    SheetSyncLog,
    SignalTask,
    SourceChannel,
    SourceCheckpoint,
    SourceCompanyRecord,
    TargetProfileVersionModel,
    Verdict,
    VerdictEvidence,
)
from app.modules.ingestion.repositories.run_repository import RunRepository
from app.modules.ingestion.services.notification_service import NotificationService
from app.modules.ingestion.workers.outbox_worker import OutboxWorker
from app.main import app
from app.modules.ingestion.workers.reconciliation_worker import ReconciliationWorker
from app.pipeline import IntelligenceWorker

TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL")


def test_drive_ttl_cap_and_version_parsing() -> None:
    s = Settings(_env_file=None)
    assert s.ingestion_channel_ttl_seconds == 86400
    with pytest.raises(ValidationError):
        Settings(_env_file=None, ingestion_channel_ttl_seconds=604800)

    assert parse_drive_version("11|2026-12-31T05:00:00Z|") == 11
    assert parse_drive_version(None) is None
    assert parse_drive_version("not-a-number|t") is None


def test_origin_independence_freshness_and_conflict_validation() -> None:
    profile = get_target_profile(1)
    assert sum(c.weight for c in profile.criteria) == 100

    recent = (datetime.now(timezone.utc) - timedelta(days=10)).strftime("%a, %d %b %Y %H:%M:%S GMT")
    old_news = (datetime.now(timezone.utc) - timedelta(days=250)).strftime("%a, %d %b %Y %H:%M:%S GMT")

    report = normalize_and_validate_evidence(
        company_name="Acme AI",
        website="https://acme.ai",
        profile=profile,
        evidence_snapshot={
            "http": {
                "status": "completed",
                "pages": [
                    {
                        "final_url": "https://acme.ai",
                        "canonical_url": "https://acme.ai",
                        "page_title": "Acme AI Enterprise Platform",
                        "text_excerpt": "Acme AI builds enterprise artificial intelligence models, developer APIs, and SOC 2 platform.",
                        "source_type": "official_website",
                        "collection_method": "httpx",
                    }
                ],
            },
            "browser": {
                "status": "completed",
                "final_url": "https://acme.ai/enterprise",
                "title": "Acme Enterprise",
                "text_excerpt": "Rendered DOM confirms enterprise AI deployment and B2B customers.",
                "collection_method": "playwright",
            },
            "news": [
                # Two syndicated outlets repeating the exact same headline -> 1 origin!
                {
                    "title": "Acme AI launches enterprise model - Outlet A",
                    "url": "https://outleta.com/acme",
                    "canonical_url": "https://outleta.com/acme",
                    "published_at": recent,
                    "source": "Outlet A",
                    "excerpt": "Acme AI announced new enterprise AI capabilities.",
                },
                {
                    "title": "Acme AI launches enterprise model - Outlet B",
                    "url": "https://outletb.com/acme",
                    "canonical_url": "https://outletb.com/acme",
                    "published_at": recent,
                    "source": "Outlet B",
                    "excerpt": "Acme AI announced new enterprise AI capabilities.",
                },
                # Press wire is NOT independent.
                {
                    "title": "Acme AI press announcement",
                    "url": "https://www.prnewswire.com/news-releases/acme.html",
                    "canonical_url": "https://www.prnewswire.com/news-releases/acme.html",
                    "published_at": recent,
                    "source": "PR Newswire",
                    "excerpt": "Official release.",
                },
                # 250-day-old independent news triggers criterion freshness flag (180d limit).
                {
                    "title": "Report claims Acme AI is not an ai company",
                    "url": "https://independent-blog.org/report",
                    "canonical_url": "https://independent-blog.org/report",
                    "published_at": old_news,
                    "source": "Independent Blog",
                    "excerpt": "Contradictory older report.",
                },
            ],
        },
    )

    assert report.browser_verified is True
    # 1 HTTP + 1 Playwright + 4 news items, but only 2 distinct independent origins (syndicated A/B share 1 + old blog = 2; PR Newswire excluded).
    assert len(report.records) == 6
    assert report.independent_origin_count == 2
    assert report.has_conflicts is True
    assert "conflicting_evidence" in report.quality_flags
    assert "core_ai_product" in report.criteria_covered
    assert "b2b_enterprise_readiness" in report.criteria_covered
    stale_flags = [r.quality_flags for r in report.records if "independent-blog.org" in r.source_domain]
    assert "stale_for_criterion" in stale_flags[0]

    empty_report = normalize_and_validate_evidence(
        company_name="Ghost Co",
        website="https://ghost.example",
        profile=profile,
        evidence_snapshot={"http": {"status": "failed", "pages": []}, "browser": {"status": "failed", "error": "timeout"}, "news": []},
    )
    assert empty_report.sufficient_evidence is False
    assert "insufficient_evidence" in empty_report.quality_flags


@pytest.mark.asyncio
async def test_playwright_never_fakes_httpx_on_failure(monkeypatch) -> None:
    # Private/loopback IP must be blocked cleanly by SSRF guard, never falling back to HTTPX.
    blocked = await run_browser_verification("http://127.0.0.1:1/nonexistent", timeout_ms=1000)
    assert blocked.status == "blocked"
    assert blocked.collection_method == "playwright"
    assert blocked.error

    # Bypassing SSRF guard to simulate a dead port: Playwright itself must report status='failed'.
    async def _allow_target(_url: str) -> bool:
        return True

    monkeypatch.setattr("app.enrich.browser.is_safe_public_http_url", _allow_target)
    res = await run_browser_verification("http://127.0.0.1:1/nonexistent", timeout_ms=1000)
    assert res.status == "failed"
    assert res.collection_method == "playwright"
    assert res.error


def test_backend_weighted_score_and_fabricated_evidence_id_rejection() -> None:
    profile = get_target_profile(1)

    # Exact weighted calculation: 90*0.35 + 80*0.25 + 75*0.20 + 45*0.20 = 75.5 -> fit!
    raw = {
        "candidates": [
            {
                "content": {
                    "parts": [
                        {
                            "text": json.dumps(
                                {
                                    "is_ai_lab": True,
                                    "category": "frontier_lab",
                                    "confidence": 0.78,
                                    "summary": "Strong AI product and enterprise readiness.",
                                    "reasoning": "Supported across criteria.",
                                    "criterion_assessments": [
                                        {"criterion": "core_ai_product", "assessment": "supported", "score": 90, "evidence_ids": ["EV-001"]},
                                        {"criterion": "b2b_enterprise_readiness", "assessment": "supported", "score": 80, "evidence_ids": ["EV-002"]},
                                        {"criterion": "technical_depth", "assessment": "supported", "score": 75, "evidence_ids": ["EV-002"]},
                                        {"criterion": "market_traction", "assessment": "partially_supported", "score": 45, "evidence_ids": ["EV-003"]},
                                    ],
                                    "missing_information": ["More customer case studies"],
                                    "follow_up_question": "Can you share two enterprise customer deployments?",
                                    "evidence_ids": ["EV-001", "EV-002", "EV-003"],
                                }
                            )
                        }
                    ]
                }
            }
        ]
    }
    verdict = parse_verdict_from_raw(raw)
    decision = compute_backend_verdict(
        verdict=verdict,
        profile=profile,
        valid_evidence_ids={"EV-001", "EV-002", "EV-003"},
        browser_verified=True,
        has_conflicts=False,
    )
    assert decision.backend_score == 75.5
    assert decision.fit_score == 76
    assert decision.fit == "fit"

    # Low confidence downgrades high score to needs_review.
    low_conf = verdict.model_copy(update={"confidence": 0.4})
    review_decision = compute_backend_verdict(
        verdict=low_conf,
        profile=profile,
        valid_evidence_ids={"EV-001", "EV-002", "EV-003"},
        browser_verified=True,
        has_conflicts=False,
    )
    assert review_decision.fit == "needs_review"

    # Fabricated evidence ID must be rejected!
    with pytest.raises(ValueError, match="nonexistent or out-of-run"):
        compute_backend_verdict(
            verdict=verdict,
            profile=profile,
            valid_evidence_ids={"EV-001"},
            browser_verified=True,
            has_conflicts=False,
        )


def test_results_sheet_headers_and_shared_row_builder() -> None:
    assert "Fit Verdict" in RESULTS_HEADERS
    assert "Fit Score" in RESULTS_HEADERS
    assert "Confidence" in RESULTS_HEADERS
    assert "Reasoning" in RESULTS_HEADERS
    assert "Follow-up Question" in RESULTS_HEADERS
    assert "Evidence URLs" in RESULTS_HEADERS

    row = build_results_row(
        source_row_id="LH2-001",
        company_name="OpenAI",
        website="https://openai.com",
        fit="fit",
        fit_score=91,
        confidence_score=0.9,
        reasoning="Structured analytical reasoning",
        follow_up_question="Enterprise SLA?",
        evidence_urls=["https://openai.com", "https://openai.com/enterprise"],
        key_signals=["Frontier models"],
        risks=["High compute cost"],
        is_ai_lab=True,
        profile_version=1,
        model="gemini-2.5-flash",
        evaluated_at_iso="2026-12-31T10:00:00+00:00",
    )
    assert len(row) == len(RESULTS_HEADERS)
    header_map = dict(zip(RESULTS_HEADERS, row))
    assert header_map["Fit Verdict"] == "fit"
    assert header_map["Reasoning"] == "Structured analytical reasoning"
    assert header_map["Follow-up Question"] == "Enterprise SLA?"
    assert header_map["Evidence URLs"] == "https://openai.com; https://openai.com/enterprise"


class _FakeSnapshotReader:
    def __init__(self, values: list[list[Any]], *, revision: str) -> None:
        self._values = values
        self._revision = revision

    async def read_snapshot(
        self,
        *,
        spreadsheet_id: str,
        worksheet_name: str,
        range_config: dict[str, Any],
        column_mapping: Optional[dict[str, str]] = None,
        required_columns: Optional[list[str]] = None,
    ) -> RawSnapshot:
        now = utc_now()
        return parse_sheet_values(
            spreadsheet_id=spreadsheet_id,
            worksheet_name=worksheet_name,
            values=self._values,
            source_revision=self._revision,
            source_revision_before=self._revision,
            source_revision_after=self._revision,
            consistency_status="verified",
            started_read_at=now,
            completed_read_at=now,
            column_mapping=column_mapping,
            required_columns=required_columns,
        )


def _run_alembic(*args: str) -> None:
    env = {**os.environ, "DATABASE_URL": TEST_DATABASE_URL or ""}
    subprocess.run(
        [sys.executable, "-m", "alembic", *args],
        check=True,
        env=env,
        capture_output=True,
        text=True,
    )


@pytest.fixture(scope="module")
def _migrated_schema() -> None:
    if not TEST_DATABASE_URL:
        pytest.skip("TEST_DATABASE_URL not set")
    _run_alembic("downgrade", "base")
    _run_alembic("upgrade", "head")


@pytest_asyncio.fixture(scope="function")
async def db_factory(_migrated_schema):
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
async def test_full_hardened_domain7_pipeline_drain_and_retries(db_factory, monkeypatch) -> None:
    settings = Settings(
        _env_file=None,
        database_url=TEST_DATABASE_URL,
        admin_api_key="test-domain7-key",
        ingestion_debounce_seconds=0,
    )

    # Seed source + overlapping channels.
    async with db_factory() as session:
        async with session.begin():
            source = DataSource(
                name="LH2 Sheet",
                provider="google_sheets",
                spreadsheet_id=f"sheet-{uuid.uuid4()}",
                worksheet_name="Sheet1",
                range_config={"range": "A:E"},
                status="active",
            )
            session.add(source)
            await session.flush()
            source_id = source.id
            tok1, tok2 = generate_channel_token(), generate_channel_token()
            session.add_all(
                [
                    SourceChannel(
                        source_id=source_id,
                        channel_id="ch-old",
                        resource_id="res-1",
                        channel_token_hash=hash_channel_token(tok1),
                        expires_at=utc_now() + timedelta(hours=1),
                        status="active",
                    ),
                    SourceChannel(
                        source_id=source_id,
                        channel_id="ch-new",
                        resource_id="res-1",
                        channel_token_hash=hash_channel_token(tok2),
                        expires_at=utc_now() + timedelta(hours=24),
                        status="active",
                    ),
                ]
            )
            await session.flush()
            notif = NotificationService(settings=settings)
            assert (
                await notif.handle_drive_notification(
                    session, channel_id="ch-old", resource_id="res-1",
                    resource_state="sync", channel_token=tok1, message_number="1",
                )
            ).outcome == "ignored_sync"
            assert (
                await notif.handle_drive_notification(
                    session, channel_id="ch-new", resource_id="res-1",
                    resource_state="sync", channel_token=tok2, message_number="1",
                )
            ).outcome == "ignored_sync"
            assert (
                await notif.handle_drive_notification(
                    session, channel_id="ch-new", resource_id="res-1",
                    resource_state="update", channel_token=tok2, message_number="12",
                )
            ).outcome == "accepted"

    # Reconcile via drain() at version 10; stale version 9 rejected cleanly.
    sheet = [
        ["Company ID", "Company", "Website", "Description", "Notes"],
        ["LH2-001", "OpenAI", "openai.com", "Frontier AI", "Lab"],
    ]
    drained = await ReconciliationWorker(
        db_factory, worker_id="w1",
        snapshot_reader=_FakeSnapshotReader(sheet, revision="10|t10|"),
        settings=settings,
    ).drain()
    assert len(drained) == 1

    async with db_factory() as session:
        async with session.begin():
            await RunRepository().enqueue_request(session, source_id=source_id, trigger_type="scheduled")
    stale_res = await ReconciliationWorker(
        db_factory, worker_id="w2",
        snapshot_reader=_FakeSnapshotReader(sheet, revision="9|t9|"),
        settings=settings,
    ).run_once()
    assert stale_res is not None and stale_res.status == "skipped_locked"
    async with db_factory() as session:
        cp = await session.get(SourceCheckpoint, source_id)
        assert cp is not None and cp.last_processed_revision == "10|t10|"

    # Drain outbox -> intelligence_job.
    assert await OutboxWorker(db_factory, worker_id="ob1", settings=settings).drain() == 1

    class _FakeJudge:
        provider_name = "gemini"
        provider_model = "fake-model"
        calls = 0

        async def evaluate(self, **kwargs):
            self.calls += 1
            return LLMCallResult(
                provider_name="gemini",
                provider_model="fake-model",
                provider_request_id="req-999",
                raw_response={
                    "candidates": [
                        {
                            "content": {
                                "parts": [
                                    {
                                        "text": json.dumps(
                                            {
                                                "is_ai_lab": True,
                                                "category": "frontier_lab",
                                                "confidence": 0.94,
                                                "summary": "Frontier AI lab",
                                                "reasoning": "Strong evidence across all criteria.",
                                                "criterion_assessments": [
                                                    {"criterion": "core_ai_product", "assessment": "supported", "score": 95, "evidence_ids": ["EV-001"]},
                                                    {"criterion": "b2b_enterprise_readiness", "assessment": "supported", "score": 90, "evidence_ids": ["EV-002"]},
                                                    {"criterion": "technical_depth", "assessment": "supported", "score": 90, "evidence_ids": ["EV-001"]},
                                                    {"criterion": "market_traction", "assessment": "supported", "score": 85, "evidence_ids": ["EV-003"]},
                                                ],
                                                "missing_information": [],
                                                "follow_up_question": "Key enterprise SLA tiers?",
                                                "evidence_ids": ["EV-001", "EV-002", "EV-003"],
                                            }
                                        )
                                    }
                                ]
                            }
                        }
                    ]
                },
            )

    class _FlakyWriter:
        def __init__(self) -> None:
            self.fail_next = True
            self.rows: list[tuple[str, str, list[Any]]] = []

        async def upsert_verdict(self, *, spreadsheet_id, worksheet_name, source_row_id, row_values) -> None:
            if self.fail_next:
                self.fail_next = False
                raise RuntimeError("Transient Sheets 503")
            self.rows.append((worksheet_name, source_row_id, row_values))

    async def _fake_signals(name: str, url: str) -> dict[str, Any]:
        return {
            "http": {
                "status": "completed",
                "pages": [
                    {
                        "final_url": url,
                        "canonical_url": url,
                        "page_title": f"{name} Official",
                        "text_excerpt": f"{name} builds frontier artificial intelligence models, research papers, and enterprise APIs.",
                        "source_type": "official_website",
                        "collection_method": "httpx",
                    }
                ],
            },
            "browser": {
                "status": "completed",
                "collection_method": "playwright",
                "final_url": f"{url}/enterprise",
                "title": f"{name} Enterprise",
                "text_excerpt": f"Rendered DOM confirms {name} enterprise deployment and platform.",
            },
            "news": [
                {
                    "title": f"{name} announces major enterprise AI partnership",
                    "url": "https://technews.example/openai-enterprise",
                    "canonical_url": "https://technews.example/openai-enterprise",
                    "published_at": "Wed, 30 Dec 2026 10:00:00 GMT",
                    "source": "TechNews",
                    "excerpt": f"{name} signed enterprise AI partnerships.",
                }
            ],
            "news_meta": {"status": "completed", "error": None},
        }

    judge = _FakeJudge()
    writer = _FlakyWriter()
    worker = IntelligenceWorker(
        db_factory,
        worker_id="intel-1",
        settings=settings,
        judge=judge,
        evidence_fetcher=_fake_signals,
        sheet_writer=writer,
    )
    # First Sheet write fails intentionally -> verdict MUST stay persisted in Postgres and SheetSyncLog marked 'failed'.
    out = await worker.run_once()
    assert out is not None and out.status == "completed"
    assert out.sheet_writeback_status == "failed"
    assert judge.calls == 1

    async with db_factory() as session:
        assert (await session.execute(select(func.count(TargetProfileVersionModel.id)))).scalar_one() == 1
        assert (await session.execute(select(func.count(SignalTask.id)))).scalar_one() == 3
        rr = (await session.execute(select(ResearchRun))).scalar_one()
        assert rr.browser_verified is True
        assert (await session.execute(select(func.count(EvidenceRecord.id)))).scalar_one() == 3
        verdict = (await session.execute(select(Verdict))).scalar_one()
        assert verdict.fit == "fit"
        assert float(verdict.backend_score) == 90.75
        assert (await session.execute(select(func.count(VerdictEvidence.id)))).scalar_one() == 3
        sl = (await session.execute(select(SheetSyncLog))).scalar_one()
        assert sl.status == "failed"

    # Retry failed Sheet sync WITHOUT re-running Gemini!
    retried = await worker.retry_failed_sheet_syncs()
    assert retried == 1
    assert judge.calls == 1  # ZERO extra LLM call!
    assert len(writer.rows) == 1
    tab, sid, written_row = writer.rows[0]
    assert (tab, sid) == ("Results", "LH2-001")
    written_map = dict(zip(RESULTS_HEADERS, written_row))
    assert written_map["Fit Verdict"] == "fit"
    assert written_map["Follow-up Question"] == "Key enterprise SLA tiers?"
    assert written_map["Reasoning"] == "Strong evidence across all criteria."

    # Query endpoints return the persisted company, separated signals, evidence, and verdict.
    monkeypatch.setattr("app.core.security.get_settings", lambda: settings)
    app.dependency_overrides[get_runtime_session_factory] = lambda: db_factory
    app.dependency_overrides[get_runtime_settings] = lambda: settings
    headers = {"X-Admin-API-Key": "test-domain7-key"}
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://testserver"
        ) as api:
            assert (await api.get("/api/v1/companies")).status_code == 401
            companies_res = await api.get("/api/v1/companies", headers=headers)
            assert companies_res.status_code == 200
            assert companies_res.json()["count"] == 1
            record_uuid = companies_res.json()["items"][0]["source_record_id"]
            assert companies_res.json()["items"][0]["latest_verdict"]["fit"] == "fit"

            detail_res = await api.get(f"/api/v1/companies/{record_uuid}", headers=headers)
            assert detail_res.status_code == 200
            detail = detail_res.json()
            assert len(detail["signal_tasks"]) == 3
            assert len(detail["evidence"]) == 3
            assert detail["verdict"]["follow_up_question"] == "Key enterprise SLA tiers?"
            assert detail["sheet_sync_logs"][0]["status"] == "synced"

            verdicts_res = await api.get("/api/v1/verdicts?fit=fit", headers=headers)
            assert verdicts_res.status_code == 200
            assert verdicts_res.json()["count"] == 1
            assert verdicts_res.json()["items"][0]["follow_up_question"] == "Key enterprise SLA tiers?"

            live_res = await api.get("/api/v1/dashboard/live?fit=fit", headers=headers)
            assert live_res.status_code == 200
            live = live_res.json()
            assert live["sheet"]["sheet_url"].startswith("https://docs.google.com/spreadsheets/d/")
            assert live["ingestion_stats"]["live_total"] == 1
            assert live["ingestion_stats"]["rows_new"] == 1
            assert live["progress"]["completed_rows"] == 1
            assert live["progress"]["remaining_rows"] == 0
            assert live["progress"]["eta_minutes"] == 0.0
            assert live["fit_breakdown"]["fit"] == 1
            assert live["window_30s"]["done"] == 1
            assert live["window_30s"]["new"] == 1
            assert live["window_30m"]["done"] == 1
            assert live["window_30m"]["fit"] == 1
            assert live["count"] == 1
            assert live["items"][0]["source_row_id"] == "LH2-001"
            assert live["items"][0]["source_record_id"] == record_uuid
            assert live["items"][0]["sheet_sync_status"] == "synced"
            assert live["items"][0]["browser_verification"] == "verified"

            empty_fit_res = await api.get("/api/v1/dashboard/live?fit=not_fit", headers=headers)
            assert empty_fit_res.status_code == 200
            assert empty_fit_res.json()["count"] == 0
            assert empty_fit_res.json()["items"] == []

            missing_res = await api.get(f"/api/v1/companies/{uuid.uuid4()}", headers=headers)
            assert missing_res.status_code == 404
    finally:
        app.dependency_overrides.clear()

    async with db_factory() as session:
        sl = (await session.execute(select(SheetSyncLog))).scalar_one()
        assert sl.status == "synced"
        assert sl.attempt_count == 2

    # Insufficient evidence produces deterministic insufficient_data with ZERO LLM call.
    async def _empty_signals(name: str, url: str) -> dict[str, Any]:
        return {
            "http": {"status": "failed", "pages": [], "error": "down"},
            "browser": {"status": "failed", "error": "timeout"},
            "news": [],
            "news_meta": {"status": "completed", "error": None},
        }

    async with db_factory() as session:
        job = (await session.execute(select(IntelligenceJob))).scalar_one()
        job.status = "pending"
        job.execution_stage = "queued"
        job.evidence_snapshot = None
        job.llm_raw_response = None
        job.verdict = None
        await session.commit()

    insuff = await IntelligenceWorker(
        db_factory,
        worker_id="intel-2",
        settings=settings,
        judge=judge,
        evidence_fetcher=_empty_signals,
        sheet_writer=writer,
    ).run_once()
    assert insuff is not None and insuff.status == "completed"
    assert judge.calls == 1  # still 1!


@pytest.mark.asyncio
@pytest.mark.skipif(not TEST_DATABASE_URL, reason="TEST_DATABASE_URL not set")
async def test_on_demand_pipeline_run_endpoint_requires_key_and_executes(db_factory, monkeypatch) -> None:
    test_settings = Settings(
        _env_file=None,
        database_url=TEST_DATABASE_URL,
        admin_api_key="test-secret-admin-key",
        gemini_api_key="fake-gemini-key",
        ingestion_debounce_seconds=0,
    )
    async with db_factory() as session:
        async with session.begin():
            session.add(
                DataSource(
                    name="LH2 Sheet",
                    provider="google_sheets",
                    spreadsheet_id=f"sheet-{uuid.uuid4()}",
                    worksheet_name="Sheet1",
                    range_config={"range": "A:E"},
                    status="active",
                )
            )

    from app.modules.ingestion.services.reconciliation_service import ReconciliationOutcome
    from app.modules.ingestion.services.synchronisation_service import SyncSummary

    class _DummyReconciler:
        def __init__(self, session_factory, settings=None) -> None:
            pass

        async def drain(self, *, max_items: int = 50, max_seconds: float = 60.0):
            return [
                ReconciliationOutcome(
                    run_id=uuid.uuid4(),
                    source_id=uuid.uuid4(),
                    status="completed",
                    summary=SyncSummary(
                        rows_received=2,
                        rows_valid=2,
                        rows_invalid=0,
                        rows_new=2,
                        rows_modified=0,
                        rows_unchanged=0,
                        rows_missing=0,
                        deactivated_count=0,
                        outbox_events_created=2,
                    ),
                )
            ]

    class _DummyIntel:
        def __init__(self, session_factory, settings=None) -> None:
            pass

        async def retry_failed_sheet_syncs(self) -> int:
            return 0

        async def run_batch(self, *, max_jobs: int = 10, max_seconds: float = 120.0):
            return []

    monkeypatch.setattr("app.core.security.get_settings", lambda: test_settings)
    app.dependency_overrides[get_runtime_session_factory] = lambda: db_factory
    app.dependency_overrides[get_runtime_settings] = lambda: test_settings
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://testserver"
        ) as api:
            unauth = await api.post("/api/v1/pipeline/run", json={})
            assert unauth.status_code == 401

            ok = await api.post(
                "/api/v1/pipeline/run",
                headers={"X-Admin-API-Key": "test-secret-admin-key"},
                json={},
            )
            assert ok.status_code == 202
            payload = ok.json()
            assert payload["status"] == "accepted"
            assert payload["sources_enqueued"] == 1
            assert len(payload["reconciliation_request_ids"]) == 1
    finally:
        app.dependency_overrides.clear()


@pytest.mark.asyncio
@pytest.mark.skipif(not TEST_DATABASE_URL, reason="TEST_DATABASE_URL not set")
async def test_sheet_probe_and_background_pipeline_start(db_factory, monkeypatch) -> None:
    test_settings = Settings(
        _env_file=None,
        database_url=TEST_DATABASE_URL,
        admin_api_key="test-probe-key",
        google_sheet_id="sheet-probe-123",
        google_service_account_json='{"type":"service_account"}',
        ingestion_debounce_seconds=0,
    )
    # Seed 1 already-synced company into Postgres.
    initial_sheet = [
        ["Company ID", "Company", "Website", "Description", "Notes"],
        ["CMP-001", "Alpha AI", "alpha.example", "AI Agents", "Seed"],
    ]
    async with db_factory() as session:
        async with session.begin():
            src = DataSource(
                name="Probe Sheet",
                provider="google_sheets",
                spreadsheet_id="sheet-probe-123",
                worksheet_name="Sheet1",
                range_config={"range": "A:E"},
                status="active",
            )
            session.add(src)
            await session.flush()
            await RunRepository().enqueue_request(session, source_id=src.id, trigger_type="manual")

    await ReconciliationWorker(
        db_factory,
        worker_id="probe-reconcile",
        snapshot_reader=_FakeSnapshotReader(initial_sheet, revision="10|t10|"),
        settings=test_settings,
    ).drain()

    # Probe with new row, modified row, unchanged row, and invalid URL row.
    updated_sheet = [
        ["Company ID", "Company", "Website", "Description", "Notes"],
        ["CMP-001", "Alpha AI", "alpha.example", "AI Agents", "Seed"],
        ["CMP-002", "Beta AI", "beta.example", "Copilots", "New row"],
        ["CMP-003", "Bad Row", "not_a_url", "Bad", ""],
    ]
    probe = SheetProbeService(cache_ttl_seconds=25.0)
    result = await probe.check_sheet(
        db_factory,
        test_settings,
        snapshot_reader=_FakeSnapshotReader(updated_sheet, revision="11|t11|"),
    )
    assert result["probe_status"] == "checked"
    assert result["has_changes"] is True
    assert result["new_count"] == 1
    assert result["unchanged_count"] == 1
    assert result["invalid_count"] == 1
    assert result["pending_sync_count"] == 1
    assert result["preview_changes"][0]["source_row_id"] == "CMP-002"
    assert result["preview_changes"][0]["change_type"] == "new"

    # Test API endpoints /dashboard/sheet-status & /pipeline/run enforce auth & track queue state.
    class _StubProbe(SheetProbeService):
        async def check_sheet(self, session_factory, settings, *, force=False, **kwargs):
            return {**result, "cached": not force}

    monkeypatch.setattr("app.core.security.get_settings", lambda: test_settings)
    stub_probe = _StubProbe()
    app.dependency_overrides[get_runtime_session_factory] = lambda: db_factory
    app.dependency_overrides[get_runtime_settings] = lambda: test_settings
    app.dependency_overrides[get_probe_service] = lambda: stub_probe
    headers = {"X-Admin-API-Key": "test-probe-key"}
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://testserver"
        ) as api:
            assert (await api.get("/api/v1/dashboard/sheet-status")).status_code == 401
            st_res = await api.get("/api/v1/dashboard/sheet-status?force=true", headers=headers)
            assert st_res.status_code == 200
            st_json = st_res.json()
            assert st_json["new_count"] == 1
            assert st_json["cached"] is False
            assert st_json["active_run"]["reconcile_active"] is False

            assert (await api.post("/api/v1/pipeline/run", json={"enqueue_sources": True})).status_code == 401
            run_res = await api.post("/api/v1/pipeline/run", headers=headers, json={"enqueue_sources": True})
            assert run_res.status_code == 202
            assert run_res.json()["status"] == "accepted"

            st_after = await api.get("/api/v1/dashboard/sheet-status", headers=headers)
            assert st_after.status_code == 200
            assert st_after.json()["active_run"]["reconcile_active"] is True
    finally:
        app.dependency_overrides.clear()


@pytest.mark.asyncio
async def test_gemini_judge_429_raises_rate_limit_error(monkeypatch) -> None:
    async def _mock_post(self, url, params=None, json=None):
        return httpx.Response(
            status_code=429,
            headers={"Retry-After": "45"},
            text='{"error":{"message":"Quota exceeded"}}',
        )

    monkeypatch.setattr(httpx.AsyncClient, "post", _mock_post)
    judge = GeminiJudge(api_key="test-key", max_inline_rate_limit_wait_seconds=0)
    with pytest.raises(RateLimitLLMError) as exc_info:
        await judge.evaluate(
            company_name="OpenAI",
            website="https://openai.com",
            evidence_package={"evidence": []},
            profile_version=1,
        )
    assert exc_info.value.retry_after_seconds == 45


@pytest.mark.asyncio
@pytest.mark.skipif(not TEST_DATABASE_URL, reason="TEST_DATABASE_URL not set")
async def test_rate_limit_reschedules_job_preserving_evidence(db_factory) -> None:
    settings = Settings(_env_file=None, database_url=TEST_DATABASE_URL, ingestion_debounce_seconds=0)
    async with db_factory() as session:
        async with session.begin():
            src = DataSource(
                name="LH2 Sheet",
                provider="google_sheets",
                spreadsheet_id=f"sheet-{uuid.uuid4()}",
                worksheet_name="Sheet1",
                range_config={"range": "A:E"},
                status="active",
            )
            session.add(src)
            await session.flush()
            source_id = src.id
            await RunRepository().enqueue_request(session, source_id=source_id, trigger_type="manual", debounce_seconds=0)

    sheet = [
        ["Company ID", "Company", "Website", "Description", "Notes"],
        ["LH2-001", "OpenAI", "openai.com", "Frontier AI", ""],
        ["LH2-002", "Anthropic", "anthropic.com", "AI safety", ""],
    ]
    await ReconciliationWorker(
        db_factory, worker_id="w-rl", snapshot_reader=_FakeSnapshotReader(sheet, revision="1|t1|"), settings=settings
    ).drain()
    assert await OutboxWorker(db_factory, worker_id="ob-rl", settings=settings).drain() == 2

    class _RateLimitingJudge:
        provider_name = "gemini"
        provider_model = "fake-model"

        async def evaluate(self, **kwargs):
            raise RateLimitLLMError("HTTP 429 rate limited", retry_after_seconds=45)

    async def _signals(name: str, url: str) -> dict[str, Any]:
        return {
            "http": {
                "status": "completed",
                "pages": [
                    {
                        "final_url": url,
                        "canonical_url": url,
                        "page_title": f"{name}",
                        "text_excerpt": f"{name} artificial intelligence enterprise platform api research.",
                        "source_type": "official_website",
                        "collection_method": "httpx",
                    }
                ],
            },
            "browser": {
                "status": "completed",
                "collection_method": "playwright",
                "final_url": url,
                "title": name,
                "text_excerpt": f"{name} rendered enterprise AI documentation.",
            },
            "news": [],
            "news_meta": {"status": "completed", "error": None},
        }

    outcomes = await IntelligenceWorker(
        db_factory,
        worker_id="intel-rl",
        settings=settings,
        judge=_RateLimitingJudge(),
        evidence_fetcher=_signals,
    ).run_batch(max_jobs=10)

    # Must stop draining immediately on rate limit without burning remaining jobs' attempts.
    assert len(outcomes) == 1
    assert outcomes[0].status == "rate_limited"

    async with db_factory() as session:
        jobs = list((await session.execute(select(IntelligenceJob).order_by(IntelligenceJob.created_at.asc()))).scalars().all())
        limited = [j for j in jobs if j.attempt_count == 1][0]
        untouched = [j for j in jobs if j.attempt_count == 0][0]
        assert limited.status == "pending"
        assert limited.execution_stage == "evidence_collected"
        assert limited.evidence_snapshot is not None
        assert limited.available_at > utc_now()
        assert untouched.status == "pending"


def test_custom_company_requirements_txt_flows_to_evidence_and_prompt(tmp_path) -> None:
    # Default repo-root company_requirements.txt loads cleanly.
    default_profile = get_target_profile(1)
    assert "core AI/ML product" in default_profile.custom_requirements

    req_file = tmp_path / "custom_req.txt"
    req_file.write_text(
        "# User comment ignored\n"
        "Profile Name: Healthcare Payments SaaS\n"
        "Look for healthcare billing automation platforms serving hospitals with HIPAA compliance.\n",
        encoding="utf-8",
    )
    custom = get_target_profile(1, requirements_path=str(req_file))
    assert custom.name == "Healthcare Payments SaaS"
    assert "hospitals" in custom.custom_requirements

    report = normalize_and_validate_evidence(
        company_name="MedPay",
        website="https://medpay.example",
        profile=custom,
        evidence_snapshot={
            "http": {
                "status": "completed",
                "pages": [
                    {
                        "final_url": "https://medpay.example",
                        "canonical_url": "https://medpay.example",
                        "page_title": "MedPay Hospital Billing",
                        "text_excerpt": "Automated healthcare billing automation software for hospitals with full HIPAA compliance.",
                        "source_type": "official_website",
                        "collection_method": "httpx",
                    }
                ],
            },
            "browser": {
                "status": "completed",
                "collection_method": "playwright",
                "final_url": "https://medpay.example",
                "title": "MedPay",
                "text_excerpt": "Hospital billing automation platform.",
            },
            "news": [],
        },
    )
    assert report.sufficient_evidence is True
    assert "custom_requirements" in report.criteria_covered

    prompt = build_judge_prompt(
        company_name="MedPay",
        website="https://medpay.example",
        evidence_package={"evidence": []},
        profile_version=1,
        requirements_path=str(req_file),
    )
    assert "Healthcare Payments SaaS" in prompt
    assert "hospitals with HIPAA compliance" in prompt


def test_extract_spreadsheet_id_and_service_account_email() -> None:
    assert (
        extract_spreadsheet_id(
            "https://docs.google.com/spreadsheets/d/1DjAPj7IetVKDPNxUP7qxHaiwNXEdXgkpLvAwQPaMLSo/edit?gid=0#gid=0"
        )
        == "1DjAPj7IetVKDPNxUP7qxHaiwNXEdXgkpLvAwQPaMLSo"
    )
    assert (
        extract_spreadsheet_id("1DjAPj7IetVKDPNxUP7qxHaiwNXEdXgkpLvAwQPaMLSo")
        == "1DjAPj7IetVKDPNxUP7qxHaiwNXEdXgkpLvAwQPaMLSo"
    )
    with pytest.raises(ValueError):
        extract_spreadsheet_id("https://example.com/not-a-sheet")

    cfg = Settings(
        _env_file=None,
        google_service_account_json=json.dumps(
            {
                "type": "service_account",
                "client_email": "bot@project.iam.gserviceaccount.com",
                "private_key": "SECRET-DO-NOT-EXPOSE",
            }
        ),
    )
    assert get_service_account_email(cfg) == "bot@project.iam.gserviceaccount.com"
    assert get_service_account_email(Settings(_env_file=None, google_service_account_json=None)) is None


@pytest.mark.asyncio
@pytest.mark.skipif(not TEST_DATABASE_URL, reason="TEST_DATABASE_URL not set")
async def test_connect_and_switch_google_sheet_source_isolates_dashboard(
    db_factory, monkeypatch
) -> None:
    sa_json = json.dumps(
        {
            "type": "service_account",
            "client_email": "svc@lh2-test.iam.gserviceaccount.com",
            "private_key": "PRIVATE-KEY-NEVER-EXPOSED",
        }
    )
    test_settings = Settings(
        _env_file=None,
        database_url=TEST_DATABASE_URL,
        admin_api_key="connect-test-key",
        google_sheet_id="1AlphaSheet_1234567890",
        google_service_account_json=sa_json,
        ingestion_debounce_seconds=0,
    )
    alpha_rows = [
        ["Company ID", "Company", "Website", "Description", "Notes"],
        ["A-001", "Alpha Seed", "alphaseed.example", "Seed company", "Note A"],
    ]
    beta_rows = [
        ["Company ID", "Company", "Website", "Description", "Notes"],
        ["B-001", "Beta NewCo", "betanewco.example", "New sheet company", "Note B"],
    ]

    async with db_factory() as session:
        async with session.begin():
            src = DataSource(
                name="Alpha Sheet",
                provider="google_sheets",
                spreadsheet_id="1AlphaSheet_1234567890",
                worksheet_name="Sheet1",
                range_config={"range": "A:E"},
                status="active",
            )
            session.add(src)
            await session.flush()
            await RunRepository().enqueue_request(
                session, source_id=src.id, trigger_type="manual"
            )

    await ReconciliationWorker(
        db_factory,
        worker_id="connect-reconcile",
        snapshot_reader=_FakeSnapshotReader(alpha_rows, revision="1|t1|"),
        settings=test_settings,
    ).drain()

    class _DynamicReader:
        def __init__(self) -> None:
            self.fail_beta = True

        async def read_snapshot(
            self,
            *,
            spreadsheet_id: str,
            worksheet_name: str,
            range_config: dict[str, Any],
            column_mapping: Optional[dict[str, str]] = None,
            required_columns: Optional[list[str]] = None,
        ) -> RawSnapshot:
            if spreadsheet_id == "1BetaSheet_1234567890" and self.fail_beta:
                raise PermanentGoogleAPIError("The caller does not have permission")
            rows = beta_rows if spreadsheet_id == "1BetaSheet_1234567890" else alpha_rows
            return await _FakeSnapshotReader(rows, revision="2|t2|").read_snapshot(
                spreadsheet_id=spreadsheet_id,
                worksheet_name=worksheet_name,
                range_config=range_config,
                column_mapping=column_mapping,
                required_columns=required_columns,
            )

    dynamic_reader = _DynamicReader()
    isolated_probe = SheetProbeService(cache_ttl_seconds=25.0)
    monkeypatch.setattr("app.core.security.get_settings", lambda: test_settings)
    app.dependency_overrides[get_runtime_session_factory] = lambda: db_factory
    app.dependency_overrides[get_runtime_settings] = lambda: test_settings
    app.dependency_overrides[get_probe_service] = lambda: isolated_probe
    app.dependency_overrides[get_connect_snapshot_reader] = lambda: dynamic_reader
    headers = {"X-Admin-API-Key": "connect-test-key"}

    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://testserver"
        ) as api:
            assert (
                await api.post(
                    "/api/v1/sources/connect",
                    json={"sheet_url_or_id": "1BetaSheet_1234567890"},
                )
            ).status_code == 401

            bad_url = await api.post(
                "/api/v1/sources/connect",
                headers=headers,
                json={"sheet_url_or_id": "https://example.com/bad"},
            )
            assert bad_url.status_code == 422

            # Permission error keeps Alpha active and reports the sharing email safely.
            denied = await api.post(
                "/api/v1/sources/connect",
                headers=headers,
                json={
                    "sheet_url_or_id": "https://docs.google.com/spreadsheets/d/1BetaSheet_1234567890/edit?gid=0#gid=0",
                    "name": "Beta Batch",
                },
            )
            assert denied.status_code == 400
            assert "svc@lh2-test.iam.gserviceaccount.com" in denied.json()["detail"]
            assert "PRIVATE-KEY-NEVER-EXPOSED" not in denied.text

            sources_before = await api.get("/api/v1/sources", headers=headers)
            assert sources_before.status_code == 200
            assert sources_before.json()["items"][0]["spreadsheet_id"] == "1AlphaSheet_1234567890"
            assert sources_before.json()["items"][0]["status"] == "active"

            # Grant access and connect Beta Sheet with enqueue_sync=True.
            dynamic_reader.fail_beta = False
            connected = await api.post(
                "/api/v1/sources/connect",
                headers=headers,
                json={
                    "sheet_url_or_id": "https://docs.google.com/spreadsheets/d/1BetaSheet_1234567890/edit?gid=0#gid=0",
                    "name": "Beta Batch",
                    "worksheet_name": "Sheet1",
                    "range": "A:E",
                    "enqueue_sync": True,
                },
            )
            assert connected.status_code == 200
            conn_body = connected.json()
            assert conn_body["status"] == "connected"
            assert conn_body["source"]["spreadsheet_id"] == "1BetaSheet_1234567890"
            assert conn_body["reconciliation_request_id"] is not None
            assert conn_body["probe"]["new_count"] == 1

            # Dashboard live isolates strictly to active Beta source until synced (0 rows, not Alpha's row).
            live_beta = await api.get("/api/v1/dashboard/live", headers=headers)
            assert live_beta.status_code == 200
            live_beta_json = live_beta.json()
            assert live_beta_json["sheet"]["spreadsheet_id"] == "1BetaSheet_1234567890"
            assert live_beta_json["sheet"]["service_account_email"] == "svc@lh2-test.iam.gserviceaccount.com"
            assert live_beta_json["progress"]["total_companies"] == 0
            assert live_beta_json["items"] == []

            # Switching back to Alpha restores Alpha's existing row immediately.
            switch_back = await api.post(
                "/api/v1/sources/connect",
                headers=headers,
                json={"sheet_url_or_id": "1AlphaSheet_1234567890", "enqueue_sync": False},
            )
            assert switch_back.status_code == 200
            live_alpha = await api.get("/api/v1/dashboard/live", headers=headers)
            assert live_alpha.status_code == 200
            assert live_alpha.json()["sheet"]["spreadsheet_id"] == "1AlphaSheet_1234567890"
            assert live_alpha.json()["progress"]["total_companies"] == 1
            assert live_alpha.json()["items"][0]["company_name"] == "Alpha Seed"
    finally:
        app.dependency_overrides.clear()


@pytest.mark.asyncio
@pytest.mark.skipif(not TEST_DATABASE_URL, reason="TEST_DATABASE_URL not set")
async def test_dashboard_public_read_with_postgres(db_factory, monkeypatch) -> None:
    public_settings = Settings(
        _env_file=None,
        database_url=TEST_DATABASE_URL,
        admin_api_key="public-test-admin-key",
        dashboard_public_read=True,
        google_sheet_id="1PublicSheet_1234567890",
        ingestion_debounce_seconds=0,
    )
    rows = [
        ["Company ID", "Company", "Website", "Description", "Notes"],
        ["P-001", "Public AI Labs", "publicai.example", "Enterprise AI", "Public test row"],
    ]
    async with db_factory() as session:
        async with session.begin():
            src = DataSource(
                name="Public Sheet",
                provider="google_sheets",
                spreadsheet_id="1PublicSheet_1234567890",
                worksheet_name="Sheet1",
                range_config={"range": "A:E"},
                status="active",
            )
            session.add(src)
            await session.flush()
            await RunRepository().enqueue_request(
                session, source_id=src.id, trigger_type="manual"
            )

    await ReconciliationWorker(
        db_factory,
        worker_id="public-reconcile",
        snapshot_reader=_FakeSnapshotReader(rows, revision="3|t3|"),
        settings=public_settings,
    ).drain()

    class _StubPublicProbe(SheetProbeService):
        async def check_sheet(self, session_factory, settings, *, force=False, **kwargs):
            return {"probe_status": "in_sync", "unchanged_count": 1, "new_count": 0, "modified_count": 0}

    monkeypatch.setattr("app.core.security.get_settings", lambda: public_settings)
    app.dependency_overrides[get_runtime_session_factory] = lambda: db_factory
    app.dependency_overrides[get_runtime_settings] = lambda: public_settings
    app.dependency_overrides[get_probe_service] = lambda: _StubPublicProbe()
    app.dependency_overrides[get_connect_snapshot_reader] = lambda: _FakeSnapshotReader(
        rows, revision="3|t3|"
    )

    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://testserver"
        ) as api:
            # Public GET endpoints succeed without X-Admin-API-Key
            live = await api.get("/api/v1/dashboard/live")
            assert live.status_code == 200
            live_json = live.json()
            assert live_json["public_read"] is True
            assert live_json["progress"]["total_companies"] == 1
            rec_id = live_json["items"][0]["source_record_id"]

            assert (await api.get("/api/v1/dashboard/sheet-status")).status_code == 200
            assert (await api.get("/api/v1/companies")).status_code == 200
            assert (await api.get(f"/api/v1/companies/{rec_id}")).status_code == 200
            assert (await api.get("/api/v1/verdicts")).status_code == 200

            # Admin/write endpoints stay strictly locked without X-Admin-API-Key
            assert (await api.post("/api/v1/pipeline/run", json={})).status_code == 401
            assert (await api.get("/api/v1/sources")).status_code == 401
            assert (
                await api.post(
                    "/api/v1/sources/connect",
                    json={"sheet_url_or_id": "1PublicSheet_1234567890"},
                )
            ).status_code == 401
    finally:
        app.dependency_overrides.clear()
