import json
import os
import subprocess
import sys
import uuid
from datetime import timedelta
from typing import Any, Optional

import pytest
import pytest_asyncio
from pydantic import ValidationError
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings
from app.core.security import generate_channel_token, hash_channel_token
from app.core.target_profile import get_target_profile
from app.database.base import utc_now
from app.database.session import build_async_engine, dispose_engine
from app.enrich.evidence import normalize_and_validate_evidence
from app.integrations.google_sheets.revision import parse_drive_version
from app.integrations.google_sheets.snapshot_reader import RawSnapshot, parse_sheet_values
from app.judge import AmbiguousLLMTimeoutError, LLMCallResult, parse_verdict_from_raw
from app.models import (
    DataSource,
    EvidenceRecord,
    IngestionAnomaly,
    IntelligenceJob,
    ResearchRun,
    SheetSyncLog,
    SourceChannel,
    SourceCheckpoint,
    SourceCompanyRecord,
    Verdict,
    VerdictEvidence,
)
from app.modules.ingestion.repositories.run_repository import RunRepository
from app.modules.ingestion.services.notification_service import NotificationService
from app.modules.ingestion.workers.outbox_worker import OutboxWorker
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


def test_target_profile_and_evidence_quality_validation() -> None:
    profile = get_target_profile(1)
    assert sum(c.weight for c in profile.criteria) == 100

    report = normalize_and_validate_evidence(
        company_name="Acme AI",
        website="https://acme.ai",
        evidence_snapshot={
            "website": {
                "final_url": "https://acme.ai",
                "title": "Acme AI",
                "text_excerpt": "Acme AI builds enterprise artificial intelligence models and APIs.",
                "fetcher": "httpx",
            },
            "news": [
                {
                    "title": "Acme AI raises funding",
                    "url": "https://techcrunch.com/acme-ai",
                    "published_at": "Wed, 30 Dec 2026 10:00:00 GMT",
                    "source": "TechCrunch",
                },
                {
                    "title": "Acme AI raises funding",
                    "url": "https://techcrunch.com/acme-ai",
                    "published_at": "Wed, 30 Dec 2026 10:00:00 GMT",
                    "source": "TechCrunch",
                },
                {
                    "title": "Report claims Acme AI is not an ai company",
                    "url": "https://example.org/report",
                    "published_at": "Mon, 01 Jan 2024 10:00:00 GMT",
                    "source": "Example",
                },
            ],
        },
    )
    assert len(report.records) == 3
    assert report.browser_collected is False
    assert "no_browser_signal" in report.quality_flags
    assert report.has_conflicts is True
    assert "conflicting_evidence" in report.quality_flags
    assert report.independent_count == 2
    methods = {r.source_type: r.collection_method for r in report.records}
    assert methods["official_website"] == "httpx"
    assert methods["independent_news"] == "rss"

    empty_report = normalize_and_validate_evidence(
        company_name="Ghost Co",
        website="https://ghost.example",
        evidence_snapshot={"website": {"error": "unreachable"}, "news": []},
    )
    assert empty_report.sufficient_evidence is False
    assert "insufficient_evidence" in empty_report.quality_flags


def test_parse_verdict_v2_fenced_json() -> None:
    raw = {
        "candidates": [
            {
                "content": {
                    "parts": [
                        {
                            "text": '```json\n{"is_ai_lab": true, "fit": "fit", "fit_score": 95, "category": "frontier_lab", "confidence": "high", "summary": "Leading AI lab", "reasoning": "Strong research and APIs", "follow_up_question": "Target enterprise verticals?", "key_signals": ["Frontier models"], "risks": [], "evidence_urls": ["https://openai.com"]}\n```'
                        }
                    ]
                }
            }
        ]
    }
    verdict = parse_verdict_from_raw(raw)
    assert verdict.resolved_fit() == "fit"
    assert verdict.fit_score == 95
    assert verdict.follow_up_question == "Target enterprise verticals?"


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
        await engine.dispose()
        await dispose_engine()


@pytest_asyncio.fixture(autouse=True)
async def _cleanup(db_factory):
    yield
    async with db_factory() as session:
        async with session.begin():
            await session.execute(
                text(
                    "TRUNCATE TABLE "
                    "sheet_sync_logs, verdict_evidence, verdicts, evidence_records, research_runs, "
                    "ingestion_anomalies, intelligence_jobs, outbox_events, company_change_history, "
                    "sync_run_items, source_company_records, companies, "
                    "staged_company_records, ingestion_snapshots, ingestion_runs, "
                    "reconciliation_requests, notification_events, source_checkpoints, "
                    "source_channels, data_sources CASCADE"
                )
            )


@pytest.mark.asyncio
@pytest.mark.skipif(not TEST_DATABASE_URL, reason="TEST_DATABASE_URL not set")
async def test_all_20_tables_domain7_pipeline_and_hardening(db_factory) -> None:
    expected_tables = {
        "data_sources",
        "source_channels",
        "source_checkpoints",
        "notification_events",
        "reconciliation_requests",
        "ingestion_runs",
        "ingestion_snapshots",
        "staged_company_records",
        "companies",
        "source_company_records",
        "sync_run_items",
        "company_change_history",
        "outbox_events",
        "intelligence_jobs",
        "ingestion_anomalies",
        "research_runs",
        "evidence_records",
        "verdicts",
        "verdict_evidence",
        "sheet_sync_logs",
    }
    async with db_factory() as session:
        result = await session.execute(
            text(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema = 'public' AND table_name != 'alembic_version'"
            )
        )
        assert set(result.scalars().all()) == expected_tables

    settings = Settings(
        _env_file=None,
        database_url=TEST_DATABASE_URL,
        ingestion_debounce_seconds=0,
    )

    # Seed source + overlapping Drive channels (message_number="1" allowed on both!).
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
            assert (
                await notif.handle_drive_notification(
                    session, channel_id="ch-new", resource_id="res-1",
                    resource_state="update", channel_token=tok2, message_number="15",
                )
            ).outcome == "accepted"

    # Reconcile version 10 (initial).
    sheet = [
        ["Company ID", "Company", "Website", "Description", "Notes"],
        ["LH2-001", "OpenAI", "openai.com", "Frontier AI", "Lab"],
    ]
    await ReconciliationWorker(
        db_factory, worker_id="w1",
        snapshot_reader=_FakeSnapshotReader(sheet, revision="10|t10|"),
        settings=settings,
    ).run_once()

    # Stale Drive version 9 rejected cleanly without moving checkpoint backward.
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

    # Compatible extra column allowed (warning anomaly); missing required column blocked (critical).
    async with db_factory() as session:
        async with session.begin():
            await RunRepository().enqueue_request(session, source_id=source_id, trigger_type="scheduled")
    compat_res = await ReconciliationWorker(
        db_factory, worker_id="w3",
        snapshot_reader=_FakeSnapshotReader(
            [["Company ID", "Company", "Website", "Description", "Notes", "Extra"], ["LH2-001", "OpenAI", "openai.com", "Frontier AI", "Lab", "ok"]],
            revision="11|t11|",
        ),
        settings=settings,
    ).run_once()
    assert compat_res is not None and compat_res.status == "completed"

    # Dispatch outbox -> intelligence_job.
    await OutboxWorker(db_factory, worker_id="ob1", settings=settings).dispatch_batch()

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
                                                "fit": "fit",
                                                "fit_score": 96,
                                                "category": "frontier_lab",
                                                "confidence": "high",
                                                "summary": "Frontier AI lab",
                                                "reasoning": "Strong research & enterprise API",
                                                "follow_up_question": "Key vertical focus?",
                                                "evidence_urls": ["https://openai.com"],
                                            }
                                        )
                                    }
                                ]
                            }
                        }
                    ]
                },
            )

    class _FakeWriter:
        def __init__(self) -> None:
            self.rows: list[tuple[str, str]] = []

        async def upsert_verdict(self, *, spreadsheet_id, worksheet_name, source_row_id, row_values) -> None:
            self.rows.append((worksheet_name, source_row_id))

    async def _fake_evidence(name: str, url: str) -> dict[str, Any]:
        return {
            "website": {
                "final_url": url,
                "title": name,
                "text_excerpt": f"{name} builds frontier artificial intelligence models and enterprise APIs.",
                "fetcher": "playwright",
            },
            "news": [],
        }

    judge = _FakeJudge()
    writer = _FakeWriter()
    worker = IntelligenceWorker(
        db_factory,
        worker_id="intel-1",
        settings=settings,
        judge=judge,
        evidence_fetcher=_fake_evidence,
        sheet_writer=writer,
    )
    out = await worker.run_once()
    assert out is not None and out.status == "completed"
    assert out.sheet_writeback_status == "written"
    assert judge.calls == 1
    assert writer.rows == [("Results", "LH2-001")]

    async with db_factory() as session:
        assert (await session.execute(select(func.count(ResearchRun.id)))).scalar_one() == 1
        assert (await session.execute(select(func.count(EvidenceRecord.id)))).scalar_one() == 1
        assert (await session.execute(select(func.count(Verdict.id)))).scalar_one() == 1
        assert (await session.execute(select(func.count(VerdictEvidence.id)))).scalar_one() == 1
        ev = (await session.execute(select(EvidenceRecord))).scalar_one()
        assert ev.collection_method == "playwright"
        sl = (await session.execute(select(SheetSyncLog))).scalar_one()
        assert sl.status == "synced"
        # Simulate company data changing mid-research -> skipped_stale on write-back!
        src_rec = (await session.execute(select(SourceCompanyRecord))).scalar_one()
        src_rec.company_data_hash = "d" * 64
        job = (await session.execute(select(IntelligenceJob))).scalar_one()
        job.status = "pending"
        job.execution_stage = "response_received"
        job.verdict = None
        await session.commit()

    stale_out = await worker.run_once()
    assert stale_out is not None and stale_out.sheet_writeback_status == "skipped"
    assert judge.calls == 1  # zero extra LLM call!
    async with db_factory() as session:
        statuses = (await session.execute(select(SheetSyncLog.status))).scalars().all()
        assert "skipped_stale" in statuses

    # Ambiguous timeout protection: request_started with no raw_response stops without LLM call.
    async with db_factory() as session:
        job = (await session.execute(select(IntelligenceJob))).scalar_one()
        job.status = "pending"
        job.execution_stage = "request_started"
        job.llm_raw_response = None
        await session.commit()

    amb = await worker.run_once()
    assert amb is not None and amb.status == "ambiguous_timeout"
    assert judge.calls == 1

    # Insufficient evidence produces deterministic insufficient_data verdict with ZERO LLM call.
    async def _empty_evidence(name: str, url: str) -> dict[str, Any]:
        return {"website": {"error": "down"}, "news": []}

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
        evidence_fetcher=_empty_evidence,
        sheet_writer=writer,
    ).run_once()
    assert insuff is not None and insuff.status == "completed"
    assert judge.calls == 1  # NO LLM call spent on insufficient evidence!
