import os
import subprocess
import sys
import uuid
from datetime import timedelta
from typing import Any, Optional

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from sqlalchemy import func, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings, get_settings
from app.core.security import generate_channel_token, hash_channel_token
from app.database.base import utc_now
from app.database.session import build_async_engine, dispose_engine
from app.integrations.google_sheets.client import TransientGoogleAPIError
from app.integrations.google_sheets.snapshot_reader import RawSnapshot, parse_sheet_values
from app.main import app
from app.models import (
    Company,
    CompanyChangeHistory,
    DataSource,
    IngestionAnomaly,
    IntelligenceJob,
    OutboxEvent,
    ReconciliationRequest,
    SourceChannel,
    SourceCheckpoint,
    SourceCompanyRecord,
)
from app.modules.ingestion.repositories.run_repository import RunRepository
from app.modules.ingestion.services.reconciliation_service import ReconciliationService
from app.modules.ingestion.workers.outbox_worker import OutboxWorker
from app.modules.ingestion.workers.reconciliation_worker import ReconciliationWorker
from app.modules.ingestion.workers.safety_scan_worker import SafetyScanWorker

TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL")

pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.skipif(not TEST_DATABASE_URL, reason="TEST_DATABASE_URL not set"),
]


class FakeSnapshotReader:
    def __init__(
        self,
        values: list[list[Any]] | Exception,
        *,
        revision: Optional[str] = "rev-1",
        is_complete: bool = True,
        consistency_status: Optional[str] = None,
    ) -> None:
        self._values = values
        self._revision = revision
        self._is_complete = is_complete
        self._consistency_status = consistency_status

    async def read_snapshot(
        self,
        *,
        spreadsheet_id: str,
        worksheet_name: str,
        range_config: dict[str, Any],
        column_mapping: Optional[dict[str, str]] = None,
        required_columns: Optional[list[str]] = None,
    ) -> RawSnapshot:
        if isinstance(self._values, Exception):
            raise self._values
        now = utc_now()
        snap = parse_sheet_values(
            spreadsheet_id=spreadsheet_id,
            worksheet_name=worksheet_name,
            values=self._values,
            source_revision=self._revision,
            source_revision_before=self._revision,
            source_revision_after=self._revision,
            consistency_status=self._consistency_status,
            started_read_at=now,
            completed_read_at=now,
            column_mapping=column_mapping,
            required_columns=required_columns,
        )
        if not self._is_complete:
            return RawSnapshot(**{**snap.__dict__, "is_complete": False})
        return snap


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
    _run_alembic("downgrade", "base")
    _run_alembic("upgrade", "head")


@pytest_asyncio.fixture(scope="function")
async def db_session_factory(_migrated_schema):
    engine = build_async_engine(TEST_DATABASE_URL or "", pool_size=4, max_overflow=4)
    factory = async_sessionmaker(bind=engine, class_=AsyncSession, expire_on_commit=False)
    try:
        yield factory
    finally:
        await engine.dispose()
        await dispose_engine()


@pytest_asyncio.fixture(autouse=True)
async def _clean_tables(db_session_factory):
    yield
    async with db_session_factory() as session:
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


async def _seed_source(factory) -> DataSource:
    async with factory() as session:
        async with session.begin():
            source = DataSource(
                name="LH2 Company Input",
                provider="google_sheets",
                spreadsheet_id=f"sheet-{uuid.uuid4()}",
                worksheet_name="Sheet1",
                range_config={"range": "A:E"},
                status="active",
            )
            session.add(source)
            await session.flush()
            return source


async def test_alembic_roundtrip_creates_all_25_tables(db_session_factory) -> None:
    expected = {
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
        "signal_tasks",
        "evidence_records",
        "verdicts",
        "verdict_evidence",
        "sheet_sync_logs",
        "target_profiles",
        "target_profile_versions",
        "batches",
        "stage_runs",
    }
    async with db_session_factory() as session:
        result = await session.execute(
            text(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema = 'public' AND table_name != 'alembic_version'"
            )
        )
        assert set(result.scalars().all()) == expected


async def test_full_lifecycle_reconciliation_outbox_and_deletion_policy(db_session_factory) -> None:
    source = await _seed_source(db_session_factory)
    settings = Settings(
        database_url=TEST_DATABASE_URL,
        ingestion_debounce_seconds=0,
        ingestion_missing_confirmation_threshold=2,
        ingestion_allow_empty_snapshot_deletions=False,
        intelligence_target_profile_version=1,
    )
    run_repo = RunRepository()

    initial_sheet = [
        ["Company ID", "Company", "Website", "Description", "Notes"],
        ["LH2-001", "OpenAI", "openai.com", "Frontier AI", "AI lab"],
        ["LH2-002", "Google", "google.com", "Tech", "Search"],
        ["LH2-003", "Microsoft", "microsoft.com", "Enterprise", "Cloud"],
        ["LH2-004", "Anthropic", "anthropic.com", "Safety AI", "AI research"],
        ["LH2-005", "Perplexity", "perplexity.ai", "Answer engine", "Search AI"],
    ]
    async with db_session_factory() as session:
        async with session.begin():
            await run_repo.enqueue_request(session, source_id=source.id, trigger_type="scheduled")

    outcome1 = await ReconciliationWorker(
        db_session_factory,
        worker_id="w1",
        snapshot_reader=FakeSnapshotReader(initial_sheet, revision="rev-1"),
        settings=settings,
    ).run_once()
    assert outcome1 is not None and outcome1.status == "completed"
    assert outcome1.summary is not None
    assert (outcome1.summary.rows_new, outcome1.summary.rows_modified, outcome1.summary.rows_unchanged) == (5, 0, 0)

    outbox_worker = OutboxWorker(db_session_factory, worker_id="ob1", settings=settings)
    assert await outbox_worker.dispatch_batch() == 5
    assert await outbox_worker.dispatch_batch() == 0

    async with db_session_factory() as session:
        statuses = (await session.execute(select(OutboxEvent.status))).scalars().all()
        assert all(s == "dispatched" for s in statuses)
        jobs = (await session.execute(select(IntelligenceJob))).scalars().all()
        assert len(jobs) == 5
        assert all("research_input_hash:" in j.idempotency_key and "profile_version:1" in j.idempotency_key for j in jobs)
        assert all(j.input_hash and j.profile_version == 1 for j in jobs)

    # Run 2: sorted rows, data change (LH2-002), notes-only change (LH2-004),
    # invalid row (LH2-005), missing (LH2-003), new (LH2-006), ambiguous domain (LH2-007).
    updated_sheet = [
        ["Company ID", "Company", "Website", "Description", "Notes"],
        ["LH2-006", "Mistral AI", "mistral.ai", "Open models", "Europe"],
        ["LH2-004", "Anthropic", "anthropic.com", "Safety AI", "Updated notes only"],
        ["LH2-005", "Perplexity", "not a url", "Answer engine", "Search AI"],
        ["LH2-002", "Google DeepMind", "deepmind.google", "Tech", "Search"],
        ["LH2-001", "OpenAI", "https://openai.com/", "Frontier AI", "AI lab"],
        ["LH2-007", "OpenAI Ventures", "openai.com", "Ventures", "Shared domain"],
    ]
    async with db_session_factory() as session:
        async with session.begin():
            await run_repo.enqueue_request(session, source_id=source.id, trigger_type="drive_notification")

    outcome2 = await ReconciliationWorker(
        db_session_factory,
        worker_id="w2",
        snapshot_reader=FakeSnapshotReader(updated_sheet, revision="rev-2"),
        settings=settings,
    ).run_once()
    assert outcome2 is not None and outcome2.status == "completed"
    s2 = outcome2.summary
    assert s2 is not None
    assert (s2.rows_new, s2.rows_modified, s2.rows_unchanged, s2.rows_missing, s2.rows_invalid) == (2, 2, 1, 1, 1)
    assert s2.deactivated_count == 0

    await outbox_worker.dispatch_batch()

    async with db_session_factory() as session:
        rec_msft = (
            await session.execute(select(SourceCompanyRecord).where(SourceCompanyRecord.source_row_id == "LH2-003"))
        ).scalar_one()
        assert rec_msft.source_status == "suspected_missing"
        assert rec_msft.consecutive_missing_count == 1

        rec_pplx = (
            await session.execute(select(SourceCompanyRecord).where(SourceCompanyRecord.source_row_id == "LH2-005"))
        ).scalar_one()
        assert rec_pplx.source_website == "https://perplexity.ai"
        assert rec_pplx.source_status == "active"

        comp_ventures = (
            await session.execute(select(Company).where(Company.canonical_name == "OpenAI Ventures"))
        ).scalar_one()
        assert comp_ventures.identity_status == "pending"

        anthropic_rec = (
            await session.execute(select(SourceCompanyRecord).where(SourceCompanyRecord.source_row_id == "LH2-004"))
        ).scalar_one()
        anthropic_jobs = (
            await session.execute(
                select(func.count(IntelligenceJob.id)).where(
                    IntelligenceJob.source_record_id == anthropic_rec.id
                )
            )
        ).scalar_one()
        assert anthropic_jobs == 1

    # Run 3: second consecutive missing deactivates Microsoft.
    async with db_session_factory() as session:
        async with session.begin():
            await run_repo.enqueue_request(session, source_id=source.id, trigger_type="scheduled")

    outcome3 = await ReconciliationWorker(
        db_session_factory,
        worker_id="w3",
        snapshot_reader=FakeSnapshotReader(updated_sheet, revision="rev-3"),
        settings=settings,
    ).run_once()
    assert outcome3 is not None and outcome3.summary is not None
    assert outcome3.summary.deactivated_count == 1

    # Run 4: Microsoft returns -> reactivated cleanly.
    reappearing_sheet = updated_sheet + [
        ["LH2-003", "Microsoft", "microsoft.com", "Enterprise", "Cloud"]
    ]
    async with db_session_factory() as session:
        async with session.begin():
            await run_repo.enqueue_request(session, source_id=source.id, trigger_type="scheduled")

    outcome4 = await ReconciliationWorker(
        db_session_factory,
        worker_id="w4",
        snapshot_reader=FakeSnapshotReader(reappearing_sheet, revision="rev-4"),
        settings=settings,
    ).run_once()
    assert outcome4 is not None and outcome4.status == "completed"

    async with db_session_factory() as session:
        rec_msft = (
            await session.execute(select(SourceCompanyRecord).where(SourceCompanyRecord.source_row_id == "LH2-003"))
        ).scalar_one()
        assert rec_msft.source_status == "active"
        assert rec_msft.consecutive_missing_count == 0
        reactivated_events = (
            await session.execute(
                select(CompanyChangeHistory).where(
                    CompanyChangeHistory.source_record_id == rec_msft.id,
                    CompanyChangeHistory.change_type == "reactivated",
                )
            )
        ).scalars().all()
        assert len(reactivated_events) == 1


async def test_schema_drift_and_row_drop_anomaly_hold_deletions(db_session_factory, monkeypatch) -> None:
    source = await _seed_source(db_session_factory)
    settings = Settings(
        database_url=TEST_DATABASE_URL,
        ingestion_debounce_seconds=0,
        ingestion_min_rows_for_drop_anomaly=5,
        ingestion_max_missing_drop_ratio=0.5,
    )
    run_repo = RunRepository()

    rows_10 = [["Company ID", "Company", "Website"]] + [
        [f"LH2-{i:03d}", f"Company {i}", f"company{i}.com"] for i in range(1, 11)
    ]
    async with db_session_factory() as session:
        async with session.begin():
            await run_repo.enqueue_request(session, source_id=source.id, trigger_type="scheduled")
    await ReconciliationWorker(
        db_session_factory,
        worker_id="s1",
        snapshot_reader=FakeSnapshotReader(rows_10, revision="r1"),
        settings=settings,
    ).run_once()

    # Large drop (10 -> 2 rows + 1 brand new company): must hold deletions, add new company, record anomaly.
    shrunk_sheet = [
        ["Company ID", "Company", "Website"],
        ["LH2-001", "Company 1", "company1.com"],
        ["LH2-099", "New Safe Co", "newsafe.ai"],
    ]
    async with db_session_factory() as session:
        async with session.begin():
            await run_repo.enqueue_request(session, source_id=source.id, trigger_type="scheduled")
    drop_outcome = await ReconciliationWorker(
        db_session_factory,
        worker_id="s2",
        snapshot_reader=FakeSnapshotReader(shrunk_sheet, revision="r2"),
        settings=settings,
    ).run_once()
    assert drop_outcome is not None and drop_outcome.summary is not None
    assert drop_outcome.summary.deletions_held is True
    assert drop_outcome.summary.rows_new == 1
    assert drop_outcome.summary.deactivated_count == 0

    async with db_session_factory() as session:
        c2 = (
            await session.execute(select(SourceCompanyRecord).where(SourceCompanyRecord.source_row_id == "LH2-002"))
        ).scalar_one()
        assert c2.source_status == "active"
        assert c2.consecutive_missing_count == 0
        anomalies = (await session.execute(select(IngestionAnomaly))).scalars().all()
        assert any(a.anomaly_type == "row_count_drop" for a in anomalies)
        anomaly_id = anomalies[0].id

    # Review anomaly via admin API.
    monkeypatch.setenv("DATABASE_URL", TEST_DATABASE_URL or "")
    monkeypatch.setenv("ADMIN_API_KEY", "test-secret")
    get_settings.cache_clear()
    await dispose_engine()
    try:
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
            listed = await ac.get(
                f"/api/v1/ingestion/sources/{source.id}/anomalies?status=open",
                headers={"X-Admin-API-Key": "test-secret"},
            )
            assert listed.status_code == 200
            assert len(listed.json()) >= 1
            reviewed = await ac.post(
                f"/api/v1/ingestion/anomalies/{anomaly_id}/review",
                headers={"X-Admin-API-Key": "test-secret"},
                json={"status": "reviewed", "reviewed_by": "ops@lh2.ai"},
            )
            assert reviewed.status_code == 200
            assert reviewed.json()["status"] == "reviewed"
    finally:
        await dispose_engine()
        get_settings.cache_clear()

    # Compatible extra column: allowed with warning anomaly.
    extra_col_sheet = [
        ["Company ID", "Company", "Website", "Unexpected Column"],
        ["LH2-001", "Company 1", "company1.com", "val"],
    ]
    async with db_session_factory() as session:
        async with session.begin():
            await run_repo.enqueue_request(session, source_id=source.id, trigger_type="scheduled")
    compat_outcome = await ReconciliationWorker(
        db_session_factory,
        worker_id="s3",
        snapshot_reader=FakeSnapshotReader(extra_col_sheet, revision="3|t3|"),
        settings=settings,
    ).run_once()
    assert compat_outcome is not None and compat_outcome.status == "completed"

    # Breaking schema change (missing required 'website' column): blocked with critical anomaly.
    breaking_sheet = [
        ["Company ID", "Company"],
        ["LH2-001", "Company 1"],
    ]
    async with db_session_factory() as session:
        async with session.begin():
            await run_repo.enqueue_request(session, source_id=source.id, trigger_type="scheduled")
    drift_outcome = await ReconciliationWorker(
        db_session_factory,
        worker_id="s4",
        snapshot_reader=FakeSnapshotReader(breaking_sheet, revision="4|t4|"),
        settings=settings,
    ).run_once()
    assert drift_outcome is not None and drift_outcome.status == "failed"

    async with db_session_factory() as session:
        schema_anomalies = (
            await session.execute(
                select(IngestionAnomaly).where(IngestionAnomaly.anomaly_type == "schema_change")
            )
        ).scalars().all()
        assert {"warning", "critical"} <= {a.severity for a in schema_anomalies}


async def test_api_failure_retries_without_deleting_and_webhook_debounce(db_session_factory, monkeypatch) -> None:
    source = await _seed_source(db_session_factory)
    raw_token = generate_channel_token()
    async with db_session_factory() as session:
        async with session.begin():
            session.add(
                SourceChannel(
                    source_id=source.id,
                    channel_id="chan-1",
                    resource_id="res-1",
                    channel_token_hash=hash_channel_token(raw_token),
                    expires_at=utc_now() + timedelta(days=1),
                    status="active",
                )
            )

    monkeypatch.setenv("DATABASE_URL", TEST_DATABASE_URL or "")
    monkeypatch.setenv("INGESTION_DEBOUNCE_SECONDS", "5")
    get_settings.cache_clear()
    await dispose_engine()

    try:
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
            bad = await ac.post(
                "/api/v1/ingestion/notifications/google-drive",
                headers={
                    "X-Goog-Channel-ID": "chan-1",
                    "X-Goog-Resource-ID": "res-1",
                    "X-Goog-Resource-State": "update",
                    "X-Goog-Channel-Token": "wrong",
                    "X-Goog-Message-Number": "1",
                },
            )
            assert bad.status_code == 403

            sync = await ac.post(
                "/api/v1/ingestion/notifications/google-drive",
                headers={
                    "X-Goog-Channel-ID": "chan-1",
                    "X-Goog-Resource-ID": "res-1",
                    "X-Goog-Resource-State": "sync",
                    "X-Goog-Channel-Token": raw_token,
                    "X-Goog-Message-Number": "1",
                },
            )
            assert sync.status_code == 202
            assert sync.json()["outcome"] == "ignored_sync"

            r1 = await ac.post(
                "/api/v1/ingestion/notifications/google-drive",
                headers={
                    "X-Goog-Channel-ID": "chan-1",
                    "X-Goog-Resource-ID": "res-1",
                    "X-Goog-Resource-State": "update",
                    "X-Goog-Channel-Token": raw_token,
                    "X-Goog-Message-Number": "2",
                },
            )
            r_dup = await ac.post(
                "/api/v1/ingestion/notifications/google-drive",
                headers={
                    "X-Goog-Channel-ID": "chan-1",
                    "X-Goog-Resource-ID": "res-1",
                    "X-Goog-Resource-State": "update",
                    "X-Goog-Channel-Token": raw_token,
                    "X-Goog-Message-Number": "2",
                },
            )
            r3 = await ac.post(
                "/api/v1/ingestion/notifications/google-drive",
                headers={
                    "X-Goog-Channel-ID": "chan-1",
                    "X-Goog-Resource-ID": "res-1",
                    "X-Goog-Resource-State": "update",
                    "X-Goog-Channel-Token": raw_token,
                    "X-Goog-Message-Number": "3",
                },
            )
            assert r1.json()["outcome"] == "accepted"
            assert r_dup.json()["outcome"] == "duplicate"
            assert r3.json()["request_id"] == r1.json()["request_id"]
    finally:
        await dispose_engine()
        get_settings.cache_clear()

    settings = Settings(database_url=TEST_DATABASE_URL, ingestion_debounce_seconds=0)
    async with db_session_factory() as session:
        async with session.begin():
            req = (await session.execute(select(ReconciliationRequest))).scalar_one()
            req.available_at = utc_now() - timedelta(seconds=1)

    fail_outcome = await ReconciliationWorker(
        db_session_factory,
        worker_id="wf",
        snapshot_reader=FakeSnapshotReader(TransientGoogleAPIError("429 quota", retry_after_seconds=15)),
        settings=settings,
    ).run_once()
    assert fail_outcome is not None and fail_outcome.status == "retry_pending"

    async with db_session_factory() as session:
        cp = await session.get(SourceCheckpoint, source.id)
        assert cp is None
        req = (await session.execute(select(ReconciliationRequest))).scalar_one()
        assert req.status == "retry"
        assert req.attempt_count == 1


async def test_fencing_generation_rerun_and_unique_constraints(db_session_factory) -> None:
    source = await _seed_source(db_session_factory)
    run_repo = RunRepository()
    settings = Settings(database_url=TEST_DATABASE_URL, ingestion_debounce_seconds=0)

    # Worker A claims generation 1, then lease expires and Worker B (even with same worker_id!) claims generation 2.
    async with db_session_factory() as session:
        async with session.begin():
            await run_repo.enqueue_request(session, source_id=source.id, trigger_type="scheduled")
            stale_claim = await run_repo.claim_next_request(session, worker_id="same-id", lease_seconds=10)
            assert stale_claim is not None and stale_claim.lease_generation == 1
            await run_repo.enqueue_request(session, source_id=source.id, trigger_type="drive_notification")
            stale_claim.lease_expires_at = utc_now() - timedelta(seconds=5)
            await session.flush()
            # Detach stale snapshot before reclaiming.
            session.expunge(stale_claim)

    async with db_session_factory() as session:
        async with session.begin():
            newer_claim = await run_repo.claim_next_request(session, worker_id="same-id", lease_seconds=60)
            assert newer_claim is not None and newer_claim.lease_generation == 2
            assert newer_claim.rerun_requested is True

    # Stale generation 1 attempt MUST be rejected by fencing token check.
    svc = ReconciliationService(
        db_session_factory,
        snapshot_reader=FakeSnapshotReader([["Company ID", "Company", "Website"], ["LH2-001", "OpenAI", "openai.com"]]),
        settings=settings,
    )
    stale_outcome = await svc.process_request(stale_claim, worker_id="same-id")
    assert stale_outcome.status == "skipped_locked"

    # Active generation 2 succeeds and increments request.generation on rerun.
    ok_outcome = await svc.process_request(newer_claim, worker_id="same-id")
    assert ok_outcome.status == "completed"

    async with db_session_factory() as session:
        req = (await session.execute(select(ReconciliationRequest))).scalar_one()
        assert req.status == "pending"
        assert req.rerun_requested is False
        assert req.generation == 2

    # Unique constraint on source_company_records.
    async with db_session_factory() as session:
        with pytest.raises(IntegrityError):
            async with session.begin():
                session.add(
                    SourceCompanyRecord(
                        source_id=source.id,
                        source_row_id="LH2-001",
                        source_company_name="Dup",
                        source_website="https://dup.com",
                        company_data_hash="a" * 64,
                        metadata_hash="b" * 64,
                    )
                )

    safety = SafetyScanWorker(db_session_factory, settings=settings)
    assert await safety.enqueue_all_active_sources() == 1
