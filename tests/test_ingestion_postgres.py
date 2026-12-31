import os
import subprocess
import sys
import uuid
from datetime import timedelta
from typing import Any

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
    IngestionRun,
    IngestionSnapshot,
    IntelligenceJob,
    OutboxEvent,
    ReconciliationRequest,
    SourceChannel,
    SourceCheckpoint,
    SourceCompanyRecord,
    StagedCompanyRecord,
    SyncRunItem,
)
from app.modules.ingestion.repositories.run_repository import RunRepository
from app.modules.ingestion.workers.outbox_worker import OutboxWorker
from app.modules.ingestion.workers.reconciliation_worker import ReconciliationWorker
from app.modules.ingestion.workers.safety_scan_worker import SafetyScanWorker

TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL")

pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.skipif(not TEST_DATABASE_URL, reason="TEST_DATABASE_URL not set"),
]


class FakeSnapshotReader:
    def __init__(self, values: list[list[Any]] | Exception, *, revision: str = "rev-1", is_complete: bool = True) -> None:
        self._values = values
        self._revision = revision
        self._is_complete = is_complete

    async def read_snapshot(
        self,
        *,
        spreadsheet_id: str,
        worksheet_name: str,
        range_config: dict[str, Any],
    ) -> RawSnapshot:
        if isinstance(self._values, Exception):
            raise self._values
        now = utc_now()
        snap = parse_sheet_values(
            spreadsheet_id=spreadsheet_id,
            worksheet_name=worksheet_name,
            values=self._values,
            source_revision=self._revision,
            started_read_at=now,
            completed_read_at=now,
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
                    "intelligence_jobs, outbox_events, company_change_history, "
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


async def test_alembic_roundtrip_creates_all_14_tables(db_session_factory) -> None:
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
    )
    run_repo = RunRepository()

    # Run 1: initial 5 companies.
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

    worker1 = ReconciliationWorker(
        db_session_factory,
        worker_id="w1",
        snapshot_reader=FakeSnapshotReader(initial_sheet, revision="rev-1"),
        settings=settings,
    )
    outcome1 = await worker1.run_once()
    assert outcome1 is not None and outcome1.status == "completed"
    assert outcome1.summary is not None
    assert (outcome1.summary.rows_new, outcome1.summary.rows_modified, outcome1.summary.rows_unchanged) == (5, 0, 0)

    outbox_worker = OutboxWorker(db_session_factory, worker_id="ob1", settings=settings)
    assert await outbox_worker.dispatch_batch() == 5
    # Idempotency: re-running produces 0 new jobs.
    assert await outbox_worker.dispatch_batch() == 0

    async with db_session_factory() as session:
        jobs_count = (await session.execute(select(func.count(IntelligenceJob.id)))).scalar_one()
        assert jobs_count == 5

    # Run 2: sorted rows, data change (LH2-002), notes-only change (LH2-004),
    # invalid row (LH2-005 bad URL), missing (LH2-003), new (LH2-006),
    # ambiguous same-domain new row (LH2-007 shares openai.com).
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

    worker2 = ReconciliationWorker(
        db_session_factory,
        worker_id="w2",
        snapshot_reader=FakeSnapshotReader(updated_sheet, revision="rev-2"),
        settings=settings,
    )
    outcome2 = await worker2.run_once()
    assert outcome2 is not None and outcome2.status == "completed"
    s2 = outcome2.summary
    assert s2 is not None
    assert (s2.rows_new, s2.rows_modified, s2.rows_unchanged, s2.rows_missing, s2.rows_invalid) == (2, 2, 1, 1, 1)
    assert s2.deactivated_count == 0

    await outbox_worker.dispatch_batch()

    async with db_session_factory() as session:
        rec_msft = (
            await session.execute(
                select(SourceCompanyRecord).where(SourceCompanyRecord.source_row_id == "LH2-003")
            )
        ).scalar_one()
        assert rec_msft.source_status == "suspected_missing"
        assert rec_msft.consecutive_missing_count == 1

        rec_pplx = (
            await session.execute(
                select(SourceCompanyRecord).where(SourceCompanyRecord.source_row_id == "LH2-005")
            )
        ).scalar_one()
        # Previous valid record preserved despite invalid incoming row.
        assert rec_pplx.source_website == "https://perplexity.ai"
        assert rec_pplx.source_status == "active"

        comp_ventures = (
            await session.execute(select(Company).where(Company.canonical_name == "OpenAI Ventures"))
        ).scalar_one()
        assert comp_ventures.identity_status == "pending"

        # Notes-only update (LH2-004) must NOT create a research intelligence job.
        anthropic_rec = (
            await session.execute(
                select(SourceCompanyRecord).where(SourceCompanyRecord.source_row_id == "LH2-004")
            )
        ).scalar_one()
        anthropic_jobs = (
            await session.execute(
                select(func.count(IntelligenceJob.id)).where(
                    IntelligenceJob.source_record_id == anthropic_rec.id
                )
            )
        ).scalar_one()
        assert anthropic_jobs == 1  # only the initial_research job from Run 1

    # Run 3: second consecutive missing observation deactivates Microsoft (soft delete only).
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

    async with db_session_factory() as session:
        rec_msft = (
            await session.execute(
                select(SourceCompanyRecord).where(SourceCompanyRecord.source_row_id == "LH2-003")
            )
        ).scalar_one()
        assert rec_msft.source_status == "inactive"
        assert rec_msft.consecutive_missing_count == 2
        assert await session.get(Company, rec_msft.company_id) is not None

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
            await session.execute(
                select(SourceCompanyRecord).where(SourceCompanyRecord.source_row_id == "LH2-003")
            )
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

    # Run 5: incomplete / empty snapshot must NOT mark anything missing.
    async with db_session_factory() as session:
        async with session.begin():
            await run_repo.enqueue_request(session, source_id=source.id, trigger_type="scheduled")

    outcome5 = await ReconciliationWorker(
        db_session_factory,
        worker_id="w5",
        snapshot_reader=FakeSnapshotReader(
            [["Company ID", "Company", "Website"]], revision="rev-5"
        ),
        settings=settings,
    ).run_once()
    assert outcome5 is not None and outcome5.summary is not None
    assert outcome5.summary.rows_missing == 0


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
            # Invalid token rejected.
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

            # Sync handshake ignored without creating reconciliation request.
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

            # Valid update accepted, duplicate message deduplicated, burst coalesced into 1 request.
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

    # Transient API failure marks retry_pending and preserves checkpoint.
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


async def test_rerun_flag_lease_recovery_and_unique_constraints(db_session_factory) -> None:
    source = await _seed_source(db_session_factory)
    run_repo = RunRepository()
    settings = Settings(database_url=TEST_DATABASE_URL, ingestion_debounce_seconds=0)

    # Simulate an active running request where a new notification arrives mid-run.
    async with db_session_factory() as session:
        async with session.begin():
            req = await run_repo.enqueue_request(session, source_id=source.id, trigger_type="scheduled")
            claimed = await run_repo.claim_next_request(session, worker_id="stale-worker", lease_seconds=10)
            assert claimed is not None
            await run_repo.enqueue_request(session, source_id=source.id, trigger_type="drive_notification")
            await session.refresh(claimed)
            assert claimed.rerun_requested is True
            # Expire lease to verify recovery.
            claimed.lease_expires_at = utc_now() - timedelta(seconds=5)

    worker = ReconciliationWorker(
        db_session_factory,
        worker_id="recovery-worker",
        snapshot_reader=FakeSnapshotReader([["Company ID", "Company", "Website"], ["LH2-001", "OpenAI", "openai.com"]]),
        settings=settings,
    )
    outcome = await worker.run_once()
    assert outcome is not None and outcome.status == "completed"

    # Because rerun_requested was True, the request re-entered pending cleanly.
    async with db_session_factory() as session:
        req = (await session.execute(select(ReconciliationRequest))).scalar_one()
        assert req.status == "pending"
        assert req.rerun_requested is False

    # Verify DB-level unique constraint on source_company_records.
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

    # Safety scan worker enqueues and purges expired staging rows.
    safety = SafetyScanWorker(db_session_factory, settings=settings)
    assert await safety.enqueue_all_active_sources() == 1
