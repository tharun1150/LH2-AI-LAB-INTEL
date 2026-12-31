from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from googleapiclient.errors import HttpError

from app.core.security import generate_channel_token, hash_channel_token, verify_channel_token
from app.database.session import normalize_database_url
from app.integrations.google_sheets.client import (
    PermanentGoogleAPIError,
    SnapshotConsistencyError,
    SnapshotSchemaError,
    call_with_retry,
)
from app.integrations.google_sheets.snapshot_reader import (
    GoogleSheetsSnapshotReader,
    RawSnapshotRow,
    parse_sheet_values,
)
from app.integrations.google_sheets.revision import DriveRevisionMarker
from app.modules.ingestion.services.anomaly_service import evaluate_snapshot_anomalies
from app.modules.ingestion.services.deletion_service import (
    can_evaluate_deletions,
    evaluate_missing_observation,
)
from app.modules.ingestion.services.fingerprint_service import (
    compute_company_data_hash,
    compute_metadata_hash,
)
from app.modules.ingestion.services.normalisation_service import (
    extract_domain,
    normalize_company_name,
    normalize_website,
)
from app.modules.ingestion.services.validation_service import validate_and_prepare_rows


def test_normalize_database_url_neon_ssl_and_channel_binding() -> None:
    raw = (
        "postgresql://user:pass@ep-example.aws.neon.tech/neondb"
        "?sslmode=require&channel_binding=require&application_name=lh2"
    )
    url, connect_args = normalize_database_url(raw)
    assert url.startswith("postgresql+asyncpg://user:pass@")
    assert "sslmode=" not in url
    assert "channel_binding=" not in url
    assert "application_name=lh2" in url
    assert "ssl" in connect_args


def test_normalize_database_url_postgres_scheme_and_disable_ssl() -> None:
    url, connect_args = normalize_database_url("postgres://u:p@localhost:5432/db?sslmode=disable")
    assert url == "postgresql+asyncpg://u:p@localhost:5432/db"
    assert connect_args == {"ssl": False}


def test_normalisation_preserves_company_casing_and_normalises_url() -> None:
    assert normalize_company_name("  OpenAI  ") == "OpenAI"
    assert normalize_company_name("openAI") != normalize_company_name("OpenAI")
    assert normalize_website("HTTPS://OPENAI.COM/") == "https://openai.com"
    assert normalize_website("openai.com") == "https://openai.com"
    assert normalize_website("https://www.DeepMind.Google/research/") == "https://www.deepmind.google/research"
    assert extract_domain("https://www.openai.com") == "openai.com"


def test_fingerprints_separate_company_data_from_metadata() -> None:
    h1 = compute_company_data_hash(company_name="OpenAI", website="https://openai.com")
    h2 = compute_company_data_hash(company_name="OpenAI", website="https://openai.com")
    h3 = compute_company_data_hash(company_name="OpenAI Inc", website="https://openai.com")
    m1 = compute_metadata_hash(description="Lab", notes="AI company")
    m2 = compute_metadata_hash(description="Lab", notes="Enterprise AI company")
    assert h1 == h2
    assert h1 != h3
    assert m1 != m2


def test_row_level_validation_and_duplicate_id_protection() -> None:
    rows = (
        RawSnapshotRow(2, {"source_row_id": "LH2-001", "company_name": " OpenAI ", "website": "HTTPS://OPENAI.COM/", "notes": "AI"}),
        RawSnapshotRow(3, {"source_row_id": "LH2-003", "company_name": "Microsoft", "website": "Invalid URL"}),
        RawSnapshotRow(4, {"source_row_id": "LH2-004", "company_name": "", "website": "anthropic.com"}),
        RawSnapshotRow(5, {"source_row_id": "", "company_name": "Ghost", "website": "ghost.ai"}),
        RawSnapshotRow(6, {"source_row_id": "LH2-DUP", "company_name": "First", "website": "first.ai"}),
        RawSnapshotRow(7, {"source_row_id": "LH2-DUP", "company_name": "Second", "website": "second.ai"}),
    )
    prepared = validate_and_prepare_rows(rows)
    by_id = {r.source_row_id: r for r in prepared}

    assert by_id["LH2-001"].validation_status == "valid"
    assert by_id["LH2-001"].normalized_data["website"] == "https://openai.com"
    assert by_id["LH2-003"].validation_status == "invalid"
    assert by_id["LH2-003"].validation_errors[0]["code"] == "invalid_website"
    assert by_id["LH2-004"].validation_status == "invalid"
    assert by_id["LH2-004"].validation_errors[0]["code"] == "missing_company_name"
    assert by_id["__invalid_row_5"].validation_status == "invalid"
    assert by_id["LH2-DUP"].validation_status == "invalid"
    assert by_id["LH2-DUP"].validation_errors[0]["code"] == "duplicate_source_row_id"
    assert len(by_id["LH2-DUP"].raw_data["occurrences"]) == 2


def test_parse_sheet_values_validates_headers_and_skips_blank_rows() -> None:
    now = datetime.now(timezone.utc)
    snap = parse_sheet_values(
        spreadsheet_id="sheet-1",
        worksheet_name="Sheet1",
        values=[
            ["Company ID", "Company", "Website", "Notes"],
            ["LH2-001", "OpenAI", "openai.com", "AI"],
            ["", "", "", ""],
            ["LH2-002", "Anthropic", "anthropic.com"],
        ],
        source_revision="v1",
        started_read_at=now,
        completed_read_at=now,
    )
    assert snap.is_complete is True
    assert len(snap.rows) == 2
    assert snap.rows[1].row_number == 4
    assert snap.rows[1].raw_data["notes"] == ""

    with pytest.raises(SnapshotSchemaError):
        parse_sheet_values(
            spreadsheet_id="sheet-1",
            worksheet_name="Sheet1",
            values=[["Company", "Website"], ["OpenAI", "openai.com"]],
            source_revision="v1",
            started_read_at=now,
            completed_read_at=now,
        )


def test_call_with_retry_respects_retry_after_and_permanent_errors() -> None:
    def make_http_error(status: int, retry_after: str | None = None) -> HttpError:
        headers = {"status": str(status)}
        if retry_after is not None:
            headers["retry-after"] = retry_after
        return HttpError(
            resp=SimpleNamespace(status=status, reason="err", get=headers.get),
            content=b"err",
        )

    sleeps: list[float] = []
    calls = {"n": 0}

    def flaky() -> str:
        calls["n"] += 1
        if calls["n"] == 1:
            raise make_http_error(429, retry_after="7")
        return "ok"

    assert call_with_retry(flaky, max_retries=2, sleep_fn=sleeps.append) == "ok"
    assert sleeps == [7.0]

    with pytest.raises(PermanentGoogleAPIError):
        call_with_retry(lambda: (_ for _ in ()).throw(make_http_error(403)), max_retries=3)


def test_snapshot_reader_retries_on_revision_change() -> None:
    drive_service = MagicMock()
    revisions = [
        {"id": "s1", "version": "1", "modifiedTime": "t1"},
        {"id": "s1", "version": "2", "modifiedTime": "t2"},  # changed mid-read!
        {"id": "s1", "version": "2", "modifiedTime": "t2"},
        {"id": "s1", "version": "2", "modifiedTime": "t2"},
    ]
    drive_service.files().get().execute.side_effect = revisions

    sheets_service = MagicMock()
    sheets_service.spreadsheets().get().execute.return_value = {
        "spreadsheetId": "s1",
        "sheets": [{"properties": {"title": "Sheet1"}}],
    }
    sheets_service.spreadsheets().values().get().execute.return_value = {
        "values": [["Company ID", "Company", "Website"], ["LH2-001", "OpenAI", "openai.com"]]
    }

    factory = MagicMock()
    factory.build_sheets_service.return_value = sheets_service
    factory.build_drive_service.return_value = drive_service

    reader = GoogleSheetsSnapshotReader(factory, max_revision_retries=2)
    snap = reader._read_sync(spreadsheet_id="s1", worksheet_name="Sheet1", range_config={})
    assert snap.is_complete is True
    assert snap.source_revision == "2|t2|"

    # Always changing revision raises SnapshotConsistencyError.
    drive_service.files().get().execute.side_effect = [
        {"id": "s1", "version": str(i), "modifiedTime": f"t{i}"} for i in range(10)
    ]
    with pytest.raises(SnapshotConsistencyError):
        reader._read_sync(spreadsheet_id="s1", worksheet_name="Sheet1", range_config={})


def test_deletion_protection_and_channel_tokens() -> None:
    assert can_evaluate_deletions(
        snapshot_is_complete=False,
        snapshot_row_count=5,
        existing_active_count=5,
        allow_empty_snapshot_deletions=False,
    ) is False
    assert can_evaluate_deletions(
        snapshot_is_complete=True,
        snapshot_row_count=0,
        existing_active_count=5,
        allow_empty_snapshot_deletions=False,
    ) is False
    assert can_evaluate_deletions(
        snapshot_is_complete=True,
        snapshot_row_count=4,
        existing_active_count=5,
        allow_empty_snapshot_deletions=False,
    ) is True

    first = evaluate_missing_observation(
        current_status="active", current_missing_count=0, confirmation_threshold=2
    )
    assert first.new_source_status == "suspected_missing"
    assert first.should_deactivate is False

    second = evaluate_missing_observation(
        current_status="suspected_missing", current_missing_count=1, confirmation_threshold=2
    )
    assert second.new_source_status == "inactive"
    assert second.should_deactivate is True

    token = generate_channel_token()
    token_hash = hash_channel_token(token)
    assert verify_channel_token(token, token_hash) is True
    assert verify_channel_token("wrong-token", token_hash) is False
    assert verify_channel_token(None, token_hash) is False


def test_unverified_revision_custom_schema_mapping_and_anomaly_thresholds() -> None:
    assert DriveRevisionMarker().token() is None
    assert DriveRevisionMarker(version="4", modified_time="t4").token() == "4|t4|"

    assert can_evaluate_deletions(
        snapshot_is_complete=True,
        consistency_status="unverified",
        snapshot_row_count=5,
        existing_active_count=5,
        allow_empty_snapshot_deletions=False,
    ) is False

    now = datetime.now(timezone.utc)
    snap = parse_sheet_values(
        spreadsheet_id="s1",
        worksheet_name="Sheet1",
        values=[
            ["ID", "Organisation", "Domain", "Description"],
            ["SRC-1", "OpenAI", "openai.com", "Research lab"],
        ],
        source_revision=None,
        started_read_at=now,
        completed_read_at=now,
        column_mapping={
            "ID": "source_row_id",
            "Organisation": "company_name",
            "Domain": "website",
            "Description": "notes",
        },
        required_columns=["source_row_id", "company_name", "website"],
    )
    assert snap.consistency_status == "unverified"
    assert snap.rows[0].raw_data["company_name"] == "OpenAI"
    assert snap.rows[0].raw_data["notes"] == "Research lab"

    anomalies = evaluate_snapshot_anomalies(
        existing_active_count=100,
        rows_received=10,
        rows_invalid=5,
        duplicate_id_count=6,
        missing_candidate_count=90,
        consistency_status="unverified",
    )
    types = {a.anomaly_type for a in anomalies}
    assert {"unverified_consistency", "row_count_drop", "missing_spike", "invalid_spike", "duplicate_spike"} <= types
    assert any(a.hold_deletions for a in anomalies)


def test_parse_sheet_values_supports_leading_blank_rows_and_url_aliases() -> None:
    now = datetime.now(timezone.utc)
    snap = parse_sheet_values(
        spreadsheet_id="sheet-1",
        worksheet_name="Sheet1",
        values=[
            [],
            [],
            ["company_id", "company_name", "website_url", "linkedin_url"],
            ["CMP-001", "Sarvam AI", "https://www.sarvam.ai", "https://linkedin.com/company/sarvam-ai/"],
        ],
        source_revision="v2",
        started_read_at=now,
        completed_read_at=now,
    )
    assert snap.headers == ("source_row_id", "company_name", "website", "notes")
    assert len(snap.rows) == 1
    assert snap.rows[0].row_number == 4
    assert snap.rows[0].raw_data["source_row_id"] == "CMP-001"
    assert snap.rows[0].raw_data["website"] == "https://www.sarvam.ai"
    assert snap.rows[0].raw_data["notes"] == "https://linkedin.com/company/sarvam-ai/"
