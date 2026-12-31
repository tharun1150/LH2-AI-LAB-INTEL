import asyncio
import hashlib
import json
import re
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Optional, Protocol

from app.database.base import utc_now
from app.integrations.google_sheets.client import (
    GoogleClientFactory,
    PermanentGoogleAPIError,
    SnapshotConsistencyError,
    SnapshotSchemaError,
    call_with_retry,
)
from app.integrations.google_sheets.revision import capture_drive_revision

HEADER_ALIASES: dict[str, str] = {
    "company id": "source_row_id",
    "company_id": "source_row_id",
    "source_row_id": "source_row_id",
    "source row id": "source_row_id",
    "source id": "source_row_id",
    "id": "source_row_id",
    "company": "company_name",
    "company name": "company_name",
    "company_name": "company_name",
    "name": "company_name",
    "website": "website",
    "website_url": "website",
    "website url": "website",
    "url": "website",
    "domain": "website",
    "description": "description",
    "notes": "notes",
    "linkedin_url": "notes",
    "linkedin url": "notes",
}

REQUIRED_CANONICAL_HEADERS = ("source_row_id", "company_name", "website")


@dataclass(frozen=True)
class RawSnapshotRow:
    row_number: int
    raw_data: dict[str, Any]


@dataclass(frozen=True)
class RawSnapshot:
    spreadsheet_id: str
    worksheet_name: str
    headers: tuple[str, ...]
    rows: tuple[RawSnapshotRow, ...]
    source_revision: Optional[str]
    started_read_at: datetime
    completed_read_at: datetime
    is_complete: bool
    schema_hash: str
    content_hash: str
    source_revision_before: Optional[str] = None
    source_revision_after: Optional[str] = None
    consistency_status: str = "unverified"  # verified | unverified | changed_during_read


class SnapshotReader(Protocol):
    async def read_snapshot(
        self,
        *,
        spreadsheet_id: str,
        worksheet_name: str,
        range_config: dict[str, Any],
        column_mapping: Optional[dict[str, str]] = None,
        required_columns: Optional[list[str]] = None,
    ) -> RawSnapshot: ...


def normalize_header_name(
    header: str,
    column_mapping: Optional[dict[str, str]] = None,
) -> str:
    cleaned = re.sub(r"\s+", " ", header.strip().lower())
    if column_mapping:
        normalized_map = {
            re.sub(r"\s+", " ", k.strip().lower()): v for k, v in column_mapping.items()
        }
        if cleaned in normalized_map:
            return normalized_map[cleaned]
    return HEADER_ALIASES.get(cleaned, cleaned.replace(" ", "_"))


def compute_schema_hash(canonical_headers: tuple[str, ...]) -> str:
    payload = json.dumps(list(canonical_headers), separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def compute_content_hash(rows: tuple[RawSnapshotRow, ...]) -> str:
    serializable = [
        {"row_number": row.row_number, "raw_data": row.raw_data} for row in rows
    ]
    payload = json.dumps(serializable, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def parse_sheet_values(
    *,
    spreadsheet_id: str,
    worksheet_name: str,
    values: list[list[Any]],
    source_revision: Optional[str],
    started_read_at: datetime,
    completed_read_at: datetime,
    source_revision_before: Optional[str] = None,
    source_revision_after: Optional[str] = None,
    consistency_status: Optional[str] = None,
    column_mapping: Optional[dict[str, str]] = None,
    required_columns: Optional[list[str]] = None,
) -> RawSnapshot:
    """Validate headers against schema mapping and parse raw sheet values."""
    header_idx: Optional[int] = None
    for idx, row_values in enumerate(values):
        if any(str(cell).strip() for cell in row_values if cell is not None):
            header_idx = idx
            break
    if header_idx is None:
        raise SnapshotSchemaError(
            f"Worksheet '{worksheet_name}' in spreadsheet '{spreadsheet_id}' returned no header row"
        )

    raw_headers = [str(cell) if cell is not None else "" for cell in values[header_idx]]
    canonical_headers = tuple(normalize_header_name(h, column_mapping) for h in raw_headers)
    required = tuple(required_columns) if required_columns else REQUIRED_CANONICAL_HEADERS
    missing_headers = [h for h in required if h not in canonical_headers]
    if missing_headers:
        raise SnapshotSchemaError(
            f"Missing required headers {missing_headers}; found {list(canonical_headers)}"
        )

    parsed_rows: list[RawSnapshotRow] = []
    for idx, row_values in enumerate(values[header_idx + 1 :], start=header_idx + 2):
        if not any(str(cell).strip() for cell in row_values if cell is not None):
            continue
        raw_record: dict[str, Any] = {}
        for col_idx, canonical_key in enumerate(canonical_headers):
            if not canonical_key:
                continue
            cell_value = row_values[col_idx] if col_idx < len(row_values) else ""
            raw_record[canonical_key] = "" if cell_value is None else str(cell_value)
        parsed_rows.append(RawSnapshotRow(row_number=idx, raw_data=raw_record))

    rev_before = source_revision_before if source_revision_before is not None else source_revision
    rev_after = source_revision_after if source_revision_after is not None else source_revision
    if consistency_status is None:
        if rev_before and rev_after and rev_before == rev_after:
            resolved_consistency = "verified"
        elif rev_before and rev_after and rev_before != rev_after:
            resolved_consistency = "changed_during_read"
        else:
            resolved_consistency = "unverified"
    else:
        resolved_consistency = consistency_status

    rows_tuple = tuple(parsed_rows)
    return RawSnapshot(
        spreadsheet_id=spreadsheet_id,
        worksheet_name=worksheet_name,
        headers=canonical_headers,
        rows=rows_tuple,
        source_revision=rev_after,
        source_revision_before=rev_before,
        source_revision_after=rev_after,
        consistency_status=resolved_consistency,
        started_read_at=started_read_at,
        completed_read_at=completed_read_at,
        is_complete=True,
        schema_hash=compute_schema_hash(canonical_headers),
        content_hash=compute_content_hash(rows_tuple),
    )


class GoogleSheetsSnapshotReader:
    """Reads a complete Google Sheets snapshot with Drive revision consistency checks."""

    def __init__(
        self,
        client_factory: Optional[GoogleClientFactory] = None,
        *,
        max_retries: int = 3,
        max_revision_retries: int = 3,
    ) -> None:
        self._client_factory = client_factory or GoogleClientFactory()
        self._max_retries = max_retries
        self._max_revision_retries = max_revision_retries

    def _read_sync(
        self,
        *,
        spreadsheet_id: str,
        worksheet_name: str,
        range_config: dict[str, Any],
        column_mapping: Optional[dict[str, str]] = None,
        required_columns: Optional[list[str]] = None,
    ) -> RawSnapshot:
        sheets_service = self._client_factory.build_sheets_service()
        drive_service = self._client_factory.build_drive_service()

        cell_range = range_config.get("range", "A:E")
        quoted_tab = worksheet_name.replace("'", "''")
        full_range = f"'{quoted_tab}'!{cell_range}"

        meta = call_with_retry(
            lambda: sheets_service.spreadsheets()
            .get(
                spreadsheetId=spreadsheet_id,
                fields="spreadsheetId,sheets.properties.title",
            )
            .execute(),
            max_retries=self._max_retries,
        )
        if meta.get("spreadsheetId") != spreadsheet_id:
            raise PermanentGoogleAPIError("Returned spreadsheetId did not match configured source")
        titles = {s.get("properties", {}).get("title") for s in meta.get("sheets", [])}
        if worksheet_name not in titles:
            raise SnapshotSchemaError(
                f"Worksheet '{worksheet_name}' not found in spreadsheet '{spreadsheet_id}'"
            )

        for attempt in range(self._max_revision_retries):
            started_read_at = utc_now()
            token_before = capture_drive_revision(
                drive_service, spreadsheet_id, max_retries=self._max_retries
            ).token()
            response = call_with_retry(
                lambda: sheets_service.spreadsheets()
                .values()
                .get(
                    spreadsheetId=spreadsheet_id,
                    range=full_range,
                    majorDimension="ROWS",
                    valueRenderOption="FORMATTED_VALUE",
                )
                .execute(),
                max_retries=self._max_retries,
            )
            token_after = capture_drive_revision(
                drive_service, spreadsheet_id, max_retries=self._max_retries
            ).token()
            completed_read_at = utc_now()

            # If Drive returned no reliable revision metadata, do NOT fabricate one; mark unverified.
            if token_before is None or token_after is None:
                return parse_sheet_values(
                    spreadsheet_id=spreadsheet_id,
                    worksheet_name=worksheet_name,
                    values=response.get("values", []),
                    source_revision=token_after,
                    source_revision_before=token_before,
                    source_revision_after=token_after,
                    consistency_status="unverified",
                    started_read_at=started_read_at,
                    completed_read_at=completed_read_at,
                    column_mapping=column_mapping,
                    required_columns=required_columns,
                )

            if token_before == token_after:
                return parse_sheet_values(
                    spreadsheet_id=spreadsheet_id,
                    worksheet_name=worksheet_name,
                    values=response.get("values", []),
                    source_revision=token_after,
                    source_revision_before=token_before,
                    source_revision_after=token_after,
                    consistency_status="verified",
                    started_read_at=started_read_at,
                    completed_read_at=completed_read_at,
                    column_mapping=column_mapping,
                    required_columns=required_columns,
                )

            if attempt == self._max_revision_retries - 1:
                raise SnapshotConsistencyError(
                    "Spreadsheet changed during snapshot read across maximum retries"
                )

        raise SnapshotConsistencyError("Failed to obtain a consistent spreadsheet snapshot")

    async def read_snapshot(
        self,
        *,
        spreadsheet_id: str,
        worksheet_name: str,
        range_config: dict[str, Any],
        column_mapping: Optional[dict[str, str]] = None,
        required_columns: Optional[list[str]] = None,
    ) -> RawSnapshot:
        return await asyncio.to_thread(
            self._read_sync,
            spreadsheet_id=spreadsheet_id,
            worksheet_name=worksheet_name,
            range_config=range_config,
            column_mapping=column_mapping,
            required_columns=required_columns,
        )
