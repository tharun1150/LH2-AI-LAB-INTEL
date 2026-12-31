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
    "id": "source_row_id",
    "company": "company_name",
    "company name": "company_name",
    "company_name": "company_name",
    "name": "company_name",
    "website": "website",
    "url": "website",
    "domain": "website",
    "description": "description",
    "notes": "notes",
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


class SnapshotReader(Protocol):
    async def read_snapshot(
        self,
        *,
        spreadsheet_id: str,
        worksheet_name: str,
        range_config: dict[str, Any],
    ) -> RawSnapshot: ...


def normalize_header_name(header: str) -> str:
    cleaned = re.sub(r"\s+", " ", header.strip().lower())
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
) -> RawSnapshot:
    """Validate headers and parse raw sheet values into a structured RawSnapshot."""
    if not values:
        raise SnapshotSchemaError(
            f"Worksheet '{worksheet_name}' in spreadsheet '{spreadsheet_id}' returned no header row"
        )

    raw_headers = [str(cell) if cell is not None else "" for cell in values[0]]
    canonical_headers = tuple(normalize_header_name(h) for h in raw_headers)
    missing_headers = [h for h in REQUIRED_CANONICAL_HEADERS if h not in canonical_headers]
    if missing_headers:
        raise SnapshotSchemaError(
            f"Missing required headers {missing_headers}; found {list(canonical_headers)}"
        )

    parsed_rows: list[RawSnapshotRow] = []
    for idx, row_values in enumerate(values[1:], start=2):
        # Skip completely empty trailing/blank visual rows so cleared rows vs empty sheet stay distinct.
        if not any(str(cell).strip() for cell in row_values if cell is not None):
            continue
        raw_record: dict[str, Any] = {}
        for col_idx, canonical_key in enumerate(canonical_headers):
            if not canonical_key:
                continue
            cell_value = row_values[col_idx] if col_idx < len(row_values) else ""
            raw_record[canonical_key] = "" if cell_value is None else str(cell_value)
        parsed_rows.append(RawSnapshotRow(row_number=idx, raw_data=raw_record))

    rows_tuple = tuple(parsed_rows)
    return RawSnapshot(
        spreadsheet_id=spreadsheet_id,
        worksheet_name=worksheet_name,
        headers=canonical_headers,
        rows=rows_tuple,
        source_revision=source_revision,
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
    ) -> RawSnapshot:
        sheets_service = self._client_factory.build_sheets_service()
        drive_service = self._client_factory.build_drive_service()

        cell_range = range_config.get("range", "A:E")
        quoted_tab = worksheet_name.replace("'", "''")
        full_range = f"'{quoted_tab}'!{cell_range}"

        # Verify spreadsheet ID and worksheet existence before full snapshot read.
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
        titles = {
            s.get("properties", {}).get("title") for s in meta.get("sheets", [])
        }
        if worksheet_name not in titles:
            raise SnapshotSchemaError(
                f"Worksheet '{worksheet_name}' not found in spreadsheet '{spreadsheet_id}'"
            )

        for attempt in range(self._max_revision_retries):
            started_read_at = utc_now()
            marker_before = capture_drive_revision(
                drive_service, spreadsheet_id, max_retries=self._max_retries
            )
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
            marker_after = capture_drive_revision(
                drive_service, spreadsheet_id, max_retries=self._max_retries
            )
            completed_read_at = utc_now()

            if marker_before.token() == marker_after.token():
                values = response.get("values", [])
                return parse_sheet_values(
                    spreadsheet_id=spreadsheet_id,
                    worksheet_name=worksheet_name,
                    values=values,
                    source_revision=marker_after.token(),
                    started_read_at=started_read_at,
                    completed_read_at=completed_read_at,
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
    ) -> RawSnapshot:
        return await asyncio.to_thread(
            self._read_sync,
            spreadsheet_id=spreadsheet_id,
            worksheet_name=worksheet_name,
            range_config=range_config,
        )
