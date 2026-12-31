import asyncio
from typing import Any, Optional, Protocol

from app.integrations.google_sheets.client import GoogleClientFactory, call_with_retry

RESULTS_HEADERS = [
    "Company ID",
    "Company",
    "Website",
    "Fit Verdict",
    "Fit Score",
    "Confidence",
    "Reasoning",
    "Follow-up Question",
    "Evidence URLs",
    "Key Signals",
    "Risks",
    "Is AI Lab",
    "Profile Version",
    "Model",
    "Evaluated At",
]


def _end_col_letter(num_cols: int) -> str:
    return chr(ord("A") + num_cols - 1)


def build_results_row(
    *,
    source_row_id: str,
    company_name: str,
    website: str,
    fit: str,
    fit_score: int,
    confidence_score: float,
    reasoning: str,
    follow_up_question: Optional[str],
    evidence_urls: list[str],
    key_signals: list[str],
    risks: list[str],
    is_ai_lab: bool,
    profile_version: int,
    model: str,
    evaluated_at_iso: str,
) -> list[Any]:
    return [
        source_row_id,
        company_name,
        website,
        fit,
        fit_score,
        round(float(confidence_score), 3),
        (reasoning or "")[:1500],
        (follow_up_question or "")[:500],
        "; ".join(evidence_urls),
        "; ".join(key_signals),
        "; ".join(risks),
        bool(is_ai_lab),
        profile_version,
        model,
        evaluated_at_iso,
    ]


class SheetVerdictWriter(Protocol):
    async def upsert_verdict(
        self,
        *,
        spreadsheet_id: str,
        worksheet_name: str,
        source_row_id: str,
        row_values: list[Any],
    ) -> None: ...


class GoogleSheetsVerdictWriter:
    """Upserts validated intelligence verdicts into a separate Results worksheet tab."""

    def __init__(
        self,
        client_factory: Optional[GoogleClientFactory] = None,
        *,
        max_retries: int = 3,
    ) -> None:
        self._client_factory = client_factory or GoogleClientFactory()
        self._max_retries = max_retries

    def _ensure_tab_and_headers(
        self,
        sheets_service: Any,
        *,
        spreadsheet_id: str,
        worksheet_name: str,
    ) -> None:
        meta = call_with_retry(
            lambda: sheets_service.spreadsheets()
            .get(spreadsheetId=spreadsheet_id, fields="sheets.properties.title")
            .execute(),
            max_retries=self._max_retries,
        )
        titles = {s.get("properties", {}).get("title") for s in meta.get("sheets", [])}
        if worksheet_name not in titles:
            call_with_retry(
                lambda: sheets_service.spreadsheets()
                .batchUpdate(
                    spreadsheetId=spreadsheet_id,
                    body={"requests": [{"addSheet": {"properties": {"title": worksheet_name}}}]},
                )
                .execute(),
                max_retries=self._max_retries,
            )

        quoted_tab = worksheet_name.replace("'", "''")
        end_col = _end_col_letter(len(RESULTS_HEADERS))
        existing_header = call_with_retry(
            lambda: sheets_service.spreadsheets()
            .values()
            .get(spreadsheetId=spreadsheet_id, range=f"'{quoted_tab}'!A1:{end_col}1")
            .execute(),
            max_retries=self._max_retries,
        ).get("values", [])
        if not existing_header or existing_header[0] != RESULTS_HEADERS:
            call_with_retry(
                lambda: sheets_service.spreadsheets()
                .values()
                .update(
                    spreadsheetId=spreadsheet_id,
                    range=f"'{quoted_tab}'!A1:{end_col}1",
                    valueInputOption="RAW",
                    body={"values": [RESULTS_HEADERS]},
                )
                .execute(),
                max_retries=self._max_retries,
            )

    def _upsert_sync(
        self,
        *,
        spreadsheet_id: str,
        worksheet_name: str,
        source_row_id: str,
        row_values: list[Any],
    ) -> None:
        sheets_service = self._client_factory.build_sheets_writer_service()
        self._ensure_tab_and_headers(
            sheets_service,
            spreadsheet_id=spreadsheet_id,
            worksheet_name=worksheet_name,
        )
        quoted_tab = worksheet_name.replace("'", "''")
        col_a = call_with_retry(
            lambda: sheets_service.spreadsheets()
            .values()
            .get(spreadsheetId=spreadsheet_id, range=f"'{quoted_tab}'!A:A")
            .execute(),
            max_retries=self._max_retries,
        ).get("values", [])

        target_row_num: Optional[int] = None
        for idx, row in enumerate(col_a[1:], start=2):
            if row and str(row[0]).strip() == source_row_id:
                target_row_num = idx
                break

        end_col = _end_col_letter(len(RESULTS_HEADERS))
        if target_row_num is not None:
            call_with_retry(
                lambda: sheets_service.spreadsheets()
                .values()
                .update(
                    spreadsheetId=spreadsheet_id,
                    range=f"'{quoted_tab}'!A{target_row_num}:{end_col}{target_row_num}",
                    valueInputOption="RAW",
                    body={"values": [row_values]},
                )
                .execute(),
                max_retries=self._max_retries,
            )
            return

        call_with_retry(
            lambda: sheets_service.spreadsheets()
            .values()
            .append(
                spreadsheetId=spreadsheet_id,
                range=f"'{quoted_tab}'!A:{end_col}",
                valueInputOption="RAW",
                insertDataOption="INSERT_ROWS",
                body={"values": [row_values]},
            )
            .execute(),
            max_retries=self._max_retries,
        )

    def _batch_upsert_sync(
        self,
        *,
        spreadsheet_id: str,
        worksheet_name: str,
        entries: list[tuple[str, list[Any]]],
    ) -> int:
        if not entries:
            return 0
        sheets_service = self._client_factory.build_sheets_writer_service()
        self._ensure_tab_and_headers(
            sheets_service,
            spreadsheet_id=spreadsheet_id,
            worksheet_name=worksheet_name,
        )
        quoted_tab = worksheet_name.replace("'", "''")
        end_col = _end_col_letter(len(RESULTS_HEADERS))
        col_a = call_with_retry(
            lambda: sheets_service.spreadsheets()
            .values()
            .get(spreadsheetId=spreadsheet_id, range=f"'{quoted_tab}'!A:A")
            .execute(),
            max_retries=self._max_retries,
        ).get("values", [])

        row_index_by_id: dict[str, int] = {}
        for idx, row in enumerate(col_a[1:], start=2):
            if row and str(row[0]).strip():
                row_index_by_id[str(row[0]).strip()] = idx

        updates: list[dict[str, Any]] = []
        appends: list[list[Any]] = []
        # Deduplicate keeping the latest row_values per source_row_id inside the batch.
        latest_by_id: dict[str, list[Any]] = {}
        for source_row_id, row_values in entries:
            latest_by_id[source_row_id] = row_values

        for source_row_id, row_values in latest_by_id.items():
            existing_num = row_index_by_id.get(source_row_id)
            if existing_num is not None:
                updates.append(
                    {
                        "range": f"'{quoted_tab}'!A{existing_num}:{end_col}{existing_num}",
                        "values": [row_values],
                    }
                )
            else:
                appends.append(row_values)

        if updates:
            call_with_retry(
                lambda: sheets_service.spreadsheets()
                .values()
                .batchUpdate(
                    spreadsheetId=spreadsheet_id,
                    body={"valueInputOption": "RAW", "data": updates},
                )
                .execute(),
                max_retries=self._max_retries,
            )
        if appends:
            call_with_retry(
                lambda: sheets_service.spreadsheets()
                .values()
                .append(
                    spreadsheetId=spreadsheet_id,
                    range=f"'{quoted_tab}'!A:{end_col}",
                    valueInputOption="RAW",
                    insertDataOption="INSERT_ROWS",
                    body={"values": appends},
                )
                .execute(),
                max_retries=self._max_retries,
            )
        return len(latest_by_id)

    async def batch_upsert_verdicts(
        self,
        *,
        spreadsheet_id: str,
        worksheet_name: str,
        entries: list[tuple[str, list[Any]]],
    ) -> int:
        return await asyncio.to_thread(
            self._batch_upsert_sync,
            spreadsheet_id=spreadsheet_id,
            worksheet_name=worksheet_name,
            entries=entries,
        )

    async def upsert_verdict(
        self,
        *,
        spreadsheet_id: str,
        worksheet_name: str,
        source_row_id: str,
        row_values: list[Any],
    ) -> None:
        await asyncio.to_thread(
            self._upsert_sync,
            spreadsheet_id=spreadsheet_id,
            worksheet_name=worksheet_name,
            source_row_id=source_row_id,
            row_values=row_values,
        )

