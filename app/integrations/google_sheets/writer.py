import asyncio
from typing import Any, Optional, Protocol

from app.integrations.google_sheets.client import GoogleClientFactory, call_with_retry

RESULTS_HEADERS = [
    "Company ID",
    "Company",
    "Website",
    "Is AI Lab",
    "Fit Score",
    "Category",
    "Confidence",
    "Summary",
    "Key Signals",
    "Risks",
    "Evidence URLs",
    "Profile Version",
    "Model",
    "Evaluated At",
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
        existing_header = call_with_retry(
            lambda: sheets_service.spreadsheets()
            .values()
            .get(spreadsheetId=spreadsheet_id, range=f"'{quoted_tab}'!A1:N1")
            .execute(),
            max_retries=self._max_retries,
        ).get("values", [])
        if not existing_header:
            call_with_retry(
                lambda: sheets_service.spreadsheets()
                .values()
                .update(
                    spreadsheetId=spreadsheet_id,
                    range=f"'{quoted_tab}'!A1:N1",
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

        if target_row_num is not None:
            call_with_retry(
                lambda: sheets_service.spreadsheets()
                .values()
                .update(
                    spreadsheetId=spreadsheet_id,
                    range=f"'{quoted_tab}'!A{target_row_num}:N{target_row_num}",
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
                range=f"'{quoted_tab}'!A:N",
                valueInputOption="RAW",
                insertDataOption="INSERT_ROWS",
                body={"values": [row_values]},
            )
            .execute(),
            max_retries=self._max_retries,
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

