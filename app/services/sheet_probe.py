import asyncio
import json
import re
import time
import uuid
from dataclasses import dataclass
from typing import Any, Optional

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings
from app.core.logging import get_logger
from app.database.base import utc_now
from app.integrations.google_sheets.client import (
    GoogleClientFactory,
    PermanentGoogleAPIError,
)
from app.integrations.google_sheets.revision import capture_drive_revision
from app.integrations.google_sheets.snapshot_reader import (
    GoogleSheetsSnapshotReader,
    SnapshotReader,
)
from app.integrations.google_sheets.writer import format_sheet_timestamp
from app.models.source_company_record import SourceCompanyRecord
from app.models.spreadsheet_source import DataSource, SourceCheckpoint
from app.modules.ingestion.repositories.run_repository import RunRepository
from app.modules.ingestion.repositories.source_repository import SourceRepository
from app.modules.ingestion.services.validation_service import validate_and_prepare_rows

logger = get_logger(__name__)

_SHEET_URL_RE = re.compile(
    r"docs\.google\.com/spreadsheets/d/([A-Za-z0-9_-]{10,128})(?:/|[?#]|$)"
)
_SHEET_ID_RE = re.compile(r"^[A-Za-z0-9_-]{10,128}$")


def extract_spreadsheet_id(raw_url_or_id: str) -> str:
    """Extract and validate a Google Spreadsheet ID from a full URL or raw ID."""
    candidate = (raw_url_or_id or "").strip()
    if not candidate:
        raise ValueError("Enter a Google Sheets URL or Spreadsheet ID.")
    url_match = _SHEET_URL_RE.search(candidate)
    if url_match:
        return url_match.group(1)
    if _SHEET_ID_RE.fullmatch(candidate):
        return candidate
    raise ValueError(
        "Invalid Google Sheets link or ID. Paste the full docs.google.com/spreadsheets/d/... URL or the Sheet ID."
    )


def get_service_account_email(settings: Settings) -> Optional[str]:
    """Return only the non-secret service account client_email if configured."""
    raw = settings.google_service_account_json
    if not raw:
        return None
    try:
        parsed = json.loads(raw)
    except Exception:
        return None
    if isinstance(parsed, dict):
        email = str(parsed.get("client_email") or "").strip()
        return email or None
    return None


async def ensure_active_sources(
    session_factory: async_sessionmaker[AsyncSession],
    settings: Settings,
) -> list[DataSource]:
    """Return active DataSources, auto-registering settings.google_sheet_id if none exist."""
    source_repo = SourceRepository()
    async with session_factory() as session:
        async with session.begin():
            active = await source_repo.list_active_sources(session)
            if active:
                return active
            if not settings.google_sheet_id:
                return []
            existing = await source_repo.get_source_by_spreadsheet_id(
                session, settings.google_sheet_id
            )
            if existing is not None:
                if existing.status != "active":
                    return []
                return [existing]
            source = DataSource(
                name="LH2 Google Sheet",
                provider="google_sheets",
                spreadsheet_id=settings.google_sheet_id,
                worksheet_name=settings.google_sheets_worksheet,
                range_config={"range": settings.google_sheets_range},
                schema_version=1,
                column_mapping={},
                required_columns=["source_row_id", "company_name", "website"],
                status="active",
            )
            session.add(source)
            await session.flush()
            return [source]


@dataclass
class _ProbeCacheEntry:
    cache_key: tuple[int, str, str, str]
    stored_at: float
    payload: dict[str, Any]


class SheetProbeService:
    """Coalesced, short-TTL read-only probe comparing live Google Sheets vs Postgres."""

    def __init__(self, *, cache_ttl_seconds: float = 25.0) -> None:
        self._ttl = cache_ttl_seconds
        self._lock = asyncio.Lock()
        self._cache: Optional[_ProbeCacheEntry] = None

    def invalidate(self) -> None:
        self._cache = None

    async def check_sheet(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        settings: Settings,
        *,
        force: bool = False,
        snapshot_reader: Optional[SnapshotReader] = None,
        client_factory: Optional[GoogleClientFactory] = None,
    ) -> dict[str, Any]:
        async with self._lock:
            now_dt = utc_now()
            tz_name = settings.sheet_timezone

            async with session_factory() as session:
                sources = list(
                    (
                        await session.execute(
                            select(DataSource).order_by(DataSource.created_at.desc())
                        )
                    )
                    .scalars()
                    .all()
                )
                primary = next(
                    (s for s in sources if s.status == "active"),
                    sources[0] if sources else None,
                )
                spreadsheet_id = (
                    primary.spreadsheet_id
                    if primary is not None
                    else (settings.google_sheet_id or "")
                )
                worksheet_name = (
                    primary.worksheet_name
                    if primary is not None
                    else settings.google_sheets_worksheet
                )
                range_config = (
                    dict(primary.range_config or {})
                    if primary is not None
                    else {"range": settings.google_sheets_range}
                )
                range_str = str(range_config.get("range") or settings.google_sheets_range)
                column_mapping = (
                    dict(primary.column_mapping or {}) or None if primary else None
                )
                required_columns = (
                    list(primary.required_columns or []) or None if primary else None
                )

                checkpoint_token: Optional[str] = None
                existing_records: list[SourceCompanyRecord] = []
                if primary is not None:
                    cp = await session.get(SourceCheckpoint, primary.id)
                    checkpoint_token = cp.last_processed_revision if cp else None
                    existing_records = list(
                        (
                            await session.execute(
                                select(SourceCompanyRecord).where(
                                    SourceCompanyRecord.source_id == primary.id
                                )
                            )
                        )
                        .scalars()
                        .all()
                    )

            if not spreadsheet_id or (
                snapshot_reader is None and not settings.google_service_account_json
            ):
                return {
                    "configured": False,
                    "probe_status": "unconfigured",
                    "checked_at": format_sheet_timestamp(now_dt, tz_name),
                    "cached": False,
                    "has_changes": False,
                    "pending_sync_count": 0,
                    "new_count": 0,
                    "modified_count": 0,
                    "metadata_only_count": 0,
                    "unchanged_count": len(existing_records),
                    "missing_count": 0,
                    "invalid_count": 0,
                    "sheet_total_rows": 0,
                    "db_active_count": sum(
                        1 for r in existing_records if r.source_status in {"active", "suspected_missing"}
                    ),
                    "preview_changes": [],
                    "invalid_preview": [],
                    "fast_path": None,
                    "error": "Google Sheet ID or service account credentials not configured.",
                }

            cache_key = (id(session_factory), spreadsheet_id, worksheet_name, range_str)
            if (
                not force
                and snapshot_reader is None
                and self._cache is not None
                and self._cache.cache_key == cache_key
                and (time.monotonic() - self._cache.stored_at) < self._ttl
            ):
                return {**self._cache.payload, "cached": True}

            db_active_count = sum(
                1 for r in existing_records if r.source_status in {"active", "suspected_missing"}
            )

            # Tier 1: Lightweight Drive revision fast-path when checkpoint matches and not forced.
            if (
                not force
                and snapshot_reader is None
                and primary is not None
                and checkpoint_token is not None
            ):
                try:
                    factory = client_factory or GoogleClientFactory(settings=settings)
                    drive_token = await asyncio.to_thread(
                        lambda: capture_drive_revision(
                            factory.build_drive_service(),
                            spreadsheet_id,
                            max_retries=settings.google_sheets_max_retries,
                        ).token()
                    )
                    if drive_token is not None and drive_token == checkpoint_token:
                        payload = {
                            "configured": True,
                            "probe_status": "checked",
                            "checked_at": format_sheet_timestamp(utc_now(), tz_name),
                            "cached": False,
                            "has_changes": False,
                            "pending_sync_count": 0,
                            "new_count": 0,
                            "modified_count": 0,
                            "metadata_only_count": 0,
                            "unchanged_count": db_active_count,
                            "missing_count": 0,
                            "invalid_count": 0,
                            "sheet_total_rows": db_active_count,
                            "db_active_count": db_active_count,
                            "preview_changes": [],
                            "invalid_preview": [],
                            "fast_path": "drive_revision_match",
                            "error": None,
                        }
                        self._cache = _ProbeCacheEntry(
                            cache_key=cache_key,
                            stored_at=time.monotonic(),
                            payload=payload,
                        )
                        return payload
                except Exception as exc:
                    logger.warning("Drive revision probe failed; falling back to snapshot probe", extra={"error": str(exc)})

            # Tier 2: Read snapshot A:E cleanly and compare SHA-256 hashes in memory (read-only).
            try:
                reader = snapshot_reader or GoogleSheetsSnapshotReader(
                    client_factory=client_factory or GoogleClientFactory(settings=settings),
                    max_retries=settings.google_sheets_max_retries,
                    max_revision_retries=settings.ingestion_max_revision_retries,
                )
                raw_snapshot = await reader.read_snapshot(
                    spreadsheet_id=spreadsheet_id,
                    worksheet_name=worksheet_name,
                    range_config=range_config,
                    column_mapping=column_mapping,
                    required_columns=required_columns,
                )
                prepared = validate_and_prepare_rows(raw_snapshot.rows)
            except Exception as exc:
                return {
                    "configured": True,
                    "probe_status": "error",
                    "checked_at": format_sheet_timestamp(utc_now(), tz_name),
                    "cached": False,
                    "has_changes": False,
                    "pending_sync_count": 0,
                    "new_count": 0,
                    "modified_count": 0,
                    "metadata_only_count": 0,
                    "unchanged_count": db_active_count,
                    "missing_count": 0,
                    "invalid_count": 0,
                    "sheet_total_rows": 0,
                    "db_active_count": db_active_count,
                    "preview_changes": [],
                    "invalid_preview": [],
                    "fast_path": None,
                    "error": str(exc),
                }

            existing_by_id = {r.source_row_id: r for r in existing_records}
            seen_ids: set[str] = set()
            preview_changes: list[dict[str, str]] = []
            invalid_preview: list[dict[str, Any]] = []

            new_count = 0
            modified_count = 0
            metadata_only_count = 0
            unchanged_count = 0
            reactivated_count = 0
            invalid_count = 0

            for row in prepared:
                if row.validation_status != "valid":
                    invalid_count += 1
                    if len(invalid_preview) < 5:
                        err_msg = (
                            row.validation_errors[0].get("message", "Invalid row")
                            if row.validation_errors
                            else "Invalid row"
                        )
                        invalid_preview.append(
                            {
                                "row_number": row.row_number,
                                "source_row_id": row.source_row_id,
                                "error": err_msg,
                            }
                        )
                    continue

                seen_ids.add(row.source_row_id)
                norm = row.normalized_data or {}
                existing_rec = existing_by_id.get(row.source_row_id)
                if existing_rec is None:
                    new_count += 1
                    if len(preview_changes) < 6:
                        preview_changes.append(
                            {
                                "source_row_id": row.source_row_id,
                                "company_name": str(norm.get("company_name") or ""),
                                "website": str(norm.get("website") or ""),
                                "change_type": "new",
                            }
                        )
                elif row.company_data_hash != existing_rec.company_data_hash:
                    modified_count += 1
                    if len(preview_changes) < 6:
                        preview_changes.append(
                            {
                                "source_row_id": row.source_row_id,
                                "company_name": str(norm.get("company_name") or ""),
                                "website": str(norm.get("website") or ""),
                                "change_type": "modified",
                            }
                        )
                elif row.metadata_hash != existing_rec.metadata_hash:
                    metadata_only_count += 1
                elif existing_rec.source_status in {"suspected_missing", "inactive"}:
                    reactivated_count += 1
                    if len(preview_changes) < 6:
                        preview_changes.append(
                            {
                                "source_row_id": row.source_row_id,
                                "company_name": str(norm.get("company_name") or ""),
                                "website": str(norm.get("website") or ""),
                                "change_type": "reactivated",
                            }
                        )
                else:
                    unchanged_count += 1

            missing_count = sum(
                1
                for r in existing_records
                if r.source_status in {"active", "suspected_missing"}
                and r.source_row_id not in seen_ids
            )
            pending_sync_count = new_count + modified_count + reactivated_count
            has_changes = (
                pending_sync_count + metadata_only_count + missing_count
            ) > 0

            payload = {
                "configured": True,
                "probe_status": "checked",
                "checked_at": format_sheet_timestamp(utc_now(), tz_name),
                "cached": False,
                "has_changes": has_changes,
                "pending_sync_count": pending_sync_count,
                "new_count": new_count,
                "modified_count": modified_count + reactivated_count,
                "metadata_only_count": metadata_only_count,
                "unchanged_count": unchanged_count,
                "missing_count": missing_count,
                "invalid_count": invalid_count,
                "sheet_total_rows": len(prepared),
                "db_active_count": db_active_count,
                "preview_changes": preview_changes,
                "invalid_preview": invalid_preview,
                "fast_path": "snapshot_diff",
                "error": None,
            }
            if snapshot_reader is None:
                self._cache = _ProbeCacheEntry(
                    cache_key=cache_key,
                    stored_at=time.monotonic(),
                    payload=payload,
                )
            return payload


sheet_probe_service = SheetProbeService()


async def connect_and_activate_source(
    session_factory: async_sessionmaker[AsyncSession],
    settings: Settings,
    *,
    sheet_url_or_id: str,
    name: Optional[str] = None,
    worksheet_name: str = "Sheet1",
    range_str: str = "A:E",
    enqueue_sync: bool = False,
    snapshot_reader: Optional[SnapshotReader] = None,
    probe_service: SheetProbeService = sheet_probe_service,
) -> dict[str, Any]:
    """Verify Google Sheet read access + headers, activate it as primary source, and probe rows."""
    spreadsheet_id = extract_spreadsheet_id(sheet_url_or_id)
    tab_name = (worksheet_name or "Sheet1").strip() or "Sheet1"
    cell_range = (range_str or "A:E").strip() or "A:E"
    clean_name = (name or "").strip()

    reader = snapshot_reader
    if reader is None:
        if not settings.google_service_account_json:
            raise PermanentGoogleAPIError(
                "GOOGLE_SERVICE_ACCOUNT_JSON is not configured on the server; configure it in .env / Render first."
            )
        reader = GoogleSheetsSnapshotReader(
            client_factory=GoogleClientFactory(settings=settings),
            max_retries=settings.google_sheets_max_retries,
            max_revision_retries=settings.ingestion_max_revision_retries,
        )

    # Verify read access, tab existence, and required headers BEFORE switching active sources.
    raw_snapshot = await reader.read_snapshot(
        spreadsheet_id=spreadsheet_id,
        worksheet_name=tab_name,
        range_config={"range": cell_range},
        column_mapping=None,
        required_columns=["source_row_id", "company_name", "website"],
    )
    validate_and_prepare_rows(raw_snapshot.rows)

    source_repo = SourceRepository()
    run_repo = RunRepository()
    reconciliation_request_id: Optional[str] = None
    tz_name = settings.sheet_timezone

    async with session_factory() as session:
        async with session.begin():
            existing = await source_repo.get_source_by_spreadsheet_id(
                session, spreadsheet_id
            )
            if existing is not None:
                tab_or_range_changed = (
                    existing.worksheet_name != tab_name
                    or str((existing.range_config or {}).get("range") or "") != cell_range
                )
                existing.worksheet_name = tab_name
                existing.range_config = {"range": cell_range}
                if clean_name:
                    existing.name = clean_name
                existing.status = "active"
                target = existing
                if tab_or_range_changed:
                    cp = await session.get(SourceCheckpoint, target.id)
                    if cp is not None:
                        cp.last_processed_revision = None
            else:
                target = DataSource(
                    name=clean_name or f"Google Sheet ({spreadsheet_id[:8]})",
                    provider="google_sheets",
                    spreadsheet_id=spreadsheet_id,
                    worksheet_name=tab_name,
                    range_config={"range": cell_range},
                    schema_version=1,
                    column_mapping={},
                    required_columns=["source_row_id", "company_name", "website"],
                    status="active",
                )
                session.add(target)
                await session.flush()

            # Pause any other active sources so workers & dashboard track the newly selected Sheet.
            await session.execute(
                update(DataSource)
                .where(DataSource.id != target.id, DataSource.status == "active")
                .values(status="paused")
            )

            if enqueue_sync:
                req = await run_repo.enqueue_request(
                    session,
                    source_id=target.id,
                    trigger_type="manual",
                    debounce_seconds=0,
                    max_debounce_seconds=settings.ingestion_max_debounce_seconds,
                    priority=20,
                )
                reconciliation_request_id = str(req.id)

            source_payload = {
                "source_id": str(target.id),
                "name": target.name,
                "spreadsheet_id": target.spreadsheet_id,
                "sheet_url": f"https://docs.google.com/spreadsheets/d/{target.spreadsheet_id}/edit",
                "worksheet_name": target.worksheet_name,
                "range": cell_range,
                "status": target.status,
                "created_at": format_sheet_timestamp(target.created_at, tz_name),
                "updated_at": format_sheet_timestamp(target.updated_at, tz_name),
            }

    probe_service.invalidate()
    probe = await probe_service.check_sheet(
        session_factory,
        settings,
        force=True,
        snapshot_reader=snapshot_reader,
    )
    return {
        "status": "connected",
        "source": source_payload,
        "probe": probe,
        "reconciliation_request_id": reconciliation_request_id,
        "service_account_email": get_service_account_email(settings),
        "message": (
            f"Connected '{source_payload['name']}' ({tab_name}!{cell_range}). "
            f"Detected {probe.get('new_count', 0)} new / {probe.get('modified_count', 0)} modified row(s)."
        ),
    }
