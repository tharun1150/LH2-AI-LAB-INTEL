import uuid
from typing import Literal, Optional

from fastapi import APIRouter, Depends, Header, HTTPException, Query, status
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.embedded_worker import embedded_worker_controller
from app.core.security import require_admin_api_key
from app.database.base import utc_now
from app.database.session import get_db_session
from app.models.ingestion_anomaly import IngestionAnomaly
from app.models.spreadsheet_source import DataSource
from app.modules.ingestion.repositories.run_repository import RunRepository
from app.modules.ingestion.repositories.source_repository import SourceRepository
from app.modules.ingestion.services.notification_service import NotificationService

router = APIRouter(prefix="/api/v1/ingestion", tags=["ingestion"])


class RegisterSourceRequest(BaseModel):
    name: str = Field(..., min_length=1, max_length=150)
    spreadsheet_id: str = Field(..., min_length=1, max_length=255)
    worksheet_name: str = Field(default="Sheet1", min_length=1, max_length=150)
    range: str = Field(default="A:E", min_length=1, max_length=50)
    schema_version: int = Field(default=1, ge=1)
    column_mapping: dict[str, str] = Field(default_factory=dict)
    required_columns: list[str] = Field(
        default_factory=lambda: ["source_row_id", "company_name", "website"]
    )


class ReviewAnomalyRequest(BaseModel):
    status: Literal["reviewed", "resolved"]
    reviewed_by: str = Field(..., min_length=1, max_length=150)


@router.post("/notifications/google-drive", status_code=status.HTTP_202_ACCEPTED)
async def receive_google_drive_notification(
    x_goog_channel_id: Optional[str] = Header(default=None, alias="X-Goog-Channel-ID"),
    x_goog_resource_id: Optional[str] = Header(default=None, alias="X-Goog-Resource-ID"),
    x_goog_resource_state: Optional[str] = Header(default=None, alias="X-Goog-Resource-State"),
    x_goog_channel_token: Optional[str] = Header(default=None, alias="X-Goog-Channel-Token"),
    x_goog_message_number: Optional[str] = Header(default=None, alias="X-Goog-Message-Number"),
    session: AsyncSession = Depends(get_db_session),
) -> dict[str, Optional[str]]:
    service = NotificationService()
    async with session.begin():
        result = await service.handle_drive_notification(
            session,
            channel_id=x_goog_channel_id,
            resource_id=x_goog_resource_id,
            resource_state=x_goog_resource_state,
            channel_token=x_goog_channel_token,
            message_number=x_goog_message_number,
        )
    if result.outcome == "rejected":
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=result.detail,
        )
    if result.outcome == "accepted":
        settings = get_settings()
        embedded_worker_controller.wake(
            delay_seconds=float(settings.ingestion_debounce_seconds) + 0.5
        )
    return {
        "outcome": result.outcome,
        "detail": result.detail,
        "request_id": result.request_id,
    }


@router.post(
    "/sources",
    status_code=status.HTTP_201_CREATED,
    dependencies=[Depends(require_admin_api_key)],
)
async def register_data_source(
    body: RegisterSourceRequest,
    session: AsyncSession = Depends(get_db_session),
) -> dict[str, object]:
    source_repo = SourceRepository()
    async with session.begin():
        existing = await source_repo.get_source_by_spreadsheet_id(
            session, body.spreadsheet_id
        )
        if existing is not None:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="Spreadsheet source is already registered",
            )
        source = DataSource(
            name=body.name,
            provider="google_sheets",
            spreadsheet_id=body.spreadsheet_id,
            worksheet_name=body.worksheet_name,
            range_config={"range": body.range},
            schema_version=body.schema_version,
            column_mapping=body.column_mapping,
            required_columns=body.required_columns,
            status="active",
        )
        session.add(source)
        await session.flush()
    return {
        "id": str(source.id),
        "name": source.name,
        "spreadsheet_id": source.spreadsheet_id,
        "worksheet_name": source.worksheet_name,
        "schema_version": source.schema_version,
        "status": source.status,
    }


@router.post(
    "/sources/{source_id}/reconcile",
    status_code=status.HTTP_202_ACCEPTED,
    dependencies=[Depends(require_admin_api_key)],
)
async def trigger_manual_reconciliation(
    source_id: uuid.UUID,
    session: AsyncSession = Depends(get_db_session),
) -> dict[str, object]:
    source_repo = SourceRepository()
    run_repo = RunRepository()
    settings = get_settings()
    async with session.begin():
        source = await source_repo.get_source(session, source_id)
        if source is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Source not found")
        req = await run_repo.enqueue_request(
            session,
            source_id=source_id,
            trigger_type="manual",
            debounce_seconds=0,
            max_debounce_seconds=settings.ingestion_max_debounce_seconds,
            priority=20,
        )
    embedded_worker_controller.wake()
    return {
        "request_id": str(req.id),
        "source_id": str(source_id),
        "status": req.status,
        "generation": req.generation,
        "trigger_type": req.trigger_type,
    }


@router.get(
    "/sources/{source_id}/runs",
    dependencies=[Depends(require_admin_api_key)],
)
async def list_source_runs(
    source_id: uuid.UUID,
    limit: int = Query(default=20, ge=1, le=100),
    session: AsyncSession = Depends(get_db_session),
) -> list[dict[str, object]]:
    run_repo = RunRepository()
    runs = await run_repo.list_recent_runs(session, source_id, limit=limit)
    return [
        {
            "id": str(r.id),
            "source_id": str(r.source_id),
            "request_id": str(r.request_id) if r.request_id else None,
            "trigger_type": r.trigger_type,
            "status": r.status,
            "lease_generation": r.lease_generation,
            "consistency_status": r.consistency_status,
            "started_at": r.started_at.isoformat(),
            "completed_at": r.completed_at.isoformat() if r.completed_at else None,
            "rows_received": r.rows_received,
            "rows_valid": r.rows_valid,
            "rows_invalid": r.rows_invalid,
            "rows_new": r.rows_new,
            "rows_modified": r.rows_modified,
            "rows_unchanged": r.rows_unchanged,
            "rows_missing": r.rows_missing,
            "error_code": r.error_code,
            "error_message": r.error_message,
        }
        for r in runs
    ]


@router.get(
    "/sources/{source_id}/anomalies",
    dependencies=[Depends(require_admin_api_key)],
)
async def list_source_anomalies(
    source_id: uuid.UUID,
    status_filter: Optional[Literal["open", "reviewed", "resolved"]] = Query(
        default=None, alias="status"
    ),
    limit: int = Query(default=50, ge=1, le=200),
    session: AsyncSession = Depends(get_db_session),
) -> list[dict[str, object]]:
    stmt = (
        select(IngestionAnomaly)
        .where(IngestionAnomaly.source_id == source_id)
        .order_by(IngestionAnomaly.created_at.desc())
        .limit(limit)
    )
    if status_filter is not None:
        stmt = stmt.where(IngestionAnomaly.status == status_filter)
    anomalies = (await session.execute(stmt)).scalars().all()
    return [
        {
            "id": str(a.id),
            "source_id": str(a.source_id),
            "run_id": str(a.run_id),
            "anomaly_type": a.anomaly_type,
            "severity": a.severity,
            "status": a.status,
            "details": a.details,
            "reviewed_by": a.reviewed_by,
            "reviewed_at": a.reviewed_at.isoformat() if a.reviewed_at else None,
            "created_at": a.created_at.isoformat(),
        }
        for a in anomalies
    ]


@router.post(
    "/anomalies/{anomaly_id}/review",
    dependencies=[Depends(require_admin_api_key)],
)
async def review_anomaly(
    anomaly_id: uuid.UUID,
    body: ReviewAnomalyRequest,
    session: AsyncSession = Depends(get_db_session),
) -> dict[str, object]:
    async with session.begin():
        anomaly = await session.get(IngestionAnomaly, anomaly_id, with_for_update=True)
        if anomaly is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Anomaly not found")
        anomaly.status = body.status
        anomaly.reviewed_by = body.reviewed_by
        anomaly.reviewed_at = utc_now()
    return {
        "id": str(anomaly.id),
        "status": anomaly.status,
        "reviewed_by": anomaly.reviewed_by,
        "reviewed_at": anomaly.reviewed_at.isoformat() if anomaly.reviewed_at else None,
    }
