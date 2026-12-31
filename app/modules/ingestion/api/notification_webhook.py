import uuid
from typing import Optional

from fastapi import APIRouter, Depends, Header, HTTPException, Query, status
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.security import require_admin_api_key
from app.database.session import get_db_session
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
) -> dict[str, str]:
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
            status="active",
        )
        session.add(source)
        await session.flush()
    return {
        "id": str(source.id),
        "name": source.name,
        "spreadsheet_id": source.spreadsheet_id,
        "worksheet_name": source.worksheet_name,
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
) -> dict[str, str]:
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
    return {
        "request_id": str(req.id),
        "source_id": str(source_id),
        "status": req.status,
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
