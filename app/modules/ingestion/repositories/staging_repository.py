import uuid
from datetime import timedelta
from typing import Any

from sqlalchemy import delete
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.database.base import utc_now
from app.models.ingestion_run import IngestionSnapshot
from app.models.staged_company import StagedCompanyRecord


class StagingRepository:
    async def create_snapshot(
        self,
        session: AsyncSession,
        *,
        run_id: uuid.UUID,
        source_revision: str | None,
        source_revision_before: str | None,
        source_revision_after: str | None,
        consistency_status: str,
        started_read_at,
        completed_read_at,
        is_complete: bool,
        schema_hash: str,
        row_count: int,
        content_hash: str | None,
    ) -> IngestionSnapshot:
        snapshot = IngestionSnapshot(
            run_id=run_id,
            source_revision=source_revision,
            source_revision_before=source_revision_before,
            source_revision_after=source_revision_after,
            consistency_status=consistency_status,
            started_read_at=started_read_at,
            completed_read_at=completed_read_at,
            is_complete=is_complete,
            schema_hash=schema_hash,
            row_count=row_count,
            content_hash=content_hash,
        )
        session.add(snapshot)
        await session.flush()
        return snapshot

    async def bulk_insert_staged_rows(
        self,
        session: AsyncSession,
        *,
        snapshot_id: uuid.UUID,
        rows: list[dict[str, Any]],
        batch_size: int = 500,
    ) -> None:
        if not rows:
            return
        for start in range(0, len(rows), batch_size):
            batch = [
                {
                    "id": uuid.uuid4(),
                    "snapshot_id": snapshot_id,
                    **row,
                }
                for row in rows[start : start + batch_size]
            ]
            await session.execute(pg_insert(StagedCompanyRecord).values(batch))

    async def purge_expired_staged_rows(
        self, session: AsyncSession, *, retention_days: int
    ) -> int:
        cutoff = utc_now() - timedelta(days=retention_days)
        result = await session.execute(
            delete(StagedCompanyRecord).where(StagedCompanyRecord.created_at < cutoff)
        )
        return result.rowcount or 0
