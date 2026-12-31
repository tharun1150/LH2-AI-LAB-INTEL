import uuid
from typing import Optional

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.spreadsheet_source import DataSource, SourceChannel, SourceCheckpoint


class SourceRepository:
    async def get_source(self, session: AsyncSession, source_id: uuid.UUID) -> Optional[DataSource]:
        return await session.get(DataSource, source_id)

    async def list_active_sources(self, session: AsyncSession) -> list[DataSource]:
        result = await session.execute(
            select(DataSource).where(DataSource.status == "active").order_by(DataSource.created_at)
        )
        return list(result.scalars().all())

    async def get_source_by_spreadsheet_id(
        self,
        session: AsyncSession,
        spreadsheet_id: str,
        *,
        provider: str = "google_sheets",
    ) -> Optional[DataSource]:
        result = await session.execute(
            select(DataSource).where(
                DataSource.provider == provider,
                DataSource.spreadsheet_id == spreadsheet_id,
            )
        )
        return result.scalar_one_or_none()

    async def get_channel_by_id(
        self, session: AsyncSession, channel_id: str
    ) -> Optional[SourceChannel]:
        result = await session.execute(
            select(SourceChannel).where(SourceChannel.channel_id == channel_id)
        )
        return result.scalar_one_or_none()

    async def advance_checkpoint(
        self,
        session: AsyncSession,
        *,
        source_id: uuid.UUID,
        run_id: uuid.UUID,
        snapshot_id: uuid.UUID,
        source_revision: Optional[str],
        verified_at,
    ) -> None:
        stmt = (
            pg_insert(SourceCheckpoint)
            .values(
                source_id=source_id,
                last_successful_run_id=run_id,
                last_processed_revision=source_revision,
                last_verified_at=verified_at,
                last_snapshot_id=snapshot_id,
            )
            .on_conflict_do_update(
                index_elements=[SourceCheckpoint.source_id],
                set_={
                    "last_successful_run_id": run_id,
                    "last_processed_revision": source_revision,
                    "last_verified_at": verified_at,
                    "last_snapshot_id": snapshot_id,
                },
            )
        )
        await session.execute(stmt)
