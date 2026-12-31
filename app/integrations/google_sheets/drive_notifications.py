import asyncio
import uuid
from datetime import datetime, timedelta, timezone
from typing import Optional

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings, get_settings
from app.core.logging import get_logger
from app.core.security import generate_channel_token, hash_channel_token
from app.database.base import utc_now
from app.integrations.google_sheets.client import GoogleClientFactory, call_with_retry
from app.models.spreadsheet_source import DataSource, SourceChannel

logger = get_logger(__name__)


class DriveNotificationManager:
    """Manages Google Drive push notification channel lifecycle and renewal."""

    def __init__(
        self,
        client_factory: Optional[GoogleClientFactory] = None,
        settings: Optional[Settings] = None,
    ) -> None:
        self._client_factory = client_factory or GoogleClientFactory(settings)
        self._settings = settings or get_settings()

    def _watch_file_sync(
        self,
        *,
        spreadsheet_id: str,
        webhook_url: str,
        channel_id: str,
        channel_token: str,
        expiration_ms: int,
    ) -> dict[str, str]:
        drive = self._client_factory.build_drive_service()
        body = {
            "id": channel_id,
            "type": "web_hook",
            "address": webhook_url,
            "token": channel_token,
            "expiration": str(expiration_ms),
        }
        return call_with_retry(
            lambda: drive.files()
            .watch(fileId=spreadsheet_id, body=body, supportsAllDrives=True)
            .execute(),
            max_retries=self._settings.google_sheets_max_retries,
        )

    def _stop_channel_sync(self, *, channel_id: str, resource_id: str) -> None:
        drive = self._client_factory.build_drive_service()
        call_with_retry(
            lambda: drive.channels()
            .stop(body={"id": channel_id, "resourceId": resource_id})
            .execute(),
            max_retries=self._settings.google_sheets_max_retries,
        )

    async def register_channel(
        self,
        session: AsyncSession,
        source: DataSource,
        *,
        webhook_url: Optional[str] = None,
        ttl_seconds: Optional[int] = None,
    ) -> SourceChannel:
        target_url = webhook_url or self._settings.google_drive_webhook_url
        if not target_url:
            raise ValueError("GOOGLE_DRIVE_WEBHOOK_URL is required to register a Drive channel")

        ttl = ttl_seconds or self._settings.ingestion_channel_ttl_seconds
        channel_id = str(uuid.uuid4())
        raw_token = generate_channel_token()
        expires_at = utc_now() + timedelta(seconds=ttl)
        expiration_ms = int(expires_at.timestamp() * 1000)

        response = await asyncio.to_thread(
            self._watch_file_sync,
            spreadsheet_id=source.spreadsheet_id,
            webhook_url=target_url,
            channel_id=channel_id,
            channel_token=raw_token,
            expiration_ms=expiration_ms,
        )
        resource_id = response["resourceId"]
        raw_expiration = response.get("expiration")
        if raw_expiration:
            expires_at = datetime.fromtimestamp(int(raw_expiration) / 1000, tz=timezone.utc)

        channel = SourceChannel(
            source_id=source.id,
            channel_id=channel_id,
            resource_id=resource_id,
            channel_token_hash=hash_channel_token(raw_token),
            expires_at=expires_at,
            status="active",
        )
        session.add(channel)
        await session.flush()
        logger.info(
            "Registered Google Drive notification channel",
            extra={"source_id": str(source.id), "channel_id": channel_id, "expires_at": expires_at.isoformat()},
        )
        return channel

    async def renew_expiring_channels(
        self,
        session: AsyncSession,
        *,
        renew_before_seconds: Optional[int] = None,
    ) -> int:
        window = renew_before_seconds or self._settings.ingestion_channel_renew_before_seconds
        cutoff = utc_now() + timedelta(seconds=window)

        result = await session.execute(
            select(SourceChannel, DataSource)
            .join(DataSource, SourceChannel.source_id == DataSource.id)
            .where(
                SourceChannel.status == "active",
                SourceChannel.expires_at <= cutoff,
                DataSource.status == "active",
            )
        )
        renewed = 0
        for old_channel, source in result.all():
            await self.register_channel(session, source)
            old_channel.status = "stopped"
            try:
                await asyncio.to_thread(
                    self._stop_channel_sync,
                    channel_id=old_channel.channel_id,
                    resource_id=old_channel.resource_id,
                )
            except Exception as exc:  # Best-effort stop; old channel will expire naturally.
                logger.warning(
                    "Failed stopping old Drive notification channel",
                    extra={"channel_id": old_channel.channel_id, "error": str(exc)},
                )
            renewed += 1
        return renewed

    async def register_missing_channels(self, session: AsyncSession) -> int:
        """Create the first Drive watch channel for each active source that lacks one."""
        active_source_ids = select(SourceChannel.source_id).where(
            SourceChannel.status == "active"
        )
        result = await session.execute(
            select(DataSource)
            .where(
                DataSource.status == "active",
                ~DataSource.id.in_(active_source_ids),
            )
            .order_by(DataSource.created_at)
            .with_for_update(skip_locked=True)
        )

        registered = 0
        for source in result.scalars().all():
            try:
                # Isolate each external registration so one bad source does not block others.
                async with session.begin_nested():
                    await self.register_channel(session, source)
                registered += 1
            except Exception as exc:
                logger.exception(
                    "Failed registering missing Google Drive notification channel",
                    extra={"source_id": str(source.id), "error": str(exc)},
                )
        return registered
