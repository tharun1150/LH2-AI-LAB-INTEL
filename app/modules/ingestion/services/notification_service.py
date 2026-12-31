from dataclasses import dataclass
from typing import Optional

from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings, get_settings
from app.core.security import verify_channel_token
from app.database.base import utc_now
from app.models.notification_event import NotificationEvent
from app.modules.ingestion.repositories.run_repository import RunRepository
from app.modules.ingestion.repositories.source_repository import SourceRepository


@dataclass(frozen=True)
class NotificationResult:
    outcome: str  # accepted | duplicate | ignored_sync | rejected
    detail: str
    request_id: Optional[str] = None


class NotificationService:
    """Validates Google Drive push notifications and creates durable reconciliation requests."""

    def __init__(
        self,
        source_repo: Optional[SourceRepository] = None,
        run_repo: Optional[RunRepository] = None,
        settings: Optional[Settings] = None,
    ) -> None:
        self._source_repo = source_repo or SourceRepository()
        self._run_repo = run_repo or RunRepository()
        self._settings = settings or get_settings()

    async def handle_drive_notification(
        self,
        session: AsyncSession,
        *,
        channel_id: Optional[str],
        resource_id: Optional[str],
        resource_state: Optional[str],
        channel_token: Optional[str],
        message_number: Optional[str],
    ) -> NotificationResult:
        if not channel_id or not resource_id or not resource_state:
            return NotificationResult(outcome="rejected", detail="Missing required Drive headers")

        channel = await self._source_repo.get_channel_by_id(session, channel_id)
        if channel is None or channel.status != "active":
            return NotificationResult(outcome="rejected", detail="Unknown or inactive channel")

        if channel.resource_id != resource_id:
            return NotificationResult(outcome="rejected", detail="Resource ID mismatch")

        if not verify_channel_token(channel_token, channel.channel_token_hash):
            return NotificationResult(outcome="rejected", detail="Invalid channel token")

        if channel.expires_at <= utc_now():
            channel.status = "expired"
            await session.flush()
            return NotificationResult(outcome="rejected", detail="Channel has expired")

        # Record & deduplicate notification event when provider message_number is supplied.
        now = utc_now()
        is_sync = resource_state.lower() == "sync"
        insert_stmt = (
            pg_insert(NotificationEvent)
            .values(
                source_id=channel.source_id,
                channel_id=channel_id,
                resource_id=resource_id,
                resource_state=resource_state,
                message_number=message_number,
                received_at=now,
                processed_at=now if is_sync else None,
                status="ignored" if is_sync else "received",
            )
            .on_conflict_do_nothing(
                index_elements=[
                    NotificationEvent.channel_id,
                    NotificationEvent.message_number,
                ],
                index_where=NotificationEvent.message_number.is_not(None),
            )
            .returning(NotificationEvent.id)
        )
        event_id = (await session.execute(insert_stmt)).scalar_one_or_none()
        if event_id is None:
            return NotificationResult(outcome="duplicate", detail="Duplicate notification ignored")

        if is_sync:
            return NotificationResult(outcome="ignored_sync", detail="Sync handshake acknowledged")

        req = await self._run_repo.enqueue_request(
            session,
            source_id=channel.source_id,
            trigger_type="drive_notification",
            debounce_seconds=self._settings.ingestion_debounce_seconds,
            max_debounce_seconds=self._settings.ingestion_max_debounce_seconds,
            priority=10,
        )

        event = await session.get(NotificationEvent, event_id)
        if event is not None:
            event.status = "processed"
            event.processed_at = utc_now()
            await session.flush()

        return NotificationResult(
            outcome="accepted",
            detail="Reconciliation requested",
            request_id=str(req.id),
        )
