import uuid
from datetime import datetime
from typing import Any, Optional

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    String,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.database.base import Base, utc_now


class SyncRunItem(Base):
    __tablename__ = "sync_run_items"
    __table_args__ = (
        UniqueConstraint("run_id", "source_row_id", name="uq_sync_run_item_identity"),
        CheckConstraint(
            "classification IN ('new', 'modified', 'unchanged', 'missing', 'invalid')",
            name="classification",
        ),
        CheckConstraint(
            "processing_status IN ('pending', 'applied', 'skipped', 'failed')",
            name="processing_status",
        ),
        Index("idx_sync_run_items_run_classification", "run_id", "classification"),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    run_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("ingestion_runs.id", ondelete="CASCADE"), nullable=False
    )
    source_record_id: Mapped[Optional[uuid.UUID]] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("source_company_records.id", ondelete="SET NULL"),
        nullable=True,
    )
    staged_record_id: Mapped[Optional[uuid.UUID]] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("staged_company_records.id", ondelete="SET NULL"),
        nullable=True,
    )
    source_row_id: Mapped[str] = mapped_column(String(150), nullable=False)
    classification: Mapped[str] = mapped_column(String(20), nullable=False)
    changed_fields: Mapped[list[Any]] = mapped_column(
        JSONB, nullable=False, default=list, server_default=text("'[]'::jsonb")
    )
    previous_hash: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    incoming_hash: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    processing_status: Mapped[str] = mapped_column(
        String(20), nullable=False, default="pending", server_default="pending"
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now, server_default=func.now()
    )
