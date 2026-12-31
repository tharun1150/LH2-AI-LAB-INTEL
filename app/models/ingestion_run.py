import uuid
from datetime import datetime
from typing import Optional

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.database.base import Base, utc_now


class IngestionRun(Base):
    __tablename__ = "ingestion_runs"
    __table_args__ = (
        CheckConstraint(
            "trigger_type IN ('drive_notification', 'scheduled', 'manual')",
            name="trigger_type",
        ),
        CheckConstraint(
            "status IN ('started', 'reading', 'staging', 'reconciling', 'completed', 'retry_pending', 'failed')",
            name="status",
        ),
        CheckConstraint(
            "rows_received >= 0 AND rows_valid >= 0 AND rows_invalid >= 0 "
            "AND rows_new >= 0 AND rows_modified >= 0 AND rows_unchanged >= 0 "
            "AND rows_missing >= 0",
            name="row_counts_non_negative",
        ),
        Index("idx_runs_source_created", "source_id", text("started_at DESC")),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    source_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("data_sources.id", ondelete="CASCADE"), nullable=False
    )
    request_id: Mapped[Optional[uuid.UUID]] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("reconciliation_requests.id", ondelete="SET NULL"),
        nullable=True,
    )
    trigger_type: Mapped[str] = mapped_column(String(30), nullable=False)
    status: Mapped[str] = mapped_column(
        String(30), nullable=False, default="started", server_default="started"
    )
    lease_generation: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    consistency_status: Mapped[Optional[str]] = mapped_column(String(30), nullable=True)
    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now, server_default=func.now()
    )
    completed_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    rows_received: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    rows_valid: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    rows_invalid: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    rows_new: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    rows_modified: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    rows_unchanged: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    rows_missing: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    error_code: Mapped[Optional[str]] = mapped_column(String(100), nullable=True)
    error_message: Mapped[Optional[str]] = mapped_column(Text, nullable=True)

    snapshot: Mapped[Optional["IngestionSnapshot"]] = relationship(
        back_populates="run", uselist=False
    )


class IngestionSnapshot(Base):
    __tablename__ = "ingestion_snapshots"
    __table_args__ = (
        CheckConstraint("row_count >= 0", name="row_count_non_negative"),
        CheckConstraint(
            "consistency_status IN ('verified', 'unverified', 'changed_during_read')",
            name="consistency_status",
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    run_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("ingestion_runs.id", ondelete="CASCADE"),
        nullable=False,
        unique=True,
    )
    source_revision: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    source_revision_before: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    source_revision_after: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    consistency_status: Mapped[str] = mapped_column(
        String(30), nullable=False, default="unverified", server_default="unverified"
    )
    started_read_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    completed_read_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    is_complete: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("false")
    )
    schema_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    row_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    content_hash: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now, server_default=func.now()
    )

    run: Mapped["IngestionRun"] = relationship(back_populates="snapshot")
