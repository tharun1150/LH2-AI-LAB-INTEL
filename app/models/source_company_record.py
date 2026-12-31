import uuid
from datetime import datetime
from typing import Optional

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.database.base import Base, TimestampMixin


class SourceCompanyRecord(Base, TimestampMixin):
    __tablename__ = "source_company_records"
    __table_args__ = (
        UniqueConstraint("source_id", "source_row_id", name="uq_source_company_identity"),
        CheckConstraint("consecutive_missing_count >= 0", name="missing_count_non_negative"),
        CheckConstraint(
            "source_status IN ('active', 'suspected_missing', 'inactive')",
            name="source_status",
        ),
        Index("idx_source_records_company", "company_id"),
        Index(
            "idx_source_records_active",
            "source_id",
            "source_row_id",
            postgresql_where=text("source_status = 'active'"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    source_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("data_sources.id", ondelete="RESTRICT"), nullable=False
    )
    source_row_id: Mapped[str] = mapped_column(String(150), nullable=False)
    company_id: Mapped[Optional[uuid.UUID]] = mapped_column(
        UUID(as_uuid=True), ForeignKey("companies.id", ondelete="RESTRICT"), nullable=True
    )
    source_company_name: Mapped[str] = mapped_column(String(255), nullable=False)
    source_website: Mapped[str] = mapped_column(Text, nullable=False)
    source_description: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    source_notes: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    company_data_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    metadata_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    source_status: Mapped[str] = mapped_column(
        String(20), nullable=False, default="active", server_default="active"
    )
    last_seen_snapshot_id: Mapped[Optional[uuid.UUID]] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey(
            "ingestion_snapshots.id",
            ondelete="SET NULL",
            name="fk_src_company_last_snapshot",
        ),
        nullable=True,
    )
    last_seen_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    consecutive_missing_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
