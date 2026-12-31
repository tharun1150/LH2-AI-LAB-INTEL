import uuid
from datetime import datetime
from typing import Any, Optional

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    ForeignKey,
    Integer,
    String,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.database.base import Base, utc_now


class StagedCompanyRecord(Base):
    __tablename__ = "staged_company_records"
    __table_args__ = (
        UniqueConstraint("snapshot_id", "source_row_id", name="uq_staged_snapshot_row_id"),
        CheckConstraint("row_number >= 1", name="row_number_positive"),
        CheckConstraint(
            "validation_status IN ('valid', 'invalid')",
            name="validation_status",
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    snapshot_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("ingestion_snapshots.id", ondelete="CASCADE"),
        nullable=False,
    )
    source_row_id: Mapped[str] = mapped_column(String(150), nullable=False)
    row_number: Mapped[int] = mapped_column(Integer, nullable=False)
    raw_data: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    normalized_data: Mapped[Optional[dict[str, Any]]] = mapped_column(JSONB, nullable=True)
    company_data_hash: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    metadata_hash: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    validation_status: Mapped[str] = mapped_column(String(20), nullable=False)
    validation_errors: Mapped[list[Any]] = mapped_column(
        JSONB, nullable=False, default=list, server_default=text("'[]'::jsonb")
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now, server_default=func.now()
    )
