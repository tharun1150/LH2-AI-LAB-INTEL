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
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.database.base import Base, TimestampMixin, utc_now


class DataSource(Base, TimestampMixin):
    __tablename__ = "data_sources"
    __table_args__ = (
        UniqueConstraint("provider", "spreadsheet_id", name="uq_data_sources_provider_spreadsheet"),
        CheckConstraint(
            "status IN ('active', 'paused', 'disabled')",
            name="status",
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    name: Mapped[str] = mapped_column(String(150), nullable=False)
    provider: Mapped[str] = mapped_column(
        String(30), nullable=False, default="google_sheets", server_default="google_sheets"
    )
    spreadsheet_id: Mapped[str] = mapped_column(String(255), nullable=False)
    worksheet_name: Mapped[str] = mapped_column(String(150), nullable=False)
    range_config: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb")
    )
    schema_version: Mapped[int] = mapped_column(
        nullable=False, default=1, server_default="1"
    )
    column_mapping: Mapped[dict[str, str]] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb")
    )
    required_columns: Mapped[list[str]] = mapped_column(
        JSONB,
        nullable=False,
        default=lambda: ["source_row_id", "company_name", "website"],
        server_default=text("""'["source_row_id", "company_name", "website"]'::jsonb"""),
    )
    schema_hash: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    last_validated_schema_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    status: Mapped[str] = mapped_column(
        String(20), nullable=False, default="active", server_default="active"
    )

    channels: Mapped[list["SourceChannel"]] = relationship(back_populates="source")
    checkpoint: Mapped[Optional["SourceCheckpoint"]] = relationship(
        back_populates="source", uselist=False
    )


class SourceChannel(Base):
    __tablename__ = "source_channels"
    __table_args__ = (
        CheckConstraint(
            "status IN ('active', 'expired', 'stopped')",
            name="status",
        ),
        Index(
            "idx_source_channels_expiry",
            "expires_at",
            postgresql_where=text("status = 'active'"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    source_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("data_sources.id", ondelete="CASCADE"), nullable=False
    )
    channel_id: Mapped[str] = mapped_column(String(255), nullable=False, unique=True)
    resource_id: Mapped[str] = mapped_column(String(255), nullable=False)
    channel_token_hash: Mapped[str] = mapped_column(String(255), nullable=False)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    status: Mapped[str] = mapped_column(
        String(20), nullable=False, default="active", server_default="active"
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now, server_default=func.now()
    )

    source: Mapped["DataSource"] = relationship(back_populates="channels")


class SourceCheckpoint(Base):
    __tablename__ = "source_checkpoints"

    source_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("data_sources.id", ondelete="CASCADE"), primary_key=True
    )
    last_successful_run_id: Mapped[Optional[uuid.UUID]] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey(
            "ingestion_runs.id",
            ondelete="SET NULL",
            use_alter=True,
            name="fk_source_checkpoints_last_run",
        ),
        nullable=True,
    )
    last_processed_revision: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    last_verified_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    last_snapshot_id: Mapped[Optional[uuid.UUID]] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey(
            "ingestion_snapshots.id",
            ondelete="SET NULL",
            use_alter=True,
            name="fk_source_checkpoints_last_snapshot",
        ),
        nullable=True,
    )

    source: Mapped["DataSource"] = relationship(back_populates="checkpoint")
