import uuid
from datetime import datetime
from typing import Any, Optional

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    Numeric,
    String,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.database.base import Base, utc_now


class TargetProfileModel(Base):
    __tablename__ = "target_profiles"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    name: Mapped[str] = mapped_column(String(150), nullable=False, unique=True)
    active_version: Mapped[int] = mapped_column(
        Integer, nullable=False, default=1, server_default="1"
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now, server_default=func.now()
    )


class TargetProfileVersionModel(Base):
    __tablename__ = "target_profile_versions"
    __table_args__ = (
        UniqueConstraint("profile_id", "version", name="uq_target_profile_version"),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    profile_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("target_profiles.id", ondelete="CASCADE", name="fk_tp_versions_profile"),
        nullable=False,
    )
    version: Mapped[int] = mapped_column(Integer, nullable=False)
    description: Mapped[str] = mapped_column(Text, nullable=False)
    criteria: Mapped[list[Any]] = mapped_column(JSONB, nullable=False)
    weights: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    thresholds: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    freshness_rules: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    evidence_requirements: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now, server_default=func.now()
    )


class ResearchRun(Base):
    __tablename__ = "research_runs"
    __table_args__ = (
        CheckConstraint(
            "status IN ('started', 'collecting_evidence', 'evaluating', 'completed', 'insufficient_data', 'failed')",
            name="status",
        ),
        Index("idx_research_runs_company_started", "company_id", text("started_at DESC")),
        Index(
            "idx_research_runs_source_started",
            "source_company_record_id",
            text("started_at DESC"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    company_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("companies.id", ondelete="RESTRICT"), nullable=False
    )
    source_company_record_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("source_company_records.id", ondelete="RESTRICT", name="fk_research_runs_src_rec"),
        nullable=False,
    )
    intelligence_job_id: Mapped[Optional[uuid.UUID]] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("intelligence_jobs.id", ondelete="SET NULL", name="fk_research_runs_job"),
        nullable=True,
    )
    input_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    profile_version: Mapped[int] = mapped_column(
        Integer, nullable=False, default=1, server_default="1"
    )
    status: Mapped[str] = mapped_column(
        String(30), nullable=False, default="started", server_default="started"
    )
    browser_verified: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("false")
    )
    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now, server_default=func.now()
    )
    completed_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    failure_reason: Mapped[Optional[str]] = mapped_column(Text, nullable=True)


class SignalTask(Base):
    __tablename__ = "signal_tasks"
    __table_args__ = (
        UniqueConstraint("research_run_id", "signal_key", name="uq_signal_task_run_key"),
        CheckConstraint(
            "signal_key IN ('official_website', 'external_market', 'browser_verification')",
            name="signal_key",
        ),
        CheckConstraint(
            "collection_method IN ('httpx', 'rss', 'playwright')",
            name="collection_method",
        ),
        CheckConstraint(
            "status IN ('pending', 'running', 'completed', 'failed')",
            name="status",
        ),
        CheckConstraint("attempt_count >= 0", name="attempt_count_non_negative"),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    research_run_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("research_runs.id", ondelete="CASCADE", name="fk_signal_tasks_research_run"),
        nullable=False,
    )
    signal_key: Mapped[str] = mapped_column(String(40), nullable=False)
    collection_method: Mapped[str] = mapped_column(String(30), nullable=False)
    status: Mapped[str] = mapped_column(
        String(20), nullable=False, default="pending", server_default="pending"
    )
    attempt_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    items_collected: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    error_message: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    metadata_json: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb")
    )
    started_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    completed_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )


class EvidenceRecord(Base):
    __tablename__ = "evidence_records"
    __table_args__ = (
        UniqueConstraint("research_run_id", "content_hash", name="uq_evidence_run_content_hash"),
        CheckConstraint(
            "source_type IN ('official_website', 'careers_page', 'independent_news', 'press_release', 'other')",
            name="source_type",
        ),
        CheckConstraint(
            "collection_method IN ('playwright', 'httpx', 'rss', 'manual')",
            name="collection_method",
        ),
        CheckConstraint(
            "verification_status IN ('verified', 'weak', 'rejected')",
            name="verification_status",
        ),
        Index("idx_evidence_run_id", "research_run_id"),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    research_run_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("research_runs.id", ondelete="CASCADE", name="fk_evidence_research_run"),
        nullable=False,
    )
    source_url: Mapped[str] = mapped_column(Text, nullable=False)
    canonical_url: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    source_domain: Mapped[str] = mapped_column(String(255), nullable=False)
    publisher_name: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    origin_group: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    page_title: Mapped[Optional[str]] = mapped_column(String(500), nullable=True)
    source_type: Mapped[str] = mapped_column(String(40), nullable=False)
    collection_method: Mapped[str] = mapped_column(String(30), nullable=False)
    signal_type: Mapped[str] = mapped_column(String(50), nullable=False)
    normalized_claim: Mapped[str] = mapped_column(Text, nullable=False)
    source_excerpt: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    raw_content_reference: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    content_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    is_independent: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("false")
    )
    relevance_score: Mapped[Optional[float]] = mapped_column(Numeric(4, 3), nullable=True)
    verification_status: Mapped[str] = mapped_column(
        String(20), nullable=False, default="verified", server_default="verified"
    )
    criterion_tags: Mapped[list[Any]] = mapped_column(
        JSONB, nullable=False, default=list, server_default=text("'[]'::jsonb")
    )
    quality_flags: Mapped[list[Any]] = mapped_column(
        JSONB, nullable=False, default=list, server_default=text("'[]'::jsonb")
    )
    published_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    collected_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now, server_default=func.now()
    )


class Verdict(Base):
    __tablename__ = "verdicts"
    __table_args__ = (
        CheckConstraint(
            "fit IN ('fit', 'partial_fit', 'not_fit', 'needs_review', 'insufficient_data')",
            name="fit",
        ),
        CheckConstraint(
            "confidence IN ('low', 'medium', 'high')",
            name="confidence",
        ),
        CheckConstraint("fit_score >= 0 AND fit_score <= 100", name="fit_score_range"),
        CheckConstraint(
            "confidence_score >= 0 AND confidence_score <= 1",
            name="confidence_score_range",
        ),
        Index("idx_verdicts_run_created", "research_run_id", text("created_at DESC")),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    research_run_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("research_runs.id", ondelete="CASCADE", name="fk_verdicts_research_run"),
        nullable=False,
        unique=True,
    )
    fit: Mapped[str] = mapped_column(String(20), nullable=False)
    confidence: Mapped[str] = mapped_column(String(20), nullable=False)
    confidence_score: Mapped[float] = mapped_column(
        Numeric(4, 3), nullable=False, default=0.5, server_default="0.500"
    )
    fit_score: Mapped[int] = mapped_column(Integer, nullable=False)
    backend_score: Mapped[float] = mapped_column(
        Numeric(6, 2), nullable=False, default=0.0, server_default="0.00"
    )
    reasoning: Mapped[str] = mapped_column(Text, nullable=False)
    criterion_assessments: Mapped[list[Any]] = mapped_column(
        JSONB, nullable=False, default=list, server_default=text("'[]'::jsonb")
    )
    missing_information: Mapped[list[Any]] = mapped_column(
        JSONB, nullable=False, default=list, server_default=text("'[]'::jsonb")
    )
    follow_up_question: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    llm_provider: Mapped[str] = mapped_column(String(40), nullable=False)
    llm_model: Mapped[str] = mapped_column(String(100), nullable=False)
    prompt_version: Mapped[str] = mapped_column(String(30), nullable=False)
    profile_version: Mapped[int] = mapped_column(
        Integer, nullable=False, default=1, server_default="1"
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now, server_default=func.now()
    )


class VerdictEvidence(Base):
    __tablename__ = "verdict_evidence"
    __table_args__ = (
        UniqueConstraint("verdict_id", "evidence_id", name="uq_verdict_evidence_link"),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    verdict_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("verdicts.id", ondelete="CASCADE", name="fk_verdict_evidence_verdict"),
        nullable=False,
    )
    evidence_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("evidence_records.id", ondelete="CASCADE", name="fk_verdict_evidence_evidence"),
        nullable=False,
    )
    claim_supported: Mapped[str] = mapped_column(Text, nullable=False)


class SheetSyncLog(Base):
    __tablename__ = "sheet_sync_logs"
    __table_args__ = (
        CheckConstraint(
            "status IN ('pending', 'synced', 'skipped_stale', 'failed')",
            name="status",
        ),
        CheckConstraint("attempt_count >= 0", name="attempt_count_non_negative"),
        Index("idx_sheet_sync_logs_verdict", "verdict_id"),
        Index(
            "idx_sheet_sync_logs_verdict_created",
            "verdict_id",
            text("created_at DESC"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    verdict_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("verdicts.id", ondelete="CASCADE", name="fk_sheet_sync_logs_verdict"),
        nullable=False,
    )
    source_company_record_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("source_company_records.id", ondelete="RESTRICT", name="fk_sheet_sync_logs_src_rec"),
        nullable=False,
    )
    status: Mapped[str] = mapped_column(
        String(20), nullable=False, default="pending", server_default="pending"
    )
    attempt_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    last_error: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    synced_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now, server_default=func.now()
    )


class PipelineBatch(Base):
    __tablename__ = "batches"
    __table_args__ = (
        CheckConstraint(
            "trigger_type IN ('scheduled', 'manual', 'on_demand')",
            name="trigger_type",
        ),
        CheckConstraint(
            "status IN ('pending', 'running', 'completed', 'completed_with_errors', 'failed', 'cancelled')",
            name="status",
        ),
        Index("idx_batches_started_at", text("started_at DESC")),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    batch_number: Mapped[str] = mapped_column(String(100), nullable=False, unique=True)
    trigger_type: Mapped[str] = mapped_column(
        String(30), nullable=False, default="on_demand", server_default="on_demand"
    )
    status: Mapped[str] = mapped_column(
        String(40), nullable=False, default="running", server_default="running"
    )
    total_companies: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    new_companies: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    changed_companies: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    unchanged_companies: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    completed_companies: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    failed_companies: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    needs_review: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    started_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    completed_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    duration_seconds: Mapped[Optional[float]] = mapped_column(
        Numeric(12, 3), nullable=True
    )
    last_error: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now, server_default=func.now()
    )


class StageRun(Base):
    __tablename__ = "stage_runs"
    __table_args__ = (
        CheckConstraint(
            "stage_name IN ('ingestion', 'enrichment', 'http', 'rss', 'browser', 'evaluation', 'sheet_sync')",
            name="stage_name",
        ),
        CheckConstraint(
            "status IN ('pending', 'running', 'completed', 'failed', 'blocked', 'skipped')",
            name="status",
        ),
        CheckConstraint("attempt_number >= 1", name="attempt_positive"),
        Index("idx_stage_runs_job_stage", "company_job_id", "stage_name"),
        Index("idx_stage_runs_batch_id", "batch_id"),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    company_job_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("intelligence_jobs.id", ondelete="CASCADE", name="fk_stage_runs_job"),
        nullable=False,
    )
    batch_id: Mapped[Optional[uuid.UUID]] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("batches.id", ondelete="SET NULL", name="fk_stage_runs_batch"),
        nullable=True,
    )
    stage_name: Mapped[str] = mapped_column(String(50), nullable=False)
    status: Mapped[str] = mapped_column(
        String(30), nullable=False, default="pending", server_default="pending"
    )
    started_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    completed_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    duration_seconds: Mapped[Optional[float]] = mapped_column(
        Numeric(12, 3), nullable=True
    )
    attempt_number: Mapped[int] = mapped_column(
        Integer, nullable=False, default=1, server_default="1"
    )
    error_message: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now, server_default=func.now()
    )
