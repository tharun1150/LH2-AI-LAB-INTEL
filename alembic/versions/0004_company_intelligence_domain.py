"""Add Domain 7 company intelligence tables (research_runs, evidence_records, verdicts, verdict_evidence, sheet_sync_logs).

Revision ID: 0004_company_intelligence_domain
Revises: 0003_intelligence_execution
Create Date: 2026-12-31
"""

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision: str = "0004_company_intelligence_domain"
down_revision: Union[str, None] = "0003_intelligence_execution"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # 16. research_runs
    op.create_table(
        "research_runs",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("company_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("source_company_record_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("intelligence_job_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("input_hash", sa.String(length=64), nullable=False),
        sa.Column("profile_version", sa.Integer(), server_default="1", nullable=False),
        sa.Column("status", sa.String(length=30), server_default="started", nullable=False),
        sa.Column(
            "started_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("failure_reason", sa.Text(), nullable=True),
        sa.ForeignKeyConstraint(
            ["company_id"],
            ["companies.id"],
            name="fk_research_runs_company_id_companies",
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["source_company_record_id"],
            ["source_company_records.id"],
            name="fk_research_runs_src_rec",
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["intelligence_job_id"],
            ["intelligence_jobs.id"],
            name="fk_research_runs_job",
            ondelete="SET NULL",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_research_runs"),
        sa.CheckConstraint(
            "status IN ('started', 'collecting_evidence', 'evaluating', 'completed', 'insufficient_data', 'failed')",
            name="ck_research_runs_status",
        ),
    )
    op.create_index(
        "idx_research_runs_company_started",
        "research_runs",
        ["company_id", sa.text("started_at DESC")],
        unique=False,
    )

    # 17. evidence_records
    op.create_table(
        "evidence_records",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("research_run_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("source_url", sa.Text(), nullable=False),
        sa.Column("source_domain", sa.String(length=255), nullable=False),
        sa.Column("source_type", sa.String(length=40), nullable=False),
        sa.Column("collection_method", sa.String(length=30), nullable=False),
        sa.Column("signal_type", sa.String(length=50), nullable=False),
        sa.Column("normalized_claim", sa.Text(), nullable=False),
        sa.Column("raw_content_reference", sa.Text(), nullable=True),
        sa.Column("content_hash", sa.String(length=64), nullable=False),
        sa.Column(
            "is_independent",
            sa.Boolean(),
            server_default=sa.text("false"),
            nullable=False,
        ),
        sa.Column("relevance_score", sa.Numeric(precision=4, scale=3), nullable=True),
        sa.Column(
            "quality_flags",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
        ),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "collected_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["research_run_id"],
            ["research_runs.id"],
            name="fk_evidence_research_run",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_evidence_records"),
        sa.UniqueConstraint(
            "research_run_id",
            "content_hash",
            name="uq_evidence_run_content_hash",
        ),
        sa.CheckConstraint(
            "source_type IN ('official_website', 'careers_page', 'independent_news', 'press_release', 'other')",
            name="ck_evidence_records_source_type",
        ),
        sa.CheckConstraint(
            "collection_method IN ('playwright', 'httpx', 'rss', 'manual')",
            name="ck_evidence_records_collection_method",
        ),
    )
    op.create_index("idx_evidence_run_id", "evidence_records", ["research_run_id"], unique=False)

    # 18. verdicts
    op.create_table(
        "verdicts",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("research_run_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("fit", sa.String(length=20), nullable=False),
        sa.Column("confidence", sa.String(length=20), nullable=False),
        sa.Column("fit_score", sa.Integer(), nullable=False),
        sa.Column("reasoning", sa.Text(), nullable=False),
        sa.Column(
            "criterion_assessments",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
        ),
        sa.Column(
            "missing_information",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
        ),
        sa.Column("follow_up_question", sa.Text(), nullable=True),
        sa.Column("llm_provider", sa.String(length=40), nullable=False),
        sa.Column("llm_model", sa.String(length=100), nullable=False),
        sa.Column("prompt_version", sa.String(length=30), nullable=False),
        sa.Column("profile_version", sa.Integer(), server_default="1", nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["research_run_id"],
            ["research_runs.id"],
            name="fk_verdicts_research_run",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_verdicts"),
        sa.UniqueConstraint("research_run_id", name="uq_verdicts_research_run_id"),
        sa.CheckConstraint(
            "fit IN ('fit', 'partial_fit', 'not_fit', 'insufficient_data')",
            name="ck_verdicts_fit",
        ),
        sa.CheckConstraint(
            "confidence IN ('low', 'medium', 'high')",
            name="ck_verdicts_confidence",
        ),
        sa.CheckConstraint(
            "fit_score >= 0 AND fit_score <= 100",
            name="ck_verdicts_fit_score_range",
        ),
    )

    # 19. verdict_evidence
    op.create_table(
        "verdict_evidence",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("verdict_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("evidence_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("claim_supported", sa.Text(), nullable=False),
        sa.ForeignKeyConstraint(
            ["verdict_id"],
            ["verdicts.id"],
            name="fk_verdict_evidence_verdict",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["evidence_id"],
            ["evidence_records.id"],
            name="fk_verdict_evidence_evidence",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_verdict_evidence"),
        sa.UniqueConstraint("verdict_id", "evidence_id", name="uq_verdict_evidence_link"),
    )

    # 20. sheet_sync_logs
    op.create_table(
        "sheet_sync_logs",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("verdict_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("source_company_record_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("status", sa.String(length=20), server_default="pending", nullable=False),
        sa.Column("attempt_count", sa.Integer(), server_default="0", nullable=False),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.Column("synced_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["verdict_id"],
            ["verdicts.id"],
            name="fk_sheet_sync_logs_verdict",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["source_company_record_id"],
            ["source_company_records.id"],
            name="fk_sheet_sync_logs_src_rec",
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_sheet_sync_logs"),
        sa.CheckConstraint(
            "status IN ('pending', 'synced', 'skipped_stale', 'failed')",
            name="ck_sheet_sync_logs_status",
        ),
        sa.CheckConstraint(
            "attempt_count >= 0",
            name="ck_sheet_sync_logs_attempt_count_non_negative",
        ),
    )
    op.create_index("idx_sheet_sync_logs_verdict", "sheet_sync_logs", ["verdict_id"], unique=False)


def downgrade() -> None:
    op.drop_index("idx_sheet_sync_logs_verdict", table_name="sheet_sync_logs")
    op.drop_table("sheet_sync_logs")
    op.drop_table("verdict_evidence")
    op.drop_table("verdicts")
    op.drop_index("idx_evidence_run_id", table_name="evidence_records")
    op.drop_table("evidence_records")
    op.drop_index("idx_research_runs_company_started", table_name="research_runs")
    op.drop_table("research_runs")
