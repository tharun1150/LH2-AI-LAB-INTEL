"""Harden intelligence domain: immutable target profiles, signal_tasks, evidence provenance, and verdict scoring.

Revision ID: 0005_signal_hardening
Revises: 0004_company_intelligence_domain
Create Date: 2026-12-31
"""

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision: str = "0005_signal_hardening"
down_revision: Union[str, None] = "0004_company_intelligence_domain"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # 1. Immutable target profiles & versions
    op.create_table(
        "target_profiles",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("name", sa.String(length=150), nullable=False),
        sa.Column("active_version", sa.Integer(), server_default="1", nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id", name="pk_target_profiles"),
        sa.UniqueConstraint("name", name="uq_target_profiles_name"),
    )
    op.create_table(
        "target_profile_versions",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("profile_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("version", sa.Integer(), nullable=False),
        sa.Column("description", sa.Text(), nullable=False),
        sa.Column("criteria", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("weights", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("thresholds", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("freshness_rules", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("evidence_requirements", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["profile_id"],
            ["target_profiles.id"],
            name="fk_tp_versions_profile",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_target_profile_versions"),
        sa.UniqueConstraint("profile_id", "version", name="uq_target_profile_version"),
    )

    # 2. research_runs browser_verified + independent signal_tasks tracking
    op.add_column(
        "research_runs",
        sa.Column(
            "browser_verified",
            sa.Boolean(),
            server_default=sa.text("false"),
            nullable=False,
        ),
    )
    op.create_table(
        "signal_tasks",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("research_run_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("signal_key", sa.String(length=40), nullable=False),
        sa.Column("collection_method", sa.String(length=30), nullable=False),
        sa.Column("status", sa.String(length=20), server_default="pending", nullable=False),
        sa.Column("attempt_count", sa.Integer(), server_default="0", nullable=False),
        sa.Column("items_collected", sa.Integer(), server_default="0", nullable=False),
        sa.Column("error_message", sa.Text(), nullable=True),
        sa.Column(
            "metadata_json",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
        ),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.ForeignKeyConstraint(
            ["research_run_id"],
            ["research_runs.id"],
            name="fk_signal_tasks_research_run",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_signal_tasks"),
        sa.UniqueConstraint("research_run_id", "signal_key", name="uq_signal_task_run_key"),
        sa.CheckConstraint(
            "signal_key IN ('official_website', 'external_market', 'browser_verification')",
            name="ck_signal_tasks_signal_key",
        ),
        sa.CheckConstraint(
            "collection_method IN ('httpx', 'rss', 'playwright')",
            name="ck_signal_tasks_collection_method",
        ),
        sa.CheckConstraint(
            "status IN ('pending', 'running', 'completed', 'failed')",
            name="ck_signal_tasks_status",
        ),
        sa.CheckConstraint(
            "attempt_count >= 0",
            name="ck_signal_tasks_attempt_count_non_negative",
        ),
    )

    # 3. Enrich evidence_records with publisher, origin grouping, excerpt, verification, criteria
    op.add_column(
        "evidence_records",
        sa.Column("canonical_url", sa.Text(), nullable=True),
    )
    op.add_column(
        "evidence_records",
        sa.Column("publisher_name", sa.String(length=255), nullable=True),
    )
    op.add_column(
        "evidence_records",
        sa.Column("origin_group", sa.String(length=64), nullable=True),
    )
    op.add_column(
        "evidence_records",
        sa.Column("page_title", sa.String(length=500), nullable=True),
    )
    op.add_column(
        "evidence_records",
        sa.Column("source_excerpt", sa.Text(), nullable=True),
    )
    op.add_column(
        "evidence_records",
        sa.Column(
            "verification_status",
            sa.String(length=20),
            server_default="verified",
            nullable=False,
        ),
    )
    op.add_column(
        "evidence_records",
        sa.Column(
            "criterion_tags",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
        ),
    )
    op.create_check_constraint(
        "ck_evidence_records_verification_status",
        "evidence_records",
        "verification_status IN ('verified', 'weak', 'rejected')",
    )

    # 4. Enrich verdicts with needs_review, numeric confidence_score, backend_score
    op.drop_constraint("ck_verdicts_fit", "verdicts", type_="check")
    op.create_check_constraint(
        "ck_verdicts_fit",
        "verdicts",
        "fit IN ('fit', 'partial_fit', 'not_fit', 'needs_review', 'insufficient_data')",
    )
    op.add_column(
        "verdicts",
        sa.Column(
            "confidence_score",
            sa.Numeric(precision=4, scale=3),
            server_default="0.500",
            nullable=False,
        ),
    )
    op.add_column(
        "verdicts",
        sa.Column(
            "backend_score",
            sa.Numeric(precision=6, scale=2),
            server_default="0.00",
            nullable=False,
        ),
    )
    op.create_check_constraint(
        "ck_verdicts_confidence_score_range",
        "verdicts",
        "confidence_score >= 0 AND confidence_score <= 1",
    )


def downgrade() -> None:
    op.drop_constraint("ck_verdicts_confidence_score_range", "verdicts", type_="check")
    op.drop_column("verdicts", "backend_score")
    op.drop_column("verdicts", "confidence_score")
    op.drop_constraint("ck_verdicts_fit", "verdicts", type_="check")
    op.create_check_constraint(
        "ck_verdicts_fit",
        "verdicts",
        "fit IN ('fit', 'partial_fit', 'not_fit', 'insufficient_data')",
    )

    op.drop_constraint(
        "ck_evidence_records_verification_status",
        "evidence_records",
        type_="check",
    )
    op.drop_column("evidence_records", "criterion_tags")
    op.drop_column("evidence_records", "verification_status")
    op.drop_column("evidence_records", "source_excerpt")
    op.drop_column("evidence_records", "page_title")
    op.drop_column("evidence_records", "origin_group")
    op.drop_column("evidence_records", "publisher_name")
    op.drop_column("evidence_records", "canonical_url")

    op.drop_table("signal_tasks")
    op.drop_column("research_runs", "browser_verified")

    op.drop_table("target_profile_versions")
    op.drop_table("target_profiles")
