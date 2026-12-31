"""Add batches and stage_runs tables plus intelligence_jobs.batch_id for pipeline observability.

Revision ID: 0006_batches_stage_runs
Revises: 0005_signal_hardening
Create Date: 2026-12-31
"""

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision: str = "0006_batches_stage_runs"
down_revision: Union[str, None] = "0005_signal_hardening"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "batches",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("batch_number", sa.String(length=100), nullable=False),
        sa.Column("trigger_type", sa.String(length=30), server_default="on_demand", nullable=False),
        sa.Column("status", sa.String(length=40), server_default="running", nullable=False),
        sa.Column("total_companies", sa.Integer(), server_default="0", nullable=False),
        sa.Column("new_companies", sa.Integer(), server_default="0", nullable=False),
        sa.Column("changed_companies", sa.Integer(), server_default="0", nullable=False),
        sa.Column("unchanged_companies", sa.Integer(), server_default="0", nullable=False),
        sa.Column("completed_companies", sa.Integer(), server_default="0", nullable=False),
        sa.Column("failed_companies", sa.Integer(), server_default="0", nullable=False),
        sa.Column("needs_review", sa.Integer(), server_default="0", nullable=False),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("duration_seconds", sa.Numeric(precision=12, scale=3), nullable=True),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id", name="pk_batches"),
        sa.UniqueConstraint("batch_number", name="uq_batches_batch_number"),
        sa.CheckConstraint(
            "trigger_type IN ('scheduled', 'manual', 'on_demand')",
            name="ck_batches_trigger_type",
        ),
        sa.CheckConstraint(
            "status IN ('pending', 'running', 'completed', 'completed_with_errors', 'failed', 'cancelled')",
            name="ck_batches_status",
        ),
    )
    op.create_index("idx_batches_started_at", "batches", [sa.text("started_at DESC")], unique=False)

    op.add_column(
        "intelligence_jobs",
        sa.Column("batch_id", postgresql.UUID(as_uuid=True), nullable=True),
    )
    op.create_foreign_key(
        "fk_intelligence_jobs_batch",
        "intelligence_jobs",
        "batches",
        ["batch_id"],
        ["id"],
        ondelete="SET NULL",
    )

    op.create_table(
        "stage_runs",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("company_job_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("batch_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("stage_name", sa.String(length=50), nullable=False),
        sa.Column("status", sa.String(length=30), server_default="pending", nullable=False),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("duration_seconds", sa.Numeric(precision=12, scale=3), nullable=True),
        sa.Column("attempt_number", sa.Integer(), server_default="1", nullable=False),
        sa.Column("error_message", sa.Text(), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["company_job_id"],
            ["intelligence_jobs.id"],
            name="fk_stage_runs_job",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["batch_id"],
            ["batches.id"],
            name="fk_stage_runs_batch",
            ondelete="SET NULL",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_stage_runs"),
        sa.CheckConstraint(
            "stage_name IN ('ingestion', 'enrichment', 'http', 'rss', 'browser', 'evaluation', 'sheet_sync')",
            name="ck_stage_runs_stage_name",
        ),
        sa.CheckConstraint(
            "status IN ('pending', 'running', 'completed', 'failed', 'blocked', 'skipped')",
            name="ck_stage_runs_status",
        ),
        sa.CheckConstraint("attempt_number >= 1", name="ck_stage_runs_attempt_positive"),
    )
    op.create_index("idx_stage_runs_job_stage", "stage_runs", ["company_job_id", "stage_name"], unique=False)
    op.create_index("idx_stage_runs_batch_id", "stage_runs", ["batch_id"], unique=False)


def downgrade() -> None:
    op.drop_index("idx_stage_runs_batch_id", table_name="stage_runs")
    op.drop_index("idx_stage_runs_job_stage", table_name="stage_runs")
    op.drop_table("stage_runs")
    op.drop_constraint("fk_intelligence_jobs_batch", "intelligence_jobs", type_="foreignkey")
    op.drop_column("intelligence_jobs", "batch_id")
    op.drop_index("idx_batches_started_at", table_name="batches")
    op.drop_table("batches")
