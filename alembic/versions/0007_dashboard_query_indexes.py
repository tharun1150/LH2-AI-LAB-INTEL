"""Add indexes for latest job, run, verdict, and sheet-sync lookups.

Revision ID: 0007_dashboard_query_indexes
Revises: 0006_batches_stage_runs
Create Date: 2026-12-31
"""

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

revision: str = "0007_dashboard_query_indexes"
down_revision: Union[str, None] = "0006_batches_stage_runs"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_index(
        "idx_intelligence_jobs_source_created",
        "intelligence_jobs",
        ["source_record_id", sa.text("created_at DESC")],
        unique=False,
    )
    op.create_index(
        "idx_research_runs_source_started",
        "research_runs",
        ["source_company_record_id", sa.text("started_at DESC")],
        unique=False,
    )
    op.create_index(
        "idx_verdicts_run_created",
        "verdicts",
        ["research_run_id", sa.text("created_at DESC")],
        unique=False,
    )
    op.create_index(
        "idx_sheet_sync_logs_verdict_created",
        "sheet_sync_logs",
        ["verdict_id", sa.text("created_at DESC")],
        unique=False,
    )


def downgrade() -> None:
    op.drop_index("idx_sheet_sync_logs_verdict_created", table_name="sheet_sync_logs")
    op.drop_index("idx_verdicts_run_created", table_name="verdicts")
    op.drop_index("idx_research_runs_source_started", table_name="research_runs")
    op.drop_index("idx_intelligence_jobs_source_created", table_name="intelligence_jobs")
