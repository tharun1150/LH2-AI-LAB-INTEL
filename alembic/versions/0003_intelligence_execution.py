"""Add intelligence job execution stages, fencing, evidence, verdicts, and write-back tracking.

Revision ID: 0003_intelligence_execution
Revises: 0002_production_hardening
Create Date: 2026-12-31
"""

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision: str = "0003_intelligence_execution"
down_revision: Union[str, None] = "0002_production_hardening"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "intelligence_jobs",
        sa.Column("lease_generation", sa.BigInteger(), server_default="0", nullable=False),
    )
    op.add_column(
        "intelligence_jobs",
        sa.Column(
            "execution_stage",
            sa.String(length=40),
            server_default="queued",
            nullable=False,
        ),
    )
    op.add_column(
        "intelligence_jobs",
        sa.Column("provider_name", sa.String(length=40), nullable=True),
    )
    op.add_column(
        "intelligence_jobs",
        sa.Column("provider_model", sa.String(length=100), nullable=True),
    )
    op.add_column(
        "intelligence_jobs",
        sa.Column("provider_request_id", sa.String(length=255), nullable=True),
    )
    op.add_column(
        "intelligence_jobs",
        sa.Column("evidence_snapshot", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
    )
    op.add_column(
        "intelligence_jobs",
        sa.Column("llm_raw_response", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
    )
    op.add_column(
        "intelligence_jobs",
        sa.Column("verdict", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
    )
    op.add_column(
        "intelligence_jobs",
        sa.Column(
            "sheet_writeback_status",
            sa.String(length=20),
            server_default="pending",
            nullable=False,
        ),
    )
    op.add_column(
        "intelligence_jobs",
        sa.Column("sheet_written_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.add_column(
        "intelligence_jobs",
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.add_column(
        "intelligence_jobs",
        sa.Column("request_started_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.add_column(
        "intelligence_jobs",
        sa.Column("response_received_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.add_column(
        "intelligence_jobs",
        sa.Column("result_persisted_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.create_check_constraint(
        "ck_intelligence_jobs_execution_stage",
        "intelligence_jobs",
        "execution_stage IN ("
        "'queued', 'evidence_collected', 'request_started', "
        "'response_received', 'result_persisted', 'ambiguous_timeout'"
        ")",
    )
    op.create_check_constraint(
        "ck_intelligence_jobs_sheet_writeback_status",
        "intelligence_jobs",
        "sheet_writeback_status IN ('pending', 'written', 'skipped', 'failed')",
    )


def downgrade() -> None:
    op.drop_constraint(
        "ck_intelligence_jobs_sheet_writeback_status",
        "intelligence_jobs",
        type_="check",
    )
    op.drop_constraint(
        "ck_intelligence_jobs_execution_stage",
        "intelligence_jobs",
        type_="check",
    )
    op.drop_column("intelligence_jobs", "result_persisted_at")
    op.drop_column("intelligence_jobs", "response_received_at")
    op.drop_column("intelligence_jobs", "request_started_at")
    op.drop_column("intelligence_jobs", "started_at")
    op.drop_column("intelligence_jobs", "sheet_written_at")
    op.drop_column("intelligence_jobs", "sheet_writeback_status")
    op.drop_column("intelligence_jobs", "verdict")
    op.drop_column("intelligence_jobs", "llm_raw_response")
    op.drop_column("intelligence_jobs", "evidence_snapshot")
    op.drop_column("intelligence_jobs", "provider_request_id")
    op.drop_column("intelligence_jobs", "provider_model")
    op.drop_column("intelligence_jobs", "provider_name")
    op.drop_column("intelligence_jobs", "execution_stage")
    op.drop_column("intelligence_jobs", "lease_generation")

