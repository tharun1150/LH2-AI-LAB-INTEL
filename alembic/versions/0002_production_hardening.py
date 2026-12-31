"""Production hardening: schema versioning, consistency status, fencing, anomalies, and job idempotency.

Revision ID: 0002_production_hardening
Revises: 0001_initial_ingestion_schema
Create Date: 2026-12-31
"""

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision: str = "0002_production_hardening"
down_revision: Union[str, None] = "0001_initial_ingestion_schema"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # 1. Source schema versioning on data_sources
    op.add_column(
        "data_sources",
        sa.Column("schema_version", sa.Integer(), server_default="1", nullable=False),
    )
    op.add_column(
        "data_sources",
        sa.Column(
            "column_mapping",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
        ),
    )
    op.add_column(
        "data_sources",
        sa.Column(
            "required_columns",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("""'["source_row_id", "company_name", "website"]'::jsonb"""),
            nullable=False,
        ),
    )
    op.add_column(
        "data_sources",
        sa.Column("schema_hash", sa.String(length=64), nullable=True),
    )
    op.add_column(
        "data_sources",
        sa.Column("last_validated_schema_at", sa.DateTime(timezone=True), nullable=True),
    )

    # 2. Request coalescing + numeric lease fencing on reconciliation_requests
    op.add_column(
        "reconciliation_requests",
        sa.Column(
            "last_triggered_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
    )
    op.add_column(
        "reconciliation_requests",
        sa.Column("debounce_until", sa.DateTime(timezone=True), nullable=True),
    )
    op.add_column(
        "reconciliation_requests",
        sa.Column("generation", sa.Integer(), server_default="1", nullable=False),
    )
    op.add_column(
        "reconciliation_requests",
        sa.Column("lease_generation", sa.BigInteger(), server_default="0", nullable=False),
    )

    # 3. Fencing token + consistency status on ingestion_runs
    op.add_column(
        "ingestion_runs",
        sa.Column("lease_generation", sa.BigInteger(), nullable=True),
    )
    op.add_column(
        "ingestion_runs",
        sa.Column("consistency_status", sa.String(length=30), nullable=True),
    )

    # 4. Before/after revision markers + explicit consistency status on ingestion_snapshots
    op.add_column(
        "ingestion_snapshots",
        sa.Column("source_revision_before", sa.String(length=255), nullable=True),
    )
    op.add_column(
        "ingestion_snapshots",
        sa.Column("source_revision_after", sa.String(length=255), nullable=True),
    )
    op.add_column(
        "ingestion_snapshots",
        sa.Column(
            "consistency_status",
            sa.String(length=30),
            server_default="unverified",
            nullable=False,
        ),
    )
    op.create_check_constraint(
        "ck_ingestion_snapshots_consistency_status",
        "ingestion_snapshots",
        "consistency_status IN ('verified', 'unverified', 'changed_during_read')",
    )

    # 5. Precise outbox delivery states + partial index
    op.drop_constraint("ck_outbox_events_status", "outbox_events", type_="check")
    op.create_check_constraint(
        "ck_outbox_events_status",
        "outbox_events",
        "status IN ('pending', 'processing', 'dispatched', 'published', 'retry', 'dead_letter', 'failed')",
    )
    op.drop_index("idx_pending_outbox", table_name="outbox_events")
    op.create_index(
        "idx_pending_outbox",
        "outbox_events",
        ["available_at"],
        unique=False,
        postgresql_where=sa.text("status IN ('pending', 'processing', 'retry')"),
    )

    # 6. Business-level idempotency fields on intelligence_jobs
    op.add_column(
        "intelligence_jobs",
        sa.Column("input_hash", sa.String(length=64), nullable=True),
    )
    op.add_column(
        "intelligence_jobs",
        sa.Column("profile_version", sa.Integer(), server_default="1", nullable=False),
    )

    # 7. ingestion_anomalies table
    op.create_table(
        "ingestion_anomalies",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("source_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("run_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("anomaly_type", sa.String(length=50), nullable=False),
        sa.Column("severity", sa.String(length=20), nullable=False),
        sa.Column(
            "details",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
        ),
        sa.Column(
            "status",
            sa.String(length=20),
            server_default="open",
            nullable=False,
        ),
        sa.Column("reviewed_by", sa.String(length=150), nullable=True),
        sa.Column("reviewed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["source_id"],
            ["data_sources.id"],
            name="fk_ingestion_anomalies_source_id_data_sources",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["run_id"],
            ["ingestion_runs.id"],
            name="fk_ingestion_anomalies_run_id_ingestion_runs",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_ingestion_anomalies"),
        sa.CheckConstraint(
            "anomaly_type IN ("
            "'row_count_drop', 'missing_spike', 'invalid_spike', "
            "'duplicate_spike', 'schema_change', 'unverified_consistency'"
            ")",
            name="ck_ingestion_anomalies_anomaly_type",
        ),
        sa.CheckConstraint(
            "severity IN ('warning', 'high', 'critical')",
            name="ck_ingestion_anomalies_severity",
        ),
        sa.CheckConstraint(
            "status IN ('open', 'reviewed', 'resolved')",
            name="ck_ingestion_anomalies_status",
        ),
    )
    op.create_index(
        "idx_ingestion_anomalies_open",
        "ingestion_anomalies",
        ["source_id", sa.text("created_at DESC")],
        unique=False,
        postgresql_where=sa.text("status = 'open'"),
    )


def downgrade() -> None:
    op.drop_index("idx_ingestion_anomalies_open", table_name="ingestion_anomalies")
    op.drop_table("ingestion_anomalies")

    op.drop_column("intelligence_jobs", "profile_version")
    op.drop_column("intelligence_jobs", "input_hash")

    op.drop_index("idx_pending_outbox", table_name="outbox_events")
    op.create_index(
        "idx_pending_outbox",
        "outbox_events",
        ["available_at"],
        unique=False,
        postgresql_where=sa.text("status IN ('pending', 'processing')"),
    )
    op.drop_constraint("ck_outbox_events_status", "outbox_events", type_="check")
    op.create_check_constraint(
        "ck_outbox_events_status",
        "outbox_events",
        "status IN ('pending', 'processing', 'published', 'failed')",
    )

    op.drop_constraint(
        "ck_ingestion_snapshots_consistency_status",
        "ingestion_snapshots",
        type_="check",
    )
    op.drop_column("ingestion_snapshots", "consistency_status")
    op.drop_column("ingestion_snapshots", "source_revision_after")
    op.drop_column("ingestion_snapshots", "source_revision_before")

    op.drop_column("ingestion_runs", "consistency_status")
    op.drop_column("ingestion_runs", "lease_generation")

    op.drop_column("reconciliation_requests", "lease_generation")
    op.drop_column("reconciliation_requests", "generation")
    op.drop_column("reconciliation_requests", "debounce_until")
    op.drop_column("reconciliation_requests", "last_triggered_at")

    op.drop_column("data_sources", "last_validated_schema_at")
    op.drop_column("data_sources", "schema_hash")
    op.drop_column("data_sources", "required_columns")
    op.drop_column("data_sources", "column_mapping")
    op.drop_column("data_sources", "schema_version")
