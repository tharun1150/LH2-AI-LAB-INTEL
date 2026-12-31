"""Initial hybrid ingestion and reconciliation schema.

Revision ID: 0001_initial_ingestion_schema
Revises:
Create Date: 2026-12-31
"""

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision: str = "0001_initial_ingestion_schema"
down_revision: Union[str, None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # 1. data_sources
    op.create_table(
        "data_sources",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("name", sa.String(length=150), nullable=False),
        sa.Column(
            "provider",
            sa.String(length=30),
            server_default="google_sheets",
            nullable=False,
        ),
        sa.Column("spreadsheet_id", sa.String(length=255), nullable=False),
        sa.Column("worksheet_name", sa.String(length=150), nullable=False),
        sa.Column(
            "range_config",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
        ),
        sa.Column(
            "status",
            sa.String(length=20),
            server_default="active",
            nullable=False,
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id", name="pk_data_sources"),
        sa.UniqueConstraint(
            "provider",
            "spreadsheet_id",
            name="uq_data_sources_provider_spreadsheet",
        ),
        sa.CheckConstraint(
            "status IN ('active', 'paused', 'disabled')",
            name="ck_data_sources_status",
        ),
    )

    # 2. source_channels
    op.create_table(
        "source_channels",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("source_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("channel_id", sa.String(length=255), nullable=False),
        sa.Column("resource_id", sa.String(length=255), nullable=False),
        sa.Column("channel_token_hash", sa.String(length=255), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column(
            "status",
            sa.String(length=20),
            server_default="active",
            nullable=False,
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["source_id"],
            ["data_sources.id"],
            name="fk_source_channels_source_id_data_sources",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_source_channels"),
        sa.UniqueConstraint("channel_id", name="uq_source_channels_channel_id"),
        sa.CheckConstraint(
            "status IN ('active', 'expired', 'stopped')",
            name="ck_source_channels_status",
        ),
    )
    op.create_index(
        "idx_source_channels_expiry",
        "source_channels",
        ["expires_at"],
        unique=False,
        postgresql_where=sa.text("status = 'active'"),
    )

    # 3. source_checkpoints (cross-table FKs added after runs & snapshots exist)
    op.create_table(
        "source_checkpoints",
        sa.Column("source_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("last_successful_run_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("last_processed_revision", sa.String(length=255), nullable=True),
        sa.Column("last_verified_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_snapshot_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.ForeignKeyConstraint(
            ["source_id"],
            ["data_sources.id"],
            name="fk_source_checkpoints_source_id_data_sources",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("source_id", name="pk_source_checkpoints"),
    )

    # 4. notification_events
    op.create_table(
        "notification_events",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("source_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("channel_id", sa.String(length=255), nullable=False),
        sa.Column("resource_id", sa.String(length=255), nullable=False),
        sa.Column("resource_state", sa.String(length=50), nullable=False),
        sa.Column("message_number", sa.String(length=100), nullable=True),
        sa.Column(
            "received_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("processed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "status",
            sa.String(length=20),
            server_default="received",
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["source_id"],
            ["data_sources.id"],
            name="fk_notification_events_source_id_data_sources",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_notification_events"),
        sa.CheckConstraint(
            "status IN ('received', 'processed', 'ignored', 'failed')",
            name="ck_notification_events_status",
        ),
    )
    op.create_index(
        "uq_notification_channel_message",
        "notification_events",
        ["channel_id", "message_number"],
        unique=True,
        postgresql_where=sa.text("message_number IS NOT NULL"),
    )

    # 5. reconciliation_requests
    op.create_table(
        "reconciliation_requests",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("source_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("trigger_type", sa.String(length=30), nullable=False),
        sa.Column(
            "status",
            sa.String(length=20),
            server_default="pending",
            nullable=False,
        ),
        sa.Column("priority", sa.SmallInteger(), server_default="0", nullable=False),
        sa.Column(
            "requested_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "available_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("attempt_count", sa.Integer(), server_default="0", nullable=False),
        sa.Column(
            "rerun_requested",
            sa.Boolean(),
            server_default=sa.text("false"),
            nullable=False,
        ),
        sa.Column("locked_by", sa.String(length=100), nullable=True),
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["source_id"],
            ["data_sources.id"],
            name="fk_reconciliation_requests_source_id_data_sources",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_reconciliation_requests"),
        sa.CheckConstraint(
            "trigger_type IN ('drive_notification', 'scheduled', 'manual')",
            name="ck_reconciliation_requests_trigger_type",
        ),
        sa.CheckConstraint(
            "status IN ('pending', 'running', 'retry', 'completed', 'failed')",
            name="ck_reconciliation_requests_status",
        ),
        sa.CheckConstraint(
            "attempt_count >= 0",
            name="ck_reconciliation_requests_attempt_count_non_negative",
        ),
    )
    op.create_index(
        "uq_active_reconciliation_per_source",
        "reconciliation_requests",
        ["source_id"],
        unique=True,
        postgresql_where=sa.text("status IN ('pending', 'running', 'retry')"),
    )
    op.create_index(
        "idx_pending_reconciliation",
        "reconciliation_requests",
        ["available_at"],
        unique=False,
        postgresql_where=sa.text("status IN ('pending', 'retry')"),
    )

    # 6. ingestion_runs
    op.create_table(
        "ingestion_runs",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("source_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("request_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("trigger_type", sa.String(length=30), nullable=False),
        sa.Column(
            "status",
            sa.String(length=30),
            server_default="started",
            nullable=False,
        ),
        sa.Column(
            "started_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("rows_received", sa.Integer(), server_default="0", nullable=False),
        sa.Column("rows_valid", sa.Integer(), server_default="0", nullable=False),
        sa.Column("rows_invalid", sa.Integer(), server_default="0", nullable=False),
        sa.Column("rows_new", sa.Integer(), server_default="0", nullable=False),
        sa.Column("rows_modified", sa.Integer(), server_default="0", nullable=False),
        sa.Column("rows_unchanged", sa.Integer(), server_default="0", nullable=False),
        sa.Column("rows_missing", sa.Integer(), server_default="0", nullable=False),
        sa.Column("error_code", sa.String(length=100), nullable=True),
        sa.Column("error_message", sa.Text(), nullable=True),
        sa.ForeignKeyConstraint(
            ["source_id"],
            ["data_sources.id"],
            name="fk_ingestion_runs_source_id_data_sources",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["request_id"],
            ["reconciliation_requests.id"],
            name="fk_ingestion_runs_request_id_reconciliation_requests",
            ondelete="SET NULL",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_ingestion_runs"),
        sa.CheckConstraint(
            "trigger_type IN ('drive_notification', 'scheduled', 'manual')",
            name="ck_ingestion_runs_trigger_type",
        ),
        sa.CheckConstraint(
            "status IN ('started', 'reading', 'staging', 'reconciling', 'completed', 'retry_pending', 'failed')",
            name="ck_ingestion_runs_status",
        ),
        sa.CheckConstraint(
            "rows_received >= 0 AND rows_valid >= 0 AND rows_invalid >= 0 "
            "AND rows_new >= 0 AND rows_modified >= 0 AND rows_unchanged >= 0 "
            "AND rows_missing >= 0",
            name="ck_ingestion_runs_row_counts_non_negative",
        ),
    )
    op.create_index(
        "idx_runs_source_created",
        "ingestion_runs",
        ["source_id", sa.text("started_at DESC")],
        unique=False,
    )

    # 7. ingestion_snapshots
    op.create_table(
        "ingestion_snapshots",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("run_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("source_revision", sa.String(length=255), nullable=True),
        sa.Column("started_read_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("completed_read_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column(
            "is_complete",
            sa.Boolean(),
            server_default=sa.text("false"),
            nullable=False,
        ),
        sa.Column("schema_hash", sa.String(length=64), nullable=False),
        sa.Column("row_count", sa.Integer(), server_default="0", nullable=False),
        sa.Column("content_hash", sa.String(length=64), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["run_id"],
            ["ingestion_runs.id"],
            name="fk_ingestion_snapshots_run_id_ingestion_runs",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_ingestion_snapshots"),
        sa.UniqueConstraint("run_id", name="uq_ingestion_snapshots_run_id"),
        sa.CheckConstraint(
            "row_count >= 0",
            name="ck_ingestion_snapshots_row_count_non_negative",
        ),
    )

    # Add deferred FKs on source_checkpoints
    op.create_foreign_key(
        "fk_source_checkpoints_last_run",
        "source_checkpoints",
        "ingestion_runs",
        ["last_successful_run_id"],
        ["id"],
        ondelete="SET NULL",
    )
    op.create_foreign_key(
        "fk_source_checkpoints_last_snapshot",
        "source_checkpoints",
        "ingestion_snapshots",
        ["last_snapshot_id"],
        ["id"],
        ondelete="SET NULL",
    )

    # 8. staged_company_records
    op.create_table(
        "staged_company_records",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("snapshot_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("source_row_id", sa.String(length=150), nullable=False),
        sa.Column("row_number", sa.Integer(), nullable=False),
        sa.Column("raw_data", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("normalized_data", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("company_data_hash", sa.String(length=64), nullable=True),
        sa.Column("metadata_hash", sa.String(length=64), nullable=True),
        sa.Column("validation_status", sa.String(length=20), nullable=False),
        sa.Column(
            "validation_errors",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["snapshot_id"],
            ["ingestion_snapshots.id"],
            name="fk_staged_company_records_snapshot_id_ingestion_snapshots",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_staged_company_records"),
        sa.UniqueConstraint(
            "snapshot_id",
            "source_row_id",
            name="uq_staged_snapshot_row_id",
        ),
        sa.CheckConstraint(
            "row_number >= 1",
            name="ck_staged_company_records_row_number_positive",
        ),
        sa.CheckConstraint(
            "validation_status IN ('valid', 'invalid')",
            name="ck_staged_company_records_validation_status",
        ),
    )

    # 9. companies
    op.create_table(
        "companies",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("canonical_name", sa.String(length=255), nullable=False),
        sa.Column("primary_domain", sa.String(length=255), nullable=True),
        sa.Column(
            "identity_status",
            sa.String(length=20),
            server_default="resolved",
            nullable=False,
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id", name="pk_companies"),
        sa.CheckConstraint(
            "identity_status IN ('resolved', 'pending', 'ambiguous')",
            name="ck_companies_identity_status",
        ),
    )
    op.create_index(
        "idx_companies_primary_domain",
        "companies",
        ["primary_domain"],
        unique=False,
        postgresql_where=sa.text("primary_domain IS NOT NULL"),
    )

    # 10. source_company_records
    op.create_table(
        "source_company_records",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("source_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("source_row_id", sa.String(length=150), nullable=False),
        sa.Column("company_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("source_company_name", sa.String(length=255), nullable=False),
        sa.Column("source_website", sa.Text(), nullable=False),
        sa.Column("source_description", sa.Text(), nullable=True),
        sa.Column("source_notes", sa.Text(), nullable=True),
        sa.Column("company_data_hash", sa.String(length=64), nullable=False),
        sa.Column("metadata_hash", sa.String(length=64), nullable=False),
        sa.Column(
            "source_status",
            sa.String(length=20),
            server_default="active",
            nullable=False,
        ),
        sa.Column("last_seen_snapshot_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("last_seen_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "consecutive_missing_count",
            sa.Integer(),
            server_default="0",
            nullable=False,
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["source_id"],
            ["data_sources.id"],
            name="fk_source_company_records_source_id_data_sources",
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["company_id"],
            ["companies.id"],
            name="fk_source_company_records_company_id_companies",
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["last_seen_snapshot_id"],
            ["ingestion_snapshots.id"],
            name="fk_src_company_last_snapshot",
            ondelete="SET NULL",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_source_company_records"),
        sa.UniqueConstraint(
            "source_id",
            "source_row_id",
            name="uq_source_company_identity",
        ),
        sa.CheckConstraint(
            "consecutive_missing_count >= 0",
            name="ck_source_company_records_missing_count_non_negative",
        ),
        sa.CheckConstraint(
            "source_status IN ('active', 'suspected_missing', 'inactive')",
            name="ck_source_company_records_source_status",
        ),
    )
    op.create_index(
        "idx_source_records_company",
        "source_company_records",
        ["company_id"],
        unique=False,
    )
    op.create_index(
        "idx_source_records_active",
        "source_company_records",
        ["source_id", "source_row_id"],
        unique=False,
        postgresql_where=sa.text("source_status = 'active'"),
    )

    # 11. sync_run_items
    op.create_table(
        "sync_run_items",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("run_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("source_record_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("staged_record_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("source_row_id", sa.String(length=150), nullable=False),
        sa.Column("classification", sa.String(length=20), nullable=False),
        sa.Column(
            "changed_fields",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
        ),
        sa.Column("previous_hash", sa.String(length=64), nullable=True),
        sa.Column("incoming_hash", sa.String(length=64), nullable=True),
        sa.Column(
            "processing_status",
            sa.String(length=20),
            server_default="pending",
            nullable=False,
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["run_id"],
            ["ingestion_runs.id"],
            name="fk_sync_run_items_run_id_ingestion_runs",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["source_record_id"],
            ["source_company_records.id"],
            name="fk_sync_run_items_source_record_id_source_company_records",
            ondelete="SET NULL",
        ),
        sa.ForeignKeyConstraint(
            ["staged_record_id"],
            ["staged_company_records.id"],
            name="fk_sync_run_items_staged_record_id_staged_company_records",
            ondelete="SET NULL",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_sync_run_items"),
        sa.UniqueConstraint(
            "run_id",
            "source_row_id",
            name="uq_sync_run_item_identity",
        ),
        sa.CheckConstraint(
            "classification IN ('new', 'modified', 'unchanged', 'missing', 'invalid')",
            name="ck_sync_run_items_classification",
        ),
        sa.CheckConstraint(
            "processing_status IN ('pending', 'applied', 'skipped', 'failed')",
            name="ck_sync_run_items_processing_status",
        ),
    )
    op.create_index(
        "idx_sync_run_items_run_classification",
        "sync_run_items",
        ["run_id", "classification"],
        unique=False,
    )

    # 12. company_change_history
    op.create_table(
        "company_change_history",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("source_record_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("run_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("change_type", sa.String(length=30), nullable=False),
        sa.Column("old_values", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("new_values", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column(
            "changed_fields",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["source_record_id"],
            ["source_company_records.id"],
            name="fk_change_hist_src_record",
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["run_id"],
            ["ingestion_runs.id"],
            name="fk_company_change_history_run_id_ingestion_runs",
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_company_change_history"),
        sa.CheckConstraint(
            "change_type IN ('created', 'updated', 'deactivated', 'reactivated')",
            name="ck_company_change_history_change_type",
        ),
    )
    op.create_index(
        "idx_change_history_source_created",
        "company_change_history",
        ["source_record_id", sa.text("created_at DESC")],
        unique=False,
    )

    # 13. outbox_events
    op.create_table(
        "outbox_events",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("event_type", sa.String(length=80), nullable=False),
        sa.Column("aggregate_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("source_record_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("run_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("idempotency_key", sa.String(length=255), nullable=False),
        sa.Column("payload", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column(
            "status",
            sa.String(length=20),
            server_default="pending",
            nullable=False,
        ),
        sa.Column("attempt_count", sa.Integer(), server_default="0", nullable=False),
        sa.Column(
            "available_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("locked_by", sa.String(length=100), nullable=True),
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
        sa.ForeignKeyConstraint(
            ["source_record_id"],
            ["source_company_records.id"],
            name="fk_outbox_events_source_record_id_source_company_records",
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["run_id"],
            ["ingestion_runs.id"],
            name="fk_outbox_events_run_id_ingestion_runs",
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_outbox_events"),
        sa.UniqueConstraint("idempotency_key", name="uq_outbox_events_idempotency_key"),
        sa.CheckConstraint(
            "status IN ('pending', 'processing', 'published', 'failed')",
            name="ck_outbox_events_status",
        ),
        sa.CheckConstraint(
            "attempt_count >= 0",
            name="ck_outbox_events_attempt_count_non_negative",
        ),
    )
    op.create_index(
        "idx_pending_outbox",
        "outbox_events",
        ["available_at"],
        unique=False,
        postgresql_where=sa.text("status IN ('pending', 'processing')"),
    )

    # 14. intelligence_jobs
    op.create_table(
        "intelligence_jobs",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("company_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("source_record_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("outbox_event_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("job_type", sa.String(length=50), nullable=False),
        sa.Column("idempotency_key", sa.String(length=255), nullable=False),
        sa.Column(
            "status",
            sa.String(length=20),
            server_default="pending",
            nullable=False,
        ),
        sa.Column("priority", sa.SmallInteger(), server_default="0", nullable=False),
        sa.Column("attempt_count", sa.Integer(), server_default="0", nullable=False),
        sa.Column(
            "available_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("locked_by", sa.String(length=100), nullable=True),
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.ForeignKeyConstraint(
            ["company_id"],
            ["companies.id"],
            name="fk_intelligence_jobs_company_id_companies",
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["source_record_id"],
            ["source_company_records.id"],
            name="fk_intelligence_jobs_source_record_id_source_company_records",
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["outbox_event_id"],
            ["outbox_events.id"],
            name="fk_intelligence_jobs_outbox_event_id_outbox_events",
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_intelligence_jobs"),
        sa.UniqueConstraint("idempotency_key", name="uq_intelligence_jobs_idempotency_key"),
        sa.CheckConstraint(
            "job_type IN ('initial_research', 'refresh', 're_evaluation')",
            name="ck_intelligence_jobs_job_type",
        ),
        sa.CheckConstraint(
            "status IN ('pending', 'running', 'completed', 'failed')",
            name="ck_intelligence_jobs_status",
        ),
        sa.CheckConstraint(
            "attempt_count >= 0",
            name="ck_intelligence_jobs_attempt_count_non_negative",
        ),
    )
    op.create_index(
        "idx_pending_intelligence_jobs",
        "intelligence_jobs",
        ["available_at"],
        unique=False,
        postgresql_where=sa.text("status IN ('pending', 'running')"),
    )


def downgrade() -> None:
    op.drop_index("idx_pending_intelligence_jobs", table_name="intelligence_jobs")
    op.drop_table("intelligence_jobs")

    op.drop_index("idx_pending_outbox", table_name="outbox_events")
    op.drop_table("outbox_events")

    op.drop_index("idx_change_history_source_created", table_name="company_change_history")
    op.drop_table("company_change_history")

    op.drop_index("idx_sync_run_items_run_classification", table_name="sync_run_items")
    op.drop_table("sync_run_items")

    op.drop_index("idx_source_records_active", table_name="source_company_records")
    op.drop_index("idx_source_records_company", table_name="source_company_records")
    op.drop_table("source_company_records")

    op.drop_index("idx_companies_primary_domain", table_name="companies")
    op.drop_table("companies")

    op.drop_table("staged_company_records")

    op.drop_constraint(
        "fk_source_checkpoints_last_snapshot",
        "source_checkpoints",
        type_="foreignkey",
    )
    op.drop_constraint(
        "fk_source_checkpoints_last_run",
        "source_checkpoints",
        type_="foreignkey",
    )

    op.drop_table("ingestion_snapshots")

    op.drop_index("idx_runs_source_created", table_name="ingestion_runs")
    op.drop_table("ingestion_runs")

    op.drop_index("idx_pending_reconciliation", table_name="reconciliation_requests")
    op.drop_index("uq_active_reconciliation_per_source", table_name="reconciliation_requests")
    op.drop_table("reconciliation_requests")

    op.drop_index("uq_notification_channel_message", table_name="notification_events")
    op.drop_table("notification_events")

    op.drop_table("source_checkpoints")

    op.drop_index("idx_source_channels_expiry", table_name="source_channels")
    op.drop_table("source_channels")

    op.drop_table("data_sources")
