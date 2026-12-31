import uuid
from dataclasses import dataclass
from typing import Any

from sqlalchemy import func, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.database.base import utc_now
from app.models.company import Company
from app.models.company_change_history import CompanyChangeHistory
from app.models.ingestion_anomaly import IngestionAnomaly
from app.models.ingestion_run import IngestionRun, IngestionSnapshot
from app.models.outbox_event import OutboxEvent
from app.models.source_company_record import SourceCompanyRecord
from app.models.spreadsheet_source import DataSource
from app.models.sync_run_item import SyncRunItem
from app.modules.ingestion.repositories.source_repository import SourceRepository
from app.modules.ingestion.services.anomaly_service import evaluate_snapshot_anomalies
from app.modules.ingestion.services.classification_service import (
    ClassifiedRow,
    classify_snapshot_in_sql,
)
from app.modules.ingestion.services.deletion_service import (
    can_evaluate_deletions,
    evaluate_missing_observation,
)


@dataclass(frozen=True)
class SyncSummary:
    rows_received: int
    rows_valid: int
    rows_invalid: int
    rows_new: int
    rows_modified: int
    rows_unchanged: int
    rows_missing: int
    deactivated_count: int
    outbox_events_created: int
    anomalies_recorded: int = 0
    deletions_held: bool = False


def _compute_changed_fields(row: ClassifiedRow, normalized: dict[str, Any]) -> list[str]:
    changed: list[str] = []
    if (row.existing_company_name or "") != normalized["company_name"]:
        changed.append("company_name")
    if (row.existing_website or "") != normalized["website"]:
        changed.append("website")
    if (row.existing_description or "") != normalized["description"]:
        changed.append("description")
    if (row.existing_notes or "") != normalized["notes"]:
        changed.append("notes")
    return changed


class SynchronisationService:
    def __init__(self, source_repo: SourceRepository | None = None) -> None:
        self._source_repo = source_repo or SourceRepository()

    async def apply_snapshot(
        self,
        session: AsyncSession,
        *,
        source_id: uuid.UUID,
        run: IngestionRun,
        snapshot: IngestionSnapshot,
        rows_received: int,
        rows_valid: int,
        rows_invalid: int,
        duplicate_id_count: int = 0,
        missing_confirmation_threshold: int,
        allow_empty_snapshot_deletions: bool,
        min_rows_for_drop_anomaly: int = 10,
        max_missing_drop_ratio: float = 0.30,
        max_invalid_spike_ratio: float = 0.25,
        max_duplicate_spike_count: int = 5,
        profile_version: int = 1,
    ) -> SyncSummary:
        """Two-decision atomic reconciliation: detect changes, verify safety, then apply."""
        now = utc_now()

        existing_active_count = (
            await session.execute(
                select(func.count(SourceCompanyRecord.id)).where(
                    SourceCompanyRecord.source_id == source_id,
                    SourceCompanyRecord.source_status.in_(("active", "suspected_missing")),
                )
            )
        ).scalar_one()

        # Decision 1: classify against latest committed state (missing only if snapshot is complete & verified).
        include_missing = can_evaluate_deletions(
            snapshot_is_complete=snapshot.is_complete,
            consistency_status=snapshot.consistency_status,
            snapshot_row_count=snapshot.row_count,
            existing_active_count=existing_active_count,
            allow_empty_snapshot_deletions=allow_empty_snapshot_deletions,
        )

        classified_rows = await classify_snapshot_in_sql(
            session,
            source_id=source_id,
            snapshot_id=snapshot.id,
            include_missing=include_missing,
        )

        # Decision 2: evaluate snapshot-level anomalies before applying destructive missing transitions.
        missing_candidates = sum(1 for r in classified_rows if r.classification == "missing")
        detected_anomalies = evaluate_snapshot_anomalies(
            existing_active_count=existing_active_count,
            rows_received=rows_received,
            rows_invalid=rows_invalid,
            duplicate_id_count=duplicate_id_count,
            missing_candidate_count=missing_candidates,
            consistency_status=snapshot.consistency_status,
            min_rows_for_drop_anomaly=min_rows_for_drop_anomaly,
            max_missing_drop_ratio=max_missing_drop_ratio,
            max_invalid_spike_ratio=max_invalid_spike_ratio,
            max_duplicate_spike_count=max_duplicate_spike_count,
        )
        hold_deletions = any(a.hold_deletions for a in detected_anomalies)

        for anomaly in detected_anomalies:
            session.add(
                IngestionAnomaly(
                    id=uuid.uuid4(),
                    source_id=source_id,
                    run_id=run.id,
                    anomaly_type=anomaly.anomaly_type,
                    severity=anomaly.severity,
                    details=anomaly.details,
                    status="open",
                    created_at=now,
                )
            )

        # Preload known canonical domains to flag ambiguous matches without auto-merging.
        incoming_domains = {
            row.staged_normalized_data.get("domain")
            for row in classified_rows
            if row.classification == "new"
            and row.staged_normalized_data
            and row.staged_normalized_data.get("domain")
        }
        existing_domains: set[str] = set()
        if incoming_domains:
            domain_result = await session.execute(
                select(Company.primary_domain).where(Company.primary_domain.in_(incoming_domains))
            )
            existing_domains = {d for d in domain_result.scalars().all() if d}

        counts = {
            "new": 0,
            "modified": 0,
            "unchanged": 0,
            "missing": 0,
            "invalid": 0,
        }
        deactivated_count = 0
        outbox_events_created = 0

        sync_items_payload: list[dict[str, Any]] = []
        history_payload: list[dict[str, Any]] = []
        outbox_payload: list[dict[str, Any]] = []

        for row in classified_rows:
            counts[row.classification] += 1

            if row.classification == "invalid":
                sync_items_payload.append(
                    {
                        "id": uuid.uuid4(),
                        "run_id": run.id,
                        "source_record_id": row.source_record_id,
                        "staged_record_id": row.staged_record_id,
                        "source_row_id": row.source_row_id,
                        "classification": "invalid",
                        "changed_fields": [],
                        "previous_hash": row.existing_company_data_hash,
                        "incoming_hash": None,
                        "processing_status": "skipped",
                    }
                )
                continue

            if row.classification == "new":
                normalized = row.staged_normalized_data or {}
                domain = normalized.get("domain")
                ambiguous_domain = bool(domain and domain in existing_domains)
                identity_status = "pending" if ambiguous_domain else "resolved"
                if domain:
                    existing_domains.add(domain)

                company_id = uuid.uuid4()
                session.add(
                    Company(
                        id=company_id,
                        canonical_name=normalized["company_name"],
                        primary_domain=domain,
                        identity_status=identity_status,
                        created_at=now,
                        updated_at=now,
                    )
                )
                source_record_id = uuid.uuid4()
                session.add(
                    SourceCompanyRecord(
                        id=source_record_id,
                        source_id=source_id,
                        source_row_id=row.source_row_id,
                        company_id=company_id,
                        source_company_name=normalized["company_name"],
                        source_website=normalized["website"],
                        source_description=normalized["description"],
                        source_notes=normalized["notes"],
                        company_data_hash=row.staged_company_data_hash or "",
                        metadata_hash=row.staged_metadata_hash or "",
                        source_status="active",
                        last_seen_snapshot_id=snapshot.id,
                        last_seen_at=now,
                        consecutive_missing_count=0,
                        created_at=now,
                        updated_at=now,
                    )
                )
                new_values = {
                    "company_name": normalized["company_name"],
                    "website": normalized["website"],
                    "description": normalized["description"],
                    "notes": normalized["notes"],
                }
                history_payload.append(
                    {
                        "id": uuid.uuid4(),
                        "source_record_id": source_record_id,
                        "run_id": run.id,
                        "change_type": "created",
                        "old_values": None,
                        "new_values": new_values,
                        "changed_fields": list(new_values.keys()),
                        "created_at": now,
                    }
                )
                outbox_payload.append(
                    {
                        "id": uuid.uuid4(),
                        "event_type": "COMPANY_CREATED",
                        "aggregate_id": company_id,
                        "source_record_id": source_record_id,
                        "run_id": run.id,
                        "idempotency_key": f"company_created:{source_id}:{row.source_row_id}",
                        "payload": {
                            "company_id": str(company_id),
                            "source_id": str(source_id),
                            "source_record_id": str(source_record_id),
                            "source_row_id": row.source_row_id,
                            "company_name": normalized["company_name"],
                            "website": normalized["website"],
                            "change_scope": "canonical",
                            "ambiguous_domain_match": ambiguous_domain,
                            "identity_status": identity_status,
                            "research_input_hash": row.staged_company_data_hash,
                            "profile_version": profile_version,
                        },
                        "status": "pending",
                        "attempt_count": 0,
                        "available_at": now,
                        "created_at": now,
                    }
                )
                sync_items_payload.append(
                    {
                        "id": uuid.uuid4(),
                        "run_id": run.id,
                        "source_record_id": source_record_id,
                        "staged_record_id": row.staged_record_id,
                        "source_row_id": row.source_row_id,
                        "classification": "new",
                        "changed_fields": list(new_values.keys()),
                        "previous_hash": None,
                        "incoming_hash": row.staged_company_data_hash,
                        "processing_status": "applied",
                    }
                )
                continue

            if row.classification == "unchanged":
                assert row.source_record_id is not None
                was_inactive = row.existing_source_status == "inactive"
                was_missing = row.existing_source_status in {"suspected_missing", "inactive"}
                await session.execute(
                    update(SourceCompanyRecord)
                    .where(SourceCompanyRecord.id == row.source_record_id)
                    .values(
                        source_status="active",
                        consecutive_missing_count=0,
                        last_seen_snapshot_id=snapshot.id,
                        last_seen_at=now,
                        updated_at=now if was_missing else SourceCompanyRecord.updated_at,
                    )
                )
                if was_missing:
                    history_payload.append(
                        {
                            "id": uuid.uuid4(),
                            "source_record_id": row.source_record_id,
                            "run_id": run.id,
                            "change_type": "reactivated",
                            "old_values": {"source_status": row.existing_source_status},
                            "new_values": {"source_status": "active"},
                            "changed_fields": ["source_status"],
                            "created_at": now,
                        }
                    )
                    if was_inactive and row.existing_company_id is not None:
                        outbox_payload.append(
                            {
                                "id": uuid.uuid4(),
                                "event_type": "COMPANY_REACTIVATED",
                                "aggregate_id": row.existing_company_id,
                                "source_record_id": row.source_record_id,
                                "run_id": run.id,
                                "idempotency_key": f"company_reactivated:{source_id}:{row.source_row_id}:{run.id}",
                                "payload": {
                                    "company_id": str(row.existing_company_id),
                                    "source_record_id": str(row.source_record_id),
                                    "source_row_id": row.source_row_id,
                                    "change_scope": "canonical",
                                    "research_input_hash": row.staged_company_data_hash,
                                    "profile_version": profile_version,
                                },
                                "status": "pending",
                                "attempt_count": 0,
                                "available_at": now,
                                "created_at": now,
                            }
                        )
                sync_items_payload.append(
                    {
                        "id": uuid.uuid4(),
                        "run_id": run.id,
                        "source_record_id": row.source_record_id,
                        "staged_record_id": row.staged_record_id,
                        "source_row_id": row.source_row_id,
                        "classification": "unchanged",
                        "changed_fields": ["source_status"] if was_missing else [],
                        "previous_hash": row.existing_company_data_hash,
                        "incoming_hash": row.staged_company_data_hash,
                        "processing_status": "applied" if was_missing else "skipped",
                    }
                )
                continue

            if row.classification == "modified":
                assert row.source_record_id is not None
                normalized = row.staged_normalized_data or {}
                changed_fields = _compute_changed_fields(row, normalized)
                company_data_changed = (
                    row.staged_company_data_hash != row.existing_company_data_hash
                )
                website_changed = "website" in changed_fields
                name_only_changed = (
                    company_data_changed and not website_changed and "company_name" in changed_fields
                )
                was_missing = row.existing_source_status in {"suspected_missing", "inactive"}
                old_values = {
                    "company_name": row.existing_company_name,
                    "website": row.existing_website,
                    "description": row.existing_description,
                    "notes": row.existing_notes,
                    "source_status": row.existing_source_status,
                }
                new_values = {
                    "company_name": normalized["company_name"],
                    "website": normalized["website"],
                    "description": normalized["description"],
                    "notes": normalized["notes"],
                    "source_status": "active",
                }
                if was_missing and "source_status" not in changed_fields:
                    changed_fields.append("source_status")

                await session.execute(
                    update(SourceCompanyRecord)
                    .where(SourceCompanyRecord.id == row.source_record_id)
                    .values(
                        source_company_name=normalized["company_name"],
                        source_website=normalized["website"],
                        source_description=normalized["description"],
                        source_notes=normalized["notes"],
                        company_data_hash=row.staged_company_data_hash,
                        metadata_hash=row.staged_metadata_hash,
                        source_status="active",
                        consecutive_missing_count=0,
                        last_seen_snapshot_id=snapshot.id,
                        last_seen_at=now,
                        updated_at=now,
                    )
                )
                history_payload.append(
                    {
                        "id": uuid.uuid4(),
                        "source_record_id": row.source_record_id,
                        "run_id": run.id,
                        "change_type": "updated",
                        "old_values": old_values,
                        "new_values": new_values,
                        "changed_fields": changed_fields,
                        "created_at": now,
                    }
                )
                if row.existing_company_id is not None:
                    event_type = (
                        "COMPANY_DATA_CHANGED"
                        if company_data_changed
                        else "COMPANY_METADATA_CHANGED"
                    )
                    # Clearly distinguish source-only metadata edits from canonical changes.
                    change_scope = "canonical" if company_data_changed else "source_only"
                    outbox_payload.append(
                        {
                            "id": uuid.uuid4(),
                            "event_type": event_type,
                            "aggregate_id": row.existing_company_id,
                            "source_record_id": row.source_record_id,
                            "run_id": run.id,
                            "idempotency_key": f"{event_type.lower()}:{source_id}:{row.source_row_id}:{run.id}",
                            "payload": {
                                "company_id": str(row.existing_company_id),
                                "source_id": str(source_id),
                                "source_record_id": str(row.source_record_id),
                                "source_row_id": row.source_row_id,
                                "changed_fields": changed_fields,
                                "company_data_changed": company_data_changed,
                                "website_changed": website_changed,
                                "name_only_changed": name_only_changed,
                                "change_scope": change_scope,
                                "research_input_hash": row.staged_company_data_hash,
                                "profile_version": profile_version,
                            },
                            "status": "pending",
                            "attempt_count": 0,
                            "available_at": now,
                            "created_at": now,
                        }
                    )
                sync_items_payload.append(
                    {
                        "id": uuid.uuid4(),
                        "run_id": run.id,
                        "source_record_id": row.source_record_id,
                        "staged_record_id": row.staged_record_id,
                        "source_row_id": row.source_row_id,
                        "classification": "modified",
                        "changed_fields": changed_fields,
                        "previous_hash": row.existing_company_data_hash,
                        "incoming_hash": row.staged_company_data_hash,
                        "processing_status": "applied",
                    }
                )
                continue

            if row.classification == "missing":
                assert row.source_record_id is not None
                if hold_deletions:
                    # Anomaly safeguard: record missing candidate without incrementing counters or deactivating.
                    sync_items_payload.append(
                        {
                            "id": uuid.uuid4(),
                            "run_id": run.id,
                            "source_record_id": row.source_record_id,
                            "staged_record_id": None,
                            "source_row_id": row.source_row_id,
                            "classification": "missing",
                            "changed_fields": [],
                            "previous_hash": row.existing_company_data_hash,
                            "incoming_hash": None,
                            "processing_status": "skipped",
                        }
                    )
                    continue

                decision = evaluate_missing_observation(
                    current_status=row.existing_source_status or "active",
                    current_missing_count=row.existing_missing_count or 0,
                    confirmation_threshold=missing_confirmation_threshold,
                )
                await session.execute(
                    update(SourceCompanyRecord)
                    .where(SourceCompanyRecord.id == row.source_record_id)
                    .values(
                        source_status=decision.new_source_status,
                        consecutive_missing_count=decision.new_consecutive_missing_count,
                        updated_at=now,
                    )
                )
                if decision.should_deactivate:
                    deactivated_count += 1
                    history_payload.append(
                        {
                            "id": uuid.uuid4(),
                            "source_record_id": row.source_record_id,
                            "run_id": run.id,
                            "change_type": "deactivated",
                            "old_values": {
                                "source_status": row.existing_source_status,
                                "consecutive_missing_count": row.existing_missing_count,
                            },
                            "new_values": {
                                "source_status": "inactive",
                                "consecutive_missing_count": decision.new_consecutive_missing_count,
                            },
                            "changed_fields": ["source_status", "consecutive_missing_count"],
                            "created_at": now,
                        }
                    )
                    if row.existing_company_id is not None:
                        outbox_payload.append(
                            {
                                "id": uuid.uuid4(),
                                "event_type": "COMPANY_SOURCE_DEACTIVATED",
                                "aggregate_id": row.existing_company_id,
                                "source_record_id": row.source_record_id,
                                "run_id": run.id,
                                "idempotency_key": f"company_deactivated:{source_id}:{row.source_row_id}:{run.id}",
                                "payload": {
                                    "company_id": str(row.existing_company_id),
                                    "source_record_id": str(row.source_record_id),
                                    "source_row_id": row.source_row_id,
                                    "change_scope": "source_only",
                                },
                                "status": "pending",
                                "attempt_count": 0,
                                "available_at": now,
                                "created_at": now,
                            }
                        )
                sync_items_payload.append(
                    {
                        "id": uuid.uuid4(),
                        "run_id": run.id,
                        "source_record_id": row.source_record_id,
                        "staged_record_id": None,
                        "source_row_id": row.source_row_id,
                        "classification": "missing",
                        "changed_fields": ["source_status"] if decision.should_deactivate else [],
                        "previous_hash": row.existing_company_data_hash,
                        "incoming_hash": None,
                        "processing_status": "applied",
                    }
                )

        # Insert new companies and source records together before FK-backed bulk inserts.
        await session.flush()

        if sync_items_payload:
            await session.execute(pg_insert(SyncRunItem).values(sync_items_payload))
        if history_payload:
            await session.execute(pg_insert(CompanyChangeHistory).values(history_payload))
        if outbox_payload:
            await session.execute(
                pg_insert(OutboxEvent)
                .values(outbox_payload)
                .on_conflict_do_nothing(index_elements=[OutboxEvent.idempotency_key])
            )
            outbox_events_created = len(outbox_payload)

        # Record validated schema hash / timestamp on the source.
        source_obj = await session.get(DataSource, source_id)
        if source_obj is not None:
            if source_obj.schema_hash is None:
                source_obj.schema_hash = snapshot.schema_hash
            source_obj.last_validated_schema_at = now

        # Advance checkpoint only inside the same committing transaction as all source updates.
        await self._source_repo.advance_checkpoint(
            session,
            source_id=source_id,
            run_id=run.id,
            snapshot_id=snapshot.id,
            source_revision=snapshot.source_revision,
            verified_at=now,
        )

        await session.execute(
            update(IngestionRun)
            .where(IngestionRun.id == run.id)
            .values(
                status="completed",
                consistency_status=snapshot.consistency_status,
                completed_at=now,
                rows_received=rows_received,
                rows_valid=rows_valid,
                rows_invalid=rows_invalid,
                rows_new=counts["new"],
                rows_modified=counts["modified"],
                rows_unchanged=counts["unchanged"],
                rows_missing=counts["missing"],
            )
        )

        return SyncSummary(
            rows_received=rows_received,
            rows_valid=rows_valid,
            rows_invalid=rows_invalid,
            rows_new=counts["new"],
            rows_modified=counts["modified"],
            rows_unchanged=counts["unchanged"],
            rows_missing=counts["missing"],
            deactivated_count=deactivated_count,
            outbox_events_created=outbox_events_created,
            anomalies_recorded=len(detected_anomalies),
            deletions_held=hold_deletions,
        )
