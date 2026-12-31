import uuid
from dataclasses import dataclass
from typing import Any, Optional

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession


@dataclass(frozen=True)
class ClassifiedRow:
    source_row_id: str
    classification: str  # new | modified | unchanged | missing | invalid
    source_record_id: Optional[uuid.UUID]
    staged_record_id: Optional[uuid.UUID]
    staged_normalized_data: Optional[dict[str, Any]]
    staged_company_data_hash: Optional[str]
    staged_metadata_hash: Optional[str]
    staged_validation_errors: list[Any]
    existing_company_id: Optional[uuid.UUID]
    existing_company_name: Optional[str]
    existing_website: Optional[str]
    existing_description: Optional[str]
    existing_notes: Optional[str]
    existing_company_data_hash: Optional[str]
    existing_metadata_hash: Optional[str]
    existing_source_status: Optional[str]
    existing_missing_count: Optional[int]


CLASSIFICATION_SQL = text(
    """
    WITH staged AS (
        SELECT
            id,
            source_row_id,
            normalized_data,
            company_data_hash,
            metadata_hash,
            validation_status,
            validation_errors
        FROM staged_company_records
        WHERE snapshot_id = :snapshot_id
    ),
    existing AS (
        SELECT
            id,
            source_row_id,
            company_id,
            source_company_name,
            source_website,
            source_description,
            source_notes,
            company_data_hash,
            metadata_hash,
            source_status,
            consecutive_missing_count
        FROM source_company_records
        WHERE source_id = :source_id
    )
    SELECT
        COALESCE(st.source_row_id, ex.source_row_id) AS source_row_id,
        CASE
            WHEN st.id IS NOT NULL AND st.validation_status = 'invalid' THEN 'invalid'
            WHEN st.id IS NOT NULL AND ex.id IS NULL THEN 'new'
            WHEN st.id IS NOT NULL AND ex.id IS NOT NULL AND (
                st.company_data_hash IS DISTINCT FROM ex.company_data_hash
                OR st.metadata_hash IS DISTINCT FROM ex.metadata_hash
            ) THEN 'modified'
            WHEN st.id IS NOT NULL AND ex.id IS NOT NULL THEN 'unchanged'
            ELSE 'missing'
        END AS classification,
        ex.id AS source_record_id,
        st.id AS staged_record_id,
        st.normalized_data AS staged_normalized_data,
        st.company_data_hash AS staged_company_data_hash,
        st.metadata_hash AS staged_metadata_hash,
        st.validation_errors AS staged_validation_errors,
        ex.company_id AS existing_company_id,
        ex.source_company_name AS existing_company_name,
        ex.source_website AS existing_website,
        ex.source_description AS existing_description,
        ex.source_notes AS existing_notes,
        ex.company_data_hash AS existing_company_data_hash,
        ex.metadata_hash AS existing_metadata_hash,
        ex.source_status AS existing_source_status,
        ex.consecutive_missing_count AS existing_missing_count
    FROM staged st
    FULL OUTER JOIN existing ex
        ON st.source_row_id = ex.source_row_id
    WHERE
        st.id IS NOT NULL
        OR (
            :include_missing = true
            AND ex.source_status IN ('active', 'suspected_missing')
        )
    ORDER BY COALESCE(st.source_row_id, ex.source_row_id)
    """
)


async def classify_snapshot_in_sql(
    session: AsyncSession,
    *,
    source_id: uuid.UUID,
    snapshot_id: uuid.UUID,
    include_missing: bool,
) -> list[ClassifiedRow]:
    """Compare staged snapshot rows against synced source records in one set-based SQL query."""
    result = await session.execute(
        CLASSIFICATION_SQL,
        {
            "source_id": source_id,
            "snapshot_id": snapshot_id,
            "include_missing": include_missing,
        },
    )
    rows: list[ClassifiedRow] = []
    for mapping in result.mappings().all():
        rows.append(
            ClassifiedRow(
                source_row_id=mapping["source_row_id"],
                classification=mapping["classification"],
                source_record_id=mapping["source_record_id"],
                staged_record_id=mapping["staged_record_id"],
                staged_normalized_data=mapping["staged_normalized_data"],
                staged_company_data_hash=mapping["staged_company_data_hash"],
                staged_metadata_hash=mapping["staged_metadata_hash"],
                staged_validation_errors=mapping["staged_validation_errors"] or [],
                existing_company_id=mapping["existing_company_id"],
                existing_company_name=mapping["existing_company_name"],
                existing_website=mapping["existing_website"],
                existing_description=mapping["existing_description"],
                existing_notes=mapping["existing_notes"],
                existing_company_data_hash=mapping["existing_company_data_hash"],
                existing_metadata_hash=mapping["existing_metadata_hash"],
                existing_source_status=mapping["existing_source_status"],
                existing_missing_count=mapping["existing_missing_count"],
            )
        )
    return rows
