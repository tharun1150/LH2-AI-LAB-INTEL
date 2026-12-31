import re
from collections import defaultdict
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit

from app.integrations.google_sheets.snapshot_reader import RawSnapshotRow
from app.modules.ingestion.services.fingerprint_service import (
    compute_company_data_hash,
    compute_metadata_hash,
)
from app.modules.ingestion.services.normalisation_service import (
    extract_domain,
    normalize_company_name,
    normalize_optional_text,
    normalize_source_row_id,
    normalize_website,
)

_HOST_LABEL_RE = re.compile(r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$")


@dataclass(frozen=True)
class PreparedStagedRow:
    source_row_id: str
    row_number: int
    raw_data: dict[str, Any]
    normalized_data: dict[str, Any] | None
    company_data_hash: str | None
    metadata_hash: str | None
    validation_status: str
    validation_errors: list[dict[str, str]]

    def to_db_dict(self) -> dict[str, Any]:
        return {
            "source_row_id": self.source_row_id,
            "row_number": self.row_number,
            "raw_data": self.raw_data,
            "normalized_data": self.normalized_data,
            "company_data_hash": self.company_data_hash,
            "metadata_hash": self.metadata_hash,
            "validation_status": self.validation_status,
            "validation_errors": self.validation_errors,
        }


def is_valid_website_url(normalized_url: str) -> bool:
    if not normalized_url or any(ch.isspace() for ch in normalized_url):
        return False
    parts = urlsplit(normalized_url)
    if parts.scheme not in {"http", "https"}:
        return False
    hostname = parts.hostname
    if not hostname or "." not in hostname:
        return False
    labels = hostname.split(".")
    if any(not _HOST_LABEL_RE.match(label) for label in labels):
        return False
    if len(labels[-1]) < 2 or not labels[-1].isalpha():
        return False
    return True


def validate_and_prepare_rows(rows: tuple[RawSnapshotRow, ...]) -> list[PreparedStagedRow]:
    """Perform row-level validation, deduplication, normalisation, and hashing.

    Duplicate source_row_ids within the same snapshot are collapsed into a single
    invalid staging row so previous authoritative records are protected and
    UNIQUE (snapshot_id, source_row_id) is preserved.
    """
    by_source_id: dict[str, list[RawSnapshotRow]] = defaultdict(list)
    blank_id_rows: list[RawSnapshotRow] = []

    for row in rows:
        source_row_id = normalize_source_row_id(row.raw_data.get("source_row_id"))
        if not source_row_id:
            blank_id_rows.append(row)
        else:
            by_source_id[source_row_id].append(row)

    prepared: list[PreparedStagedRow] = []

    for row in blank_id_rows:
        synthetic_id = f"__invalid_row_{row.row_number}"
        prepared.append(
            PreparedStagedRow(
                source_row_id=synthetic_id,
                row_number=row.row_number,
                raw_data=row.raw_data,
                normalized_data=None,
                company_data_hash=None,
                metadata_hash=None,
                validation_status="invalid",
                validation_errors=[
                    {
                        "field": "source_row_id",
                        "code": "missing_source_row_id",
                        "message": "Company ID is required",
                    }
                ],
            )
        )

    for source_row_id, occurrences in by_source_id.items():
        if len(occurrences) > 1:
            row_numbers = [o.row_number for o in occurrences]
            prepared.append(
                PreparedStagedRow(
                    source_row_id=source_row_id,
                    row_number=occurrences[0].row_number,
                    raw_data={
                        "source_row_id": source_row_id,
                        "occurrences": [
                            {"row_number": o.row_number, "raw_data": o.raw_data}
                            for o in occurrences
                        ],
                    },
                    normalized_data=None,
                    company_data_hash=None,
                    metadata_hash=None,
                    validation_status="invalid",
                    validation_errors=[
                        {
                            "field": "source_row_id",
                            "code": "duplicate_source_row_id",
                            "message": f"Duplicate Company ID found in rows {row_numbers}",
                        }
                    ],
                )
            )
            continue

        row = occurrences[0]
        raw = row.raw_data
        errors: list[dict[str, str]] = []

        company_name = normalize_company_name(raw.get("company_name"))
        if not company_name:
            errors.append(
                {
                    "field": "company_name",
                    "code": "missing_company_name",
                    "message": "Company name is required",
                }
            )

        raw_website = raw.get("website", "")
        normalized_website = normalize_website(raw_website)
        if not str(raw_website).strip():
            errors.append(
                {
                    "field": "website",
                    "code": "missing_website",
                    "message": "Website is required",
                }
            )
        elif not is_valid_website_url(normalized_website):
            errors.append(
                {
                    "field": "website",
                    "code": "invalid_website",
                    "message": f"Website '{raw_website}' is not a valid URL",
                }
            )

        description = normalize_optional_text(raw.get("description"))
        notes = normalize_optional_text(raw.get("notes"))

        if errors:
            prepared.append(
                PreparedStagedRow(
                    source_row_id=source_row_id,
                    row_number=row.row_number,
                    raw_data=raw,
                    normalized_data=None,
                    company_data_hash=None,
                    metadata_hash=None,
                    validation_status="invalid",
                    validation_errors=errors,
                )
            )
            continue

        domain = extract_domain(normalized_website)
        normalized_data = {
            "company_name": company_name,
            "website": normalized_website,
            "domain": domain,
            "description": description,
            "notes": notes,
        }
        prepared.append(
            PreparedStagedRow(
                source_row_id=source_row_id,
                row_number=row.row_number,
                raw_data=raw,
                normalized_data=normalized_data,
                company_data_hash=compute_company_data_hash(
                    company_name=company_name,
                    website=normalized_website,
                ),
                metadata_hash=compute_metadata_hash(
                    description=description,
                    notes=notes,
                ),
                validation_status="valid",
                validation_errors=[],
            )
        )

    prepared.sort(key=lambda r: r.row_number)
    return prepared
