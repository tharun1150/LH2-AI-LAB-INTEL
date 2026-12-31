import hashlib
import json
from typing import Optional


def _sha256_canonical(fields: dict[str, str]) -> str:
    serialized = json.dumps(fields, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()


def compute_company_data_hash(*, company_name: str, website: str) -> str:
    """Hash research-relevant company identity/website fields."""
    return _sha256_canonical(
        {
            "company_name": company_name,
            "website": website,
        }
    )


def compute_metadata_hash(*, description: Optional[str], notes: Optional[str]) -> str:
    """Hash non-research metadata fields separately to avoid unnecessary research reruns."""
    return _sha256_canonical(
        {
            "description": description or "",
            "notes": notes or "",
        }
    )
