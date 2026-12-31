from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class DetectedAnomaly:
    anomaly_type: str
    severity: str
    details: dict[str, Any]
    hold_deletions: bool


def evaluate_snapshot_anomalies(
    *,
    existing_active_count: int,
    rows_received: int,
    rows_invalid: int,
    duplicate_id_count: int,
    missing_candidate_count: int,
    consistency_status: str,
    min_rows_for_drop_anomaly: int = 10,
    max_missing_drop_ratio: float = 0.30,
    max_invalid_spike_ratio: float = 0.25,
    max_duplicate_spike_count: int = 5,
) -> list[DetectedAnomaly]:
    """Decision 2 safety checks: decide whether destructive missing updates are safe."""
    anomalies: list[DetectedAnomaly] = []

    if consistency_status != "verified":
        anomalies.append(
            DetectedAnomaly(
                anomaly_type="unverified_consistency",
                severity="high",
                details={
                    "consistency_status": consistency_status,
                    "reason": "Snapshot revision marker could not be verified before/after read",
                },
                hold_deletions=True,
            )
        )

    if (
        existing_active_count >= min_rows_for_drop_anomaly
        and rows_received < existing_active_count
    ):
        drop_ratio = (existing_active_count - rows_received) / existing_active_count
        if drop_ratio >= max_missing_drop_ratio:
            anomalies.append(
                DetectedAnomaly(
                    anomaly_type="row_count_drop",
                    severity="critical",
                    details={
                        "existing_active_count": existing_active_count,
                        "rows_received": rows_received,
                        "drop_ratio": round(drop_ratio, 4),
                        "threshold": max_missing_drop_ratio,
                    },
                    hold_deletions=True,
                )
            )

    if (
        existing_active_count >= min_rows_for_drop_anomaly
        and missing_candidate_count > 0
    ):
        missing_ratio = missing_candidate_count / existing_active_count
        if missing_ratio >= max_missing_drop_ratio:
            anomalies.append(
                DetectedAnomaly(
                    anomaly_type="missing_spike",
                    severity="high",
                    details={
                        "existing_active_count": existing_active_count,
                        "missing_candidate_count": missing_candidate_count,
                        "missing_ratio": round(missing_ratio, 4),
                        "threshold": max_missing_drop_ratio,
                    },
                    hold_deletions=True,
                )
            )

    if rows_received > 0:
        invalid_ratio = rows_invalid / rows_received
        if invalid_ratio >= max_invalid_spike_ratio:
            anomalies.append(
                DetectedAnomaly(
                    anomaly_type="invalid_spike",
                    severity="warning",
                    details={
                        "rows_received": rows_received,
                        "rows_invalid": rows_invalid,
                        "invalid_ratio": round(invalid_ratio, 4),
                        "threshold": max_invalid_spike_ratio,
                    },
                    hold_deletions=False,
                )
            )

    if duplicate_id_count >= max_duplicate_spike_count:
        anomalies.append(
            DetectedAnomaly(
                anomaly_type="duplicate_spike",
                severity="high",
                details={
                    "duplicate_id_count": duplicate_id_count,
                    "threshold": max_duplicate_spike_count,
                },
                hold_deletions=False,
            )
        )

    return anomalies
