from dataclasses import dataclass


@dataclass(frozen=True)
class MissingObservationDecision:
    new_consecutive_missing_count: int
    new_source_status: str
    should_deactivate: bool


def can_evaluate_deletions(
    *,
    snapshot_is_complete: bool,
    consistency_status: str = "verified",
    snapshot_row_count: int,
    existing_active_count: int,
    allow_empty_snapshot_deletions: bool,
) -> bool:
    """Guard deletion detection against incomplete, unverified, or empty snapshots."""
    if not snapshot_is_complete:
        return False
    if consistency_status != "verified":
        return False
    if (
        snapshot_row_count == 0
        and existing_active_count > 0
        and not allow_empty_snapshot_deletions
    ):
        return False
    return True


def evaluate_missing_observation(
    *,
    current_status: str,
    current_missing_count: int,
    confirmation_threshold: int,
) -> MissingObservationDecision:
    """Require consecutive verified missing snapshots before soft-deactivating."""
    next_count = current_missing_count + 1
    if next_count >= confirmation_threshold:
        return MissingObservationDecision(
            new_consecutive_missing_count=next_count,
            new_source_status="inactive",
            should_deactivate=(current_status != "inactive"),
        )
    return MissingObservationDecision(
        new_consecutive_missing_count=next_count,
        new_source_status="suspected_missing",
        should_deactivate=False,
    )
