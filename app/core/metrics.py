from dataclasses import dataclass, field
from threading import Lock


@dataclass
class IngestionMetrics:
    reconciliation_runs_total: int = 0
    reconciliation_failures_total: int = 0
    reconciliation_duration_seconds_sum: float = 0.0
    reconciliation_rows_processed: int = 0
    reconciliation_queue_lag_seconds_last: float = 0.0
    google_sheets_api_errors_total: int = 0
    _lock: Lock = field(default_factory=Lock, repr=False, compare=False)

    def inc_runs(self) -> None:
        with self._lock:
            self.reconciliation_runs_total += 1

    def inc_failures(self) -> None:
        with self._lock:
            self.reconciliation_failures_total += 1

    def observe_duration(self, seconds: float) -> None:
        with self._lock:
            self.reconciliation_duration_seconds_sum += max(0.0, seconds)

    def add_rows_processed(self, count: int) -> None:
        with self._lock:
            self.reconciliation_rows_processed += max(0, count)

    def set_queue_lag(self, seconds: float) -> None:
        with self._lock:
            self.reconciliation_queue_lag_seconds_last = max(0.0, seconds)

    def inc_sheets_errors(self) -> None:
        with self._lock:
            self.google_sheets_api_errors_total += 1

    def snapshot(self) -> dict[str, float | int]:
        with self._lock:
            return {
                "reconciliation_runs_total": self.reconciliation_runs_total,
                "reconciliation_failures_total": self.reconciliation_failures_total,
                "reconciliation_duration_seconds_sum": round(
                    self.reconciliation_duration_seconds_sum, 6
                ),
                "reconciliation_rows_processed": self.reconciliation_rows_processed,
                "reconciliation_queue_lag_seconds_last": round(
                    self.reconciliation_queue_lag_seconds_last, 6
                ),
                "google_sheets_api_errors_total": self.google_sheets_api_errors_total,
            }


metrics = IngestionMetrics()
