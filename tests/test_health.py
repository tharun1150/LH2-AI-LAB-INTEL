from fastapi.testclient import TestClient

from app.core.config import get_settings
from app.main import app

client = TestClient(app)


def test_health_returns_ok() -> None:
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_metrics_returns_expected_keys() -> None:
    response = client.get("/metrics")
    assert response.status_code == 200
    body = response.json()
    for key in (
        "reconciliation_runs_total",
        "reconciliation_failures_total",
        "reconciliation_duration_seconds_sum",
        "reconciliation_rows_processed",
        "reconciliation_queue_lag_seconds_last",
        "google_sheets_api_errors_total",
    ):
        assert key in body


def test_readiness_returns_503_without_database_url(monkeypatch) -> None:
    monkeypatch.delenv("DATABASE_URL", raising=False)
    get_settings.cache_clear()
    try:
        response = client.get("/health/ready")
        assert response.status_code == 503
    finally:
        get_settings.cache_clear()
