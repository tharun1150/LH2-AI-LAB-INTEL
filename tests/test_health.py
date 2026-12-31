import re

from fastapi.testclient import TestClient

from app.core.config import Settings, get_settings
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
    monkeypatch.setattr("app.main.get_settings", lambda: Settings(_env_file=None, database_url=None))
    response = client.get("/health/ready")
    assert response.status_code == 503


def test_root_serves_json_and_html() -> None:
    json_resp = client.get("/", headers={"Accept": "application/json"})
    assert json_resp.status_code == 200
    assert json_resp.json()["endpoints"]["verdicts"] == "/api/v1/verdicts"
    assert json_resp.json()["endpoints"]["dashboard_live"] == "/api/v1/dashboard/live"
    assert json_resp.json()["endpoints"]["run_pipeline"] == "/api/v1/pipeline/run"

    html_resp = client.get("/", headers={"Accept": "text/html"})
    assert html_resp.status_code == 200
    assert "text/html" in html_resp.headers["content-type"]
    assert "no-store" in html_resp.headers.get("cache-control", "")
    assert "LH2 AI Lab Intel" in html_resp.text

    asset_match = re.search(r'src="(/assets/[^"]+\.js)"', html_resp.text)
    assert asset_match is not None
    assert client.get(asset_match.group(1)).status_code == 200


def test_intelligence_query_returns_503_without_database_url(monkeypatch) -> None:
    test_cfg = Settings(_env_file=None, database_url=None, admin_api_key="test-key")
    monkeypatch.setattr("app.api.intelligence_routes.get_settings", lambda: test_cfg)
    monkeypatch.setattr("app.core.security.get_settings", lambda: test_cfg)
    assert client.post("/api/v1/pipeline/run", json={}).status_code == 401
    assert client.get("/api/v1/verdicts").status_code == 401

    headers = {"X-Admin-API-Key": "test-key"}
    assert client.get("/api/v1/verdicts", headers=headers).status_code == 503
    assert client.get("/api/v1/dashboard/live", headers=headers).status_code == 503
    assert client.get("/api/v1/dashboard/sheet-status", headers=headers).status_code == 503


def test_dashboard_public_read_opens_get_and_keeps_writes_locked(monkeypatch) -> None:
    assert Settings(_env_file=None).dashboard_public_read is False

    public_cfg = Settings(
        _env_file=None,
        database_url=None,
        admin_api_key="test-key",
        dashboard_public_read=True,
    )
    monkeypatch.setattr("app.api.intelligence_routes.get_settings", lambda: public_cfg)
    monkeypatch.setattr("app.core.security.get_settings", lambda: public_cfg)

    # Read-only endpoints pass auth cleanly (503 only because DATABASE_URL is unset here)
    assert client.get("/api/v1/dashboard/live").status_code == 503
    assert client.get("/api/v1/dashboard/sheet-status").status_code == 503
    assert client.get("/api/v1/companies").status_code == 503
    assert client.get("/api/v1/verdicts").status_code == 503

    # Mutating / admin source endpoints MUST remain 401 without X-Admin-API-Key
    assert client.post("/api/v1/pipeline/run", json={}).status_code == 401
    assert client.get("/api/v1/sources").status_code == 401
    assert (
        client.post("/api/v1/sources/connect", json={"sheet_url_or_id": "1AlphaSheet_1234567890"})
        .status_code
        == 401
    )
