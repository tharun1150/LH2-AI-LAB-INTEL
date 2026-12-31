# LH2 AI Lab Intel

FastAPI service and hybrid Google Sheets ingestion/reconciliation engine backed by PostgreSQL (Neon), SQLAlchemy 2 async, Alembic, Google Drive push notifications, a PostgreSQL durable queue, and a transactional outbox.

## Local Setup

```bash
python3.12 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env  # fill in DATABASE_URL and Google vars (never commit .env)
```

## Database Migrations (Alembic)

Creates all 15 ingestion, reconciliation, anomaly, audit, and outbox tables (including partial unique indexes, CHECK constraints, and foreign keys):

```bash
alembic upgrade head
```

## Run API, Workers, and Scheduler

```bash
# API server (health, readiness, metrics, Drive webhook, admin triggers)
uvicorn app.main:app --reload

# Independent worker processes (add --once for single-shot/cron runs)
python -m app.modules.ingestion.workers.reconciliation_worker
python -m app.modules.ingestion.workers.outbox_worker
python -m scheduler.periodic_scheduler
```

### Key Endpoints
- `GET /health` — liveness probe (no DB required)
- `GET /health/ready` — readiness probe (checks `SELECT 1` on PostgreSQL)
- `GET /metrics` — in-process ingestion counters
- `POST /api/v1/ingestion/notifications/google-drive` — Google Drive push webhook (channel token verified in constant time)
- `POST /api/v1/ingestion/sources` — register a Google Sheet source (`X-Admin-API-Key` required)
- `POST /api/v1/ingestion/sources/{source_id}/reconcile` — enqueue manual reconciliation (`X-Admin-API-Key` required)
- `GET /api/v1/ingestion/sources/{source_id}/runs` — recent run summaries (`X-Admin-API-Key` required)
- `GET /api/v1/ingestion/sources/{source_id}/anomalies` — open/reviewed ingestion anomalies (`X-Admin-API-Key` required)
- `POST /api/v1/ingestion/anomalies/{anomaly_id}/review` — mark anomaly `reviewed` or `resolved` (`X-Admin-API-Key` required)

## Tests

```bash
# Unit + API tests (no database required)
pytest -v

# Full suite including real PostgreSQL integration + Alembic roundtrip tests
TEST_DATABASE_URL=postgresql://lh2:lh2@localhost:5432/lh2_test pytest -v
```

CI (`.github/workflows/ci.yml`) spins up PostgreSQL 16 and runs the full suite automatically on every push and PR to `main`.

## Docker

`Dockerfile` uses `mcr.microsoft.com/playwright/python:v1.66.1-noble`, matching `playwright==1.66.1` in `requirements.txt`. Always update both together.
