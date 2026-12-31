# LH2 AI Lab Intel

End-to-end **LH2 Company Intelligence Agent** built with FastAPI, PostgreSQL (Neon), SQLAlchemy 2 async, Alembic, Google Sheets/Drive hybrid ingestion, Playwright + RSS evidence collection, Gemini structured evaluation, and idempotent Google Sheets write-back.

## End-to-End Architecture (7 Domains · 20 Tables · 24 Concepts)

```mermaid
flowchart TD
    A["Google Sheet (Input Tab: Sheet1)"] --> B["Drive Push Notification (fast)"]
    A --> C["30-Min Safety Scheduler (backup)"]
    B --> D["Webhook Receiver (token + channel dedup)"]
    C --> E["Durable Queue + Debounce (PostgreSQL)"]
    D --> E
    E --> F["Snapshot Reading (schema + revision checks)"]
    F --> G["Validation, Normalisation & SHA-256 Fingerprints"]
    G --> H["Staging Tables"]
    H --> I["Set-Based Classification + Anomaly Safeguards"]
    I --> J["Safe Company Sync + Transactional Outbox"]
    J --> K["Independent Signal Collection (Playwright / HTTPX / RSS)"]
    K --> L["Evidence Normalization & Quality Validation"]
    L --> M["Persist Evidence (evidence_records)"]
    M --> N["Load Target Profile + LLM Evaluation (Gemini)"]
    N --> O["Structured Verdict Validation"]
    O --> P["Persist Verdict & Evidence Links (verdicts, verdict_evidence)"]
    P --> Q["Google Sheets Write-Back (Results Tab + sheet_sync_logs)"]
```

### PostgreSQL Schema (20 tables across 7 domains)
| Domain | Tables | Count |
|---|---|---:|
| 1. Source management | `data_sources`, `source_channels`, `source_checkpoints` | 3 |
| 2. Triggers & runs | `notification_events`, `reconciliation_requests`, `ingestion_runs` | 3 |
| 3. Staging | `ingestion_snapshots`, `staged_company_records` | 2 |
| 4. Companies | `companies`, `source_company_records` | 2 |
| 5. Audit & safety | `sync_run_items`, `company_change_history`, `ingestion_anomalies` | 3 |
| 6. Downstream work | `outbox_events`, `intelligence_jobs` | 2 |
| 7. Company intelligence | `research_runs`, `evidence_records`, `verdicts`, `verdict_evidence`, `sheet_sync_logs` | 5 |

## Target Profile Definition (Configurable)

Defined in [app/core/target_profile.py](file:///Users/allatharun/LH2-AI-LAB-INTEL/app/core/target_profile.py) (`profile_version = 1`).
> Note: This is a **configurable example profile** — not a hardcoded assumption about LH2's internal policy.

- **Name:** B2B Enterprise AI & Frontier Labs
- **Criteria & weights (total 100%):**
  - `core_ai_product` (35%): Core AI/ML product, platform, or research focus
  - `b2b_enterprise_readiness` (25%): Enterprise offerings, APIs, developer platforms, or commercial deployment
  - `technical_depth` (20%): Original models, publications, engineering hiring, or differentiation
  - `market_traction` (20%): Recent independent third-party news, partnerships, adoption, or funding
- **Decision rules:**
  - `fit`: `fit_score >= 70`
  - `partial_fit`: `40 <= fit_score < 70`
  - `not_fit`: `fit_score < 40`
  - `insufficient_data`: no quality evidence collected (deterministic, no LLM call)

## Collection Method Honesty
`evidence_records.collection_method` records the **actual** method used:
- `playwright` — real headless Chromium browser automation
- `httpx` — plain HTTP fallback (never labeled `playwright`)
- `rss` — Google News RSS feed
- `manual` — manual evidence entry

## Deployment Processes
All processes share this single codebase and connect to Neon Postgres:
- **API Web Service (Render):** `uvicorn app.main:app --host 0.0.0.0 --port ${PORT:-8000}`
- **Scheduled Pipeline (GitHub Actions `.github/workflows/pipeline.yml`, every 30 min):**
  1. `python -m scheduler.periodic_scheduler --once` (safety scan + Drive channel renewal + staging retention)
  2. `python -m app.modules.ingestion.workers.reconciliation_worker --once`
  3. `python -m app.modules.ingestion.workers.outbox_worker --once`
  4. `python -m app.pipeline --once` (research → evidence → Gemini verdict → `Results` tab write-back)

## Local Setup & Commands

```bash
python3.12 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env  # fill in DATABASE_URL and Google/Gemini vars (never commit .env)

alembic upgrade head
uvicorn app.main:app --reload
```

## Tests

```bash
# Unit + API tests (no DB required)
pytest -v

# Full suite including real PostgreSQL + Alembic roundtrip tests (all 20 tables)
TEST_DATABASE_URL=postgresql://lh2:lh2@localhost:5432/lh2_test pytest -v
```

CI (`.github/workflows/ci.yml`) runs the full suite against PostgreSQL 16 on every push and PR to `main`.

## Docker

`Dockerfile` uses `mcr.microsoft.com/playwright/python:v1.66.1-noble`, matching `playwright==1.66.1` in `requirements.txt`. Always update both together.
