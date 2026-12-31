# LH2 AI Lab Intel

End-to-end **LH2 Company Intelligence Agent** built with FastAPI, React, PostgreSQL (Neon), SQLAlchemy 2 async, Alembic, Google Sheets/Drive hybrid ingestion, separated HTTPX + RSS + Playwright evidence collection, quota-aware multi-provider LLM evaluation with backend Python scoring, and idempotent 4-tab Google Sheets write-back.

- **Live Deployed App:** https://lh2-ai-automation.onrender.com *(unlocks with `X-Admin-API-Key`)*

## End-to-End Architecture (7 Domains · 25 Tables)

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
    J --> K["Research Run + Immutable Target Profile (target_profiles / target_profile_versions)"]
    K --> L1["S1: Official Website (httpx + BeautifulSoup)"]
    K --> L2["S2: External Market & News (rss + article fetch + origin_group)"]
    K --> L3["S3: Browser Verification (playwright only, no fallback)"]
    L1 --> M["Evidence Normalization, Provenance, Freshness & Conflict Checks"]
    L2 --> M
    L3 --> M
    M --> N{"Evidence Sufficiency Gate"}
    N -- No --> O1["Deterministic insufficient_data Verdict (no LLM call)"]
    N -- Yes --> P["Gemini Evaluation (untrusted-evidence tags + EV-ID citation check)"]
    P --> Q["Backend Weighted Scoring + Confidence / Browser / Conflict Rules"]
    Q --> R["Persist Verdicts & Links (verdicts, verdict_evidence)"]
    O1 --> R
    R --> S["Idempotent 4-Tab Google Sheets Write-Back (Sheet1, Results, Evidence, Pipeline Runs)"]
```

### PostgreSQL Schema (25 tables across 7 domains)
| Domain | Tables | Count |
|---|---|---:|
| 1. Source management | `data_sources`, `source_channels`, `source_checkpoints` | 3 |
| 2. Triggers & runs | `notification_events`, `reconciliation_requests`, `ingestion_runs` | 3 |
| 3. Staging | `ingestion_snapshots`, `staged_company_records` | 2 |
| 4. Companies | `companies`, `source_company_records` | 2 |
| 5. Audit & safety | `sync_run_items`, `company_change_history`, `ingestion_anomalies` | 3 |
| 6. Downstream work | `outbox_events`, `intelligence_jobs` | 2 |
| 7. Company intelligence | `target_profiles`, `target_profile_versions`, `research_runs`, `signal_tasks`, `evidence_records`, `verdicts`, `verdict_evidence`, `sheet_sync_logs`, `batches`, `stage_runs` | 10 |

## Target Profile Definition (Configurable)

Defined in [company_requirements.txt](company_requirements.txt) (plain-text editable requirements) and [app/core/target_profile.py](app/core/target_profile.py) (`profile_version = 1`), and persisted immutably in `target_profiles` / `target_profile_versions`.
> Note: Edit [company_requirements.txt](company_requirements.txt) directly with your own criteria — both evidence matching and the Gemini prompt pick it up automatically without modifying Python code.

- **Name:** B2B Enterprise AI & Frontier Labs
- **Criteria & weights (total 100%):**
  - `core_ai_product` (35%): Core AI/ML product, platform, or research focus
  - `b2b_enterprise_readiness` (25%): Enterprise offerings, APIs, security/compliance, or B2B deployments
  - `technical_depth` (20%): Research publications, technical documentation, benchmarks, or ML engineering hiring
  - `market_traction` (20%): Independent news coverage, partnerships, enterprise customers, or funding
- **Backend decision rules (computed in Python in [app/judge.py](app/judge.py)):**
  - `insufficient_data`: failed evidence sufficiency gate (deterministic, no LLM call)
  - `needs_review`: >= 2 `unknown` criteria, conflicting evidence, `fit_score >= 70` with `confidence < 0.65`, or `fit_score >= 70` without `browser_verified=True`
  - `fit`: `fit_score >= 70` with `confidence >= 0.65`, no unresolved conflicts, and `browser_verified=True`
  - `partial_fit`: `40 <= fit_score < 70`
  - `not_fit`: `fit_score < 40`

## Signal Separation & Collection Method Honesty
Three tracked `signal_tasks` run per company `ResearchRun`:
- `official_website` (`collection_method = 'httpx'`): bounded public page fetch + BeautifulSoup extraction
- `external_market` (`collection_method = 'rss'`): news discovery + underlying article fetch + `origin_group` wire/syndication deduplication
- `browser_verification` (`collection_method = 'playwright'`): real headless Chromium DOM inspection — never falls back to `httpx` or fakes `playwright` labels (unverified failures are recorded honestly on `signal_tasks`).

`evidence_records.collection_method` also permits `manual` for operator-supplied entries.

## Deployment Processes & On-Demand API
All processes share this single codebase and connect to Neon Postgres:
- **Docker / Render Web Service (`Dockerfile`):** Runs `alembic upgrade head && uvicorn app.main:app --host 0.0.0.0 --port ${PORT:-8000}` with `ENABLE_EMBEDDED_WORKERS=true` (so Google Drive webhooks and UI **Sync & Start** requests wake an in-process background worker cycle right away) and `DASHBOARD_PUBLIC_READ=true` (so the live React dashboard view and copyable tables/reports open without an Admin Key while mutating actions remain admin-protected; defaults to `false` in code/Compose).
  - `GET /`: React dashboard UI (browsers, `Cache-Control: no-store`) or JSON service index (API clients) — includes live Sheet sync detector, `+ Connect / Switch Sheet` modal, 30s rolling window & change bar graph, ETA pie chart, last-30m completion pie chart, instant fit verdict filtering, evidence drawer, and one-click Copy (Sheet link, visible TSV table, JSON, company report, evidence URLs)
  - `GET /health`, `GET /health/ready`, `GET /metrics`: liveness, DB readiness, and metrics
  - Read-only telemetry routes (public when `DASHBOARD_PUBLIC_READ=true`, or `X-Admin-API-Key` when `false`):
    - `GET /api/v1/dashboard/live`, `GET /api/v1/dashboard/sheet-status`: live Sheet link, New/Changed/Unchanged stats, invalid row alerts, ETA in minutes, and side-by-side Sheet + verdict rows
    - `GET /api/v1/companies`, `GET /api/v1/companies/{source_record_id}`, `GET /api/v1/verdicts`: query persisted verdicts, reasoning, follow-up questions, signal tasks, and evidence on demand
  - Admin-protected mutation & source management routes (`X-Admin-API-Key` always required):
    - `GET /api/v1/sources`, `POST /api/v1/sources/connect`: list connected Google Sheets or validate & switch to a new Google Sheet URL/ID cleanly
    - `POST /api/v1/pipeline/run`: trigger end-to-end ingestion, outbox dispatch, research, LLM judgment, and **4-tab Sheets write-back** (`Sheet1` in-row columns, `Results`, `Evidence`, and `Pipeline Runs`) on demand
- **Scheduled Pipeline (GitHub Actions `.github/workflows/pipeline.yml`, every 30 min):**
  1. `python -m scheduler.periodic_scheduler --once` (safety scan + Drive channel renewal + staging retention)
  2. `python -m app.modules.ingestion.workers.reconciliation_worker --once --max-items 100 --max-seconds 300` (drains queued reconciliations)
  3. `python -m app.modules.ingestion.workers.outbox_worker --once --batch-size 50 --max-batches 50` (drains transactional outbox)
  4. `python -m app.pipeline --once --max-jobs 50 --max-seconds 600` (retries failed Sheet syncs, drains intelligence jobs -> `Results` tab write-back)

## Local Setup & Commands

```bash
python3.12 -m venv .venv
source .venv/bin/activate
pip install -r requirements-dev.txt
cp .env.example .env  # fill in DATABASE_URL and Google/Gemini vars (never commit .env)

npm --prefix frontend install && npm --prefix frontend run build
alembic upgrade head
uvicorn app.main:app --reload
```

## Tests

```bash
pip install -r requirements-dev.txt

# Unit + API tests (no DB required)
pytest -v

# Full suite including real PostgreSQL + Alembic roundtrip tests (all 25 tables)
TEST_DATABASE_URL=postgresql://lh2:lh2@localhost:5432/lh2_test pytest -v
```

CI (`.github/workflows/ci.yml`) runs the full suite against PostgreSQL 16 on every push and PR to `main`.

## Docker & Docker Compose

`Dockerfile` uses `mcr.microsoft.com/playwright/python:v1.66.1-noble` (matching `playwright==1.66.1` in `requirements.txt`), installs runtime dependencies only, runs as non-root `pwuser`, and exposes a `/health` `HEALTHCHECK`. Test packages live in `requirements-dev.txt`, keeping them out of the deployed image. Keep the Playwright base image tag and Python package version in sync.

The Compose stack has a one-shot `migrate` service that must finish before `api`, `scheduler`, `reconciliation-worker`, `outbox-worker`, and `intelligence-worker` start. PostgreSQL-backed jobs use leases and `SKIP LOCKED`, so Redis or a separate broker is not required. The default stack uses `DATABASE_URL` from `.env`; the local database and local Ollama are opt-in profiles:

```bash
# 1. Start the full daemon stack (uses DATABASE_URL from .env, plus host Ollama if enabled)
docker compose up -d --build

# 2. Check container status & API health
docker compose ps
curl http://localhost:8000/health/ready

# 3. Or run a single end-to-end batch pass (matches .github/workflows/pipeline.yml)
docker compose --profile once run --rm pipeline-once

# 4. Or run with local Docker Postgres (overrides DATABASE_URL from .env)
DOCKER_DATABASE_URL=postgresql://lh2:lh2@postgres:5432/lh2_intel docker compose --profile local-db up -d --build

# 5. Or add containerized Ollama, enable it for the app, then load its default model
LOCAL_LLM_ENABLED=true DOCKER_LOCAL_LLM_BASE_URL=http://ollama:11434/v1 docker compose --profile local-llm up -d --build
docker compose exec ollama ollama pull qwen2.5:3b
```

The Ollama model is stored in the `ollama_data` volume. The profile uses the configured `LOCAL_LLM_MODEL` (default `qwen2.5:3b`); pull that model once after first startup. Worker concurrency and database pool sizes are set per service in Compose, so tune them with the database connection limit and Playwright memory use in mind.

## Throughput Optimizations (Free-Tier Stack)
Implemented inside the existing FastAPI + Neon PostgreSQL (`SKIP LOCKED`) stack with **no paid Redis/Celery/Kafka dependency**:
- **Two-level shared Playwright pool ([app/enrich/browser.py](app/enrich/browser.py)):** Reuses one Chromium process with isolated `BrowserContext`s (`INTELLIGENCE_BROWSER_MAX_PAGES=3`), blocks non-text assets (`image`, `media`, `font`, `stylesheet`) via `page.route()`, runs lightweight homepage verification for every company, and performs conditional deep subpage crawling (`/products`, `/solutions`, `/enterprise`, `/about`) only when rendered text is thin (`< 200` chars).
- **Domain cache, per-domain limiter & adaptive concurrency ([app/enrich/collector_runtime.py](app/enrich/collector_runtime.py)):** TTL-bound canonical-URL source cache (never caches fit verdicts across companies), max `2` concurrent requests per host with `429` cooldowns, and AIMD concurrency scaling.
- **5-provider quota-aware LLM gateway & compact batching ([app/llm_gateway.py](app/llm_gateway.py), [app/judge.py](app/judge.py)):** Round-robins and fails over across up to **5 distinct free-tier providers** (1 key per provider: Gemini, Groq, Cerebras, OpenRouter, generic OpenAI-compatible fallback — never duplicate accounts for the same provider), enforces RPM/TPM/daily limits with circuit breakers, packs whole `verified` + `independent` evidence items inside token budgets (no mid-string JSON slicing), processes in **25-job checkpoint waves** (`INTELLIGENCE_WAVE_SIZE=25`), and evaluates up to `5` independent companies per LLM request.
- **Coalesced 4-tab Google Sheets sync ([app/integrations/google_sheets/writer.py](app/integrations/google_sheets/writer.py)):** Progressive chunk flushes parallelize `Results`, `Sheet1`, `Evidence`, and `Pipeline Runs` writes (`batchUpdate` + `append`) while caching verified tab headers and write credentials.
- **Optional local Ollama Tier-2 backup (`LOCAL_LLM_ENABLED=true`):** Falls back to local OpenAI-compatible inference (e.g., `qwen2.5:3b`) only if all cloud free-tier APIs are exhausted or cooling down.

**Measured local benchmark (collection only, excluding LLM latency):** 5 real companies (`Sarvam AI`, `Krutrim`, `Neysa`, `Uniphore`, `Yellow.ai`) across all 3 live signals (`httpx`, `rss`, `playwright`) completed in **`5.48s`** (`adaptive_limit` scaled `6 → 9`; `5/5` browser-verified).

## Tool Choices & What I Would Change Next

| Component | Tool Chosen | Why It Fits | What I Would Change Next |
|---|---|---|---|
| **API & Workers** | FastAPI + Python 3.12 | Async I/O, Pydantic schema validation, clean OpenAPI `/docs` out of the box | Split long-running Playwright workers from the 512 MB Render Free web dyno into an always-on worker queue when moving off free tier |
| **Database & Migrations** | Neon PostgreSQL + SQLAlchemy 2 + Alembic | Free-tier Postgres with transactional outbox, row-level locks (`SKIP LOCKED`), lease fencing, and strict audit history | Add partition/archiving policy for `staged_company_records` and `evidence_records` at high volume (10k+ companies) |
| **Browser Automation** | Playwright (headless Chromium) | One shared Chromium process, bounded page concurrency, and clean failure reporting | Track worker memory and adjust `INTELLIGENCE_BROWSER_MAX_PAGES` to the host limit |
| **HTTP & News Signals** | HTTPX + BeautifulSoup + Google News RSS | Bounded official-site and article retrieval with origin deduplication | Add provider-level collection latency and failure dashboards |
| **LLM Judge** | Gemini 3.1 Flash-Lite (`gemini-3.1-flash-lite`) + optional Groq / Cerebras / OpenRouter fallbacks | Structured JSON judging backed by strict `EV-ID` citation checks and quota-aware routing | Persist provider quota counters before horizontally scaling intelligence workers, since current quota state is per process |
| **Scheduling & CI** | GitHub Actions (`ci.yml`, `pipeline.yml`) + Render | Automated `pytest` + Postgres verification on every push, unattended cron pipeline runs, and real live URL hosting | Increase trigger frequency beyond 30 min via event-driven Cloud Run / webhook worker execution so new Sheet rows finish in under 1 minute |
