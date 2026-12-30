# LH2 AI Lab Intel

Step 1 skeleton service with FastAPI (`GET /health`), Playwright-matched Dockerfile, and CI test workflow.

## Local Run

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
uvicorn app.main:app --reload
```

Check health:

```bash
curl http://127.0.0.1:8000/health
# {"status":"ok"}
```

## Tests

```bash
pytest -v
```

## Docker

`Dockerfile` uses `mcr.microsoft.com/playwright/python:v1.66.1-noble`, matching `playwright==1.66.1` in `requirements.txt`. Always update both together.

```bash
docker build -t lh2-ai-lab-intel .
docker run --rm -p 8000:8000 lh2-ai-lab-intel
curl http://127.0.0.1:8000/health
```

## Render Deployment & Step 1 Accounts

1. **GitHub:** Push `main` to `https://github.com/tharun1150/LH2-AI-LAB-INTEL`.
2. **Render Web Service:**
   - Connect the public `LH2-AI-LAB-INTEL` repo.
   - Environment / Language: **Docker** (uses `./Dockerfile`).
   - Health Check Path: `/health`.
   - Deploy and confirm `https://<your-service>.onrender.com/health` returns `{"status":"ok"}` (HTTP 200).
3. **Accounts to create:**
   - **Neon** (Postgres) — save `DATABASE_URL` in Render Environment Variables / local `.env`.
   - **Gemini** (Google AI Studio) — save `GEMINI_API_KEY`.
   - **Google Cloud** (enable Google Sheets API + create a service account) — store the JSON key contents in `GOOGLE_SERVICE_ACCOUNT_JSON` as a Render Environment Variable / local `.env` (never commit key files; `*.json` is gitignored).

## Step 1 Done When

- The public Render `/health` URL returns HTTP 200 with `{"status":"ok"}`.
