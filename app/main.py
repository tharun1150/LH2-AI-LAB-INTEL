from contextlib import asynccontextmanager
from typing import Any, AsyncIterator

from fastapi import FastAPI, HTTPException, Request, status
from fastapi.responses import HTMLResponse, JSONResponse
from sqlalchemy import text

from app.api.intelligence_routes import router as intelligence_router
from app.core.config import get_settings
from app.core.logging import configure_logging
from app.core.metrics import metrics
from app.database.session import dispose_engine, get_engine
from app.modules.ingestion.api.notification_webhook import router as ingestion_router


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    settings = get_settings()
    configure_logging(settings.log_level)
    try:
        yield
    finally:
        await dispose_engine()


app = FastAPI(title="LH2 AI Lab Intel", lifespan=lifespan)
app.include_router(ingestion_router)
app.include_router(intelligence_router)

_DASHBOARD_HTML = """<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>LH2 AI Lab Intel — Company Intelligence Agent</title>
  <style>
    body { font-family: system-ui, -apple-system, sans-serif; margin: 2rem auto; max-width: 1100px; padding: 0 1rem; color: #111827; background: #f9fafb; }
    header { display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center; gap: 1rem; margin-bottom: 1.5rem; }
    h1 { margin: 0; font-size: 1.5rem; }
    nav a { margin-right: 0.75rem; color: #2563eb; text-decoration: none; font-weight: 500; }
    .card { background: #fff; border: 1px solid #e5e7eb; border-radius: 8px; padding: 1rem 1.25rem; margin-bottom: 1rem; }
    .controls { display: flex; flex-wrap: wrap; gap: 0.5rem; align-items: center; }
    input, select, button { padding: 0.45rem 0.75rem; border-radius: 6px; border: 1px solid #d1d5db; font-size: 0.9rem; }
    button { background: #111827; color: #fff; border: none; cursor: pointer; }
    button:disabled { opacity: 0.6; cursor: not-allowed; }
    table { width: 100%; border-collapse: collapse; font-size: 0.9rem; }
    th, td { text-align: left; padding: 0.6rem 0.5rem; border-bottom: 1px solid #e5e7eb; vertical-align: top; }
    .badge { display: inline-block; padding: 0.15rem 0.5rem; border-radius: 999px; font-size: 0.78rem; font-weight: 600; background: #e5e7eb; }
    .fit { background: #dcfce7; color: #166534; }
    .partial_fit { background: #fef9c3; color: #854d0e; }
    .not_fit { background: #fee2e2; color: #991b1b; }
    .needs_review { background: #e0e7ff; color: #3730a3; }
    .muted { color: #6b7280; font-size: 0.85rem; }
  </style>
</head>
<body>
  <header>
    <div>
      <h1>LH2 AI Lab Intel</h1>
      <div class="muted">Automated Google Sheets &rarr; Multi-Signal Enrichment &rarr; Postgres &rarr; Gemini Verdict</div>
    </div>
    <nav>
      <a href="/docs">OpenAPI Docs</a>
      <a href="/health">Health</a>
      <a href="/health/ready">DB Readiness</a>
      <a href="/api/v1/verdicts">Verdicts JSON</a>
      <a href="/api/v1/companies">Companies JSON</a>
    </nav>
  </header>

  <section class="card">
    <div class="controls">
      <label for="fitFilter">Filter:</label>
      <select id="fitFilter">
        <option value="">All verdicts</option>
        <option value="fit">fit</option>
        <option value="partial_fit">partial_fit</option>
        <option value="not_fit">not_fit</option>
        <option value="needs_review">needs_review</option>
        <option value="insufficient_data">insufficient_data</option>
      </select>
      <button id="refreshBtn" type="button">Refresh Verdicts</button>
      <input id="adminKey" type="password" placeholder="X-Admin-API-Key (to run on demand)" />
      <button id="runBtn" type="button">Trigger Pipeline Run</button>
      <span id="statusMsg" class="muted"></span>
    </div>
  </section>

  <section class="card">
    <table>
      <thead>
        <tr>
          <th>ID / Company</th>
          <th>Fit</th>
          <th>Score / Conf</th>
          <th>Reasoning &amp; Follow-up</th>
          <th>Evidence</th>
        </tr>
      </thead>
      <tbody id="verdictsBody">
        <tr><td colspan="5" class="muted">Loading verdicts...</td></tr>
      </tbody>
    </table>
  </section>

  <script>
    function safeUrl(raw) {
      try {
        const u = new URL(raw);
        return (u.protocol === "http:" || u.protocol === "https:") ? u.href : null;
      } catch { return null; }
    }

    async function loadVerdicts() {
      const tbody = document.getElementById("verdictsBody");
      const fit = document.getElementById("fitFilter").value;
      const qs = fit ? ("?fit=" + encodeURIComponent(fit)) : "";
      tbody.textContent = "";
      try {
        const res = await fetch("/api/v1/verdicts" + qs);
        if (!res.ok) throw new Error("HTTP " + res.status);
        const data = await res.json();
        if (!data.items || !data.items.length) {
          const tr = document.createElement("tr");
          const td = document.createElement("td");
          td.colSpan = 5;
          td.className = "muted";
          td.textContent = "No persisted verdicts yet. Trigger the pipeline or check /api/v1/companies.";
          tr.appendChild(td);
          tbody.appendChild(tr);
          return;
        }
        for (const item of data.items) {
          const tr = document.createElement("tr");

          const tdComp = document.createElement("td");
          const strong = document.createElement("strong");
          strong.textContent = item.company_name + " (" + item.source_row_id + ")";
          tdComp.appendChild(strong);
          tdComp.appendChild(document.createElement("br"));
          const siteUrl = safeUrl(item.website);
          if (siteUrl) {
            const a = document.createElement("a");
            a.href = siteUrl;
            a.target = "_blank";
            a.rel = "noopener noreferrer";
            a.textContent = item.website;
            tdComp.appendChild(a);
          } else {
            tdComp.appendChild(document.createTextNode(item.website || ""));
          }
          tr.appendChild(tdComp);

          const tdFit = document.createElement("td");
          const badge = document.createElement("span");
          badge.className = "badge " + (item.fit || "");
          badge.textContent = item.fit;
          tdFit.appendChild(badge);
          tr.appendChild(tdFit);

          const tdScore = document.createElement("td");
          tdScore.textContent = item.fit_score + "/100 (" + item.confidence_score + ")";
          tr.appendChild(tdScore);

          const tdReason = document.createElement("td");
          const pReason = document.createElement("div");
          pReason.textContent = item.reasoning || "";
          tdReason.appendChild(pReason);
          if (item.follow_up_question) {
            const pQ = document.createElement("div");
            pQ.className = "muted";
            pQ.textContent = "Follow-up: " + item.follow_up_question;
            tdReason.appendChild(pQ);
          }
          tr.appendChild(tdReason);

          const tdEv = document.createElement("td");
          for (const url of (item.evidence_urls || [])) {
            const safe = safeUrl(url);
            if (!safe) continue;
            const a = document.createElement("a");
            a.href = safe;
            a.target = "_blank";
            a.rel = "noopener noreferrer";
            a.textContent = safe.slice(0, 42) + (safe.length > 42 ? "..." : "");
            tdEv.appendChild(a);
            tdEv.appendChild(document.createElement("br"));
          }
          tr.appendChild(tdEv);

          tbody.appendChild(tr);
        }
      } catch (err) {
        const tr = document.createElement("tr");
        const td = document.createElement("td");
        td.colSpan = 5;
        td.className = "muted";
        td.textContent = "Unable to load verdicts: " + err.message;
        tr.appendChild(td);
        tbody.appendChild(tr);
      }
    }

    async function triggerRun() {
      const btn = document.getElementById("runBtn");
      const msg = document.getElementById("statusMsg");
      const key = document.getElementById("adminKey").value.trim();
      btn.disabled = true;
      msg.textContent = "Running pipeline...";
      try {
        const res = await fetch("/api/v1/pipeline/run", {
          method: "POST",
          headers: { "Content-Type": "application/json", "X-Admin-API-Key": key },
          body: JSON.stringify({})
        });
        const data = await res.json();
        if (!res.ok) throw new Error(data.detail || ("HTTP " + res.status));
        msg.textContent = "Done: enqueued=" + data.sources_enqueued + ", outbox=" + data.outbox_dispatched + ", jobs=" + (data.intelligence_runs || []).length;
        await loadVerdicts();
      } catch (err) {
        msg.textContent = "Error: " + err.message;
      } finally {
        btn.disabled = false;
      }
    }

    document.getElementById("refreshBtn").addEventListener("click", loadVerdicts);
    document.getElementById("fitFilter").addEventListener("change", loadVerdicts);
    document.getElementById("runBtn").addEventListener("click", triggerRun);
    loadVerdicts();
  </script>
</body>
</html>"""


@app.get("/", response_model=None)
def root(request: Request) -> Any:
    """Serve an interactive UI to browsers or a JSON service index to API clients."""
    accept = request.headers.get("accept", "")
    if "text/html" in accept:
        return HTMLResponse(content=_DASHBOARD_HTML)
    return JSONResponse(
        content={
            "service": "LH2 AI Lab Intel",
            "status": "ok",
            "docs": "/docs",
            "endpoints": {
                "health": "/health",
                "ready": "/health/ready",
                "metrics": "/metrics",
                "companies": "/api/v1/companies",
                "verdicts": "/api/v1/verdicts",
                "run_pipeline": "/api/v1/pipeline/run",
            },
        }
    )


@app.get("/health")
def health() -> dict[str, str]:
    """Liveness check (must stay fast and independent of external services)."""
    return {"status": "ok"}


@app.get("/health/ready")
async def readiness() -> dict[str, str]:
    settings = get_settings()
    if not settings.database_url:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="DATABASE_URL is not configured",
        )
    try:
        engine = get_engine()
        async with engine.connect() as conn:
            await conn.execute(text("SELECT 1"))
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"Database unavailable: {exc.__class__.__name__}",
        ) from exc
    return {"status": "ready"}


@app.get("/metrics")
def get_metrics() -> dict[str, float | int]:
    return metrics.snapshot()
