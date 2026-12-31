import React, { useCallback, useEffect, useState } from "react";
import ChangeBarChart from "./components/ChangeBarChart.jsx";
import EtaPieChart from "./components/EtaPieChart.jsx";

function safeUrl(raw) {
  if (!raw) return null;
  try {
    const candidate = /^https?:\/\//i.test(raw) ? raw : `https://${raw}`;
    const u = new URL(candidate);
    return u.protocol === "http:" || u.protocol === "https:" ? u.href : null;
  } catch {
    return null;
  }
}

export default function App() {
  const [live, setLive] = useState(null);
  const [fitFilter, setFitFilter] = useState("");
  const [searchText, setSearchText] = useState("");
  const [adminKey, setAdminKey] = useState("");
  const [autoRefresh, setAutoRefresh] = useState(true);
  const [loading, setLoading] = useState(true);
  const [runningPipeline, setRunningPipeline] = useState(false);
  const [banner, setBanner] = useState({ text: "", error: false });
  const [selectedCompany, setSelectedCompany] = useState(null);
  const [companyDetail, setCompanyDetail] = useState(null);

  const fetchLive = useCallback(async () => {
    const params = new URLSearchParams();
    if (fitFilter) params.set("fit", fitFilter);
    if (searchText.trim()) params.set("search", searchText.trim());
    params.set("limit", "500");

    try {
      const res = await fetch(`/api/v1/dashboard/live?${params.toString()}`);
      if (!res.ok) {
        const errBody = await res.json().catch(() => ({}));
        throw new Error(errBody.detail || `HTTP ${res.status}`);
      }
      const data = await res.json();
      setLive(data);
      setBanner((prev) => (prev.error ? { text: "", error: false } : prev));
    } catch (err) {
      setBanner({ text: `Unable to load live dashboard: ${err.message}`, error: true });
    } finally {
      setLoading(false);
    }
  }, [fitFilter, searchText]);

  useEffect(() => {
    fetchLive();
  }, [fetchLive]);

  useEffect(() => {
    if (!autoRefresh) return undefined;
    const timer = setInterval(() => {
      fetchLive();
    }, 5000);
    return () => clearInterval(timer);
  }, [autoRefresh, fetchLive]);

  async function triggerPipelineRun() {
    setRunningPipeline(true);
    setBanner({ text: "Triggering ingestion & company intelligence run...", error: false });
    try {
      const res = await fetch("/api/v1/pipeline/run", {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          "X-Admin-API-Key": adminKey.trim()
        },
        body: JSON.stringify({ max_jobs: 50, max_seconds: 600 })
      });
      const data = await res.json().catch(() => ({}));
      if (!res.ok) {
        throw new Error(data.detail || `HTTP ${res.status}`);
      }
      const msg = `Run finished: sources_enqueued=${data.sources_enqueued ?? 0}, outbox=${data.outbox_dispatched ?? 0}, processed=${(data.intelligence_runs || []).length}`;
      setBanner({ text: msg, error: false });
      await fetchLive();
    } catch (err) {
      setBanner({ text: `Pipeline trigger failed: ${err.message}`, error: true });
    } finally {
      setRunningPipeline(false);
    }
  }

  async function openCompanyDetail(row) {
    setSelectedCompany(row);
    setCompanyDetail(null);
    try {
      const res = await fetch(`/api/v1/companies/${encodeURIComponent(row.source_row_id)}`);
      if (res.ok) {
        const detail = await res.json();
        setCompanyDetail(detail);
      }
    } catch {
      // Keep summary view open even if detail fetch fails transiently
    }
  }

  const sheet = live?.sheet;
  const items = live?.items || [];

  return (
    <div className="app-shell">
      <header className="topbar">
        <div>
          <h1 className="brand-title">LH2 AI Lab Intel</h1>
          <div className="brand-sub">
            Live Google Sheet Sync &rarr; Multi-Signal Collection &rarr; Postgres &rarr; LLM Fit &amp; Side-by-Side Write-Back
          </div>
        </div>
        <div className="topbar-links">
          <button
            type="button"
            className="live-pill"
            onClick={() => setAutoRefresh((v) => !v)}
            title="Toggle 5-second live polling"
          >
            <span className={`live-dot ${autoRefresh ? "" : "paused"}`} />
            {autoRefresh ? "Live Sync: 5s" : "Auto-Refresh Paused"}
          </button>
          <a className="nav-pill" href="/docs" target="_blank" rel="noreferrer">OpenAPI Docs</a>
          <a className="nav-pill" href="/health" target="_blank" rel="noreferrer">Health</a>
          <a className="nav-pill" href="/health/ready" target="_blank" rel="noreferrer">DB Ready</a>
          <a className="nav-pill" href="/api/v1/dashboard/live" target="_blank" rel="noreferrer">Live JSON</a>
        </div>
      </header>

      <section className="sheet-banner">
        <div className="sheet-meta">
          {sheet?.sheet_url ? (
            <a className="sheet-btn" href={sheet.sheet_url} target="_blank" rel="noreferrer">
              Open Live Google Sheet ({sheet.worksheet_name || "Sheet1"})
            </a>
          ) : (
            <span className="tab-chip">Google Sheet Not Configured</span>
          )}
          <div>
            <div className="small-muted">
              Last Sync: <strong>{sheet?.last_synced_at || "Not synced yet"}</strong>
              {sheet?.last_sync_status ? ` · ${sheet.last_sync_status} (${sheet.last_sync_trigger || "run"})` : ""}
            </div>
            <div className="tab-chips" style={{ marginTop: "0.3rem" }}>
              <span className="tab-chip">Input: {sheet?.worksheet_name || "Sheet1"} ({sheet?.range || "A:E"})</span>
              <span className="tab-chip">Summary: {sheet?.results_worksheet || "Results"}</span>
              <span className="tab-chip">Signals: {sheet?.evidence_worksheet || "Evidence"}</span>
              <span className="tab-chip">Runs: {sheet?.runs_worksheet || "Pipeline Runs"}</span>
            </div>
          </div>
        </div>

        <div className="controls-bar">
          <input
            className="input-control"
            type="text"
            placeholder="Search ID, company, site..."
            value={searchText}
            onChange={(e) => setSearchText(e.target.value)}
          />
          <select
            className="select-control"
            value={fitFilter}
            onChange={(e) => setFitFilter(e.target.value)}
          >
            <option value="">All verdicts</option>
            <option value="fit">fit</option>
            <option value="partial_fit">partial_fit</option>
            <option value="not_fit">not_fit</option>
            <option value="needs_review">needs_review</option>
            <option value="insufficient_data">insufficient_data</option>
          </select>
          <button type="button" className="btn" onClick={fetchLive}>
            Refresh
          </button>
          <input
            className="input-control"
            type="password"
            placeholder="X-Admin-API-Key"
            value={adminKey}
            onChange={(e) => setAdminKey(e.target.value)}
            style={{ width: "160px" }}
          />
          <button
            type="button"
            className="btn btn-primary"
            disabled={runningPipeline}
            onClick={triggerPipelineRun}
          >
            {runningPipeline ? "Running..." : "Trigger Pipeline Run"}
          </button>
        </div>
      </section>

      {banner.text ? (
        <div className={`status-banner ${banner.error ? "error" : ""}`}>
          {banner.text}
        </div>
      ) : null}

      <section className="charts-grid">
        <ChangeBarChart stats={live?.ingestion_stats} />
        <EtaPieChart
          progress={live?.progress}
          fitBreakdown={live?.fit_breakdown}
          latestBatch={live?.latest_batch}
        />
      </section>

      <section className="split-table-card">
        <div className="split-header">
          <div>
            <h2 className="card-title">Google Sheet Input &amp; Same Output Beside It</h2>
            <p className="card-sub">
              Showing {items.length} of {live?.count ?? 0} companies (click any row to inspect HTTPX, RSS &amp; Playwright signals).
            </p>
          </div>
          <div className="legend-group">
            <span className="legend-box sheet-side">Google Sheet Input (A:E)</span>
            <span className="legend-box output-side">Same Sheet Output Written Back (F:X + Results)</span>
          </div>
        </div>

        <div className="table-scroll">
          <table className="side-table">
            <thead>
              <tr className="group-row">
                <th colSpan="5" className="th-sheet">Google Sheet Input (Columns A–E)</th>
                <th colSpan="11" className="th-output th-divider">Evaluated Intelligence Output (Written Back to Columns F+ &amp; Results)</th>
              </tr>
              <tr>
                <th className="th-sheet">#</th>
                <th className="th-sheet">Company ID</th>
                <th className="th-sheet">Company</th>
                <th className="th-sheet">Website</th>
                <th className="th-sheet">Notes</th>

                <th className="th-output th-divider">Fit Verdict</th>
                <th className="th-output">Score / Conf</th>
                <th className="th-output">Browser</th>
                <th className="th-output">Evidence</th>
                <th className="th-output">Processing</th>
                <th className="th-output">Matching Criteria</th>
                <th className="th-output">Missing Criteria</th>
                <th className="th-output">Reasoning &amp; Follow-up</th>
                <th className="th-output">Evidence URLs</th>
                <th className="th-output">Model / Time (IST)</th>
                <th className="th-output">Sheet Sync</th>
              </tr>
            </thead>
            <tbody>
              {loading && !live ? (
                <tr>
                  <td colSpan="16" className="small-muted" style={{ padding: "1.25rem" }}>
                    Loading live Google Sheet telemetry...
                  </td>
                </tr>
              ) : items.length === 0 ? (
                <tr>
                  <td colSpan="16" className="small-muted" style={{ padding: "1.25rem" }}>
                    No companies match this filter yet. Update your Google Sheet or trigger the pipeline.
                  </td>
                </tr>
              ) : (
                items.map((row) => {
                  const siteHref = safeUrl(row.website);
                  return (
                    <tr key={row.source_row_id} onClick={() => openCompanyDetail(row)}>
                      <td className="td-sheet">{row.row_order}</td>
                      <td className="td-sheet"><strong>{row.source_row_id}</strong></td>
                      <td className="td-sheet col-narrow">
                        <strong>{row.company_name}</strong>
                      </td>
                      <td className="td-sheet col-narrow" onClick={(e) => e.stopPropagation()}>
                        {siteHref ? (
                          <a className="cell-link" href={siteHref} target="_blank" rel="noreferrer">
                            {row.website}
                          </a>
                        ) : (
                          row.website || "—"
                        )}
                      </td>
                      <td className="td-sheet col-narrow small-muted">
                        {row.notes || row.description || "—"}
                      </td>

                      <td className="td-output th-divider">
                        <span className={`badge ${row.fit || "pending"}`}>
                          {row.fit || "pending"}
                        </span>
                      </td>
                      <td className="td-output" style={{ whiteSpace: "nowrap" }}>
                        {row.fit_score != null ? (
                          <>
                            <strong>{row.fit_score}/100</strong>
                            <div className="small-muted">conf {row.confidence_score}</div>
                          </>
                        ) : (
                          "—"
                        )}
                      </td>
                      <td className="td-output">
                        <span className={`badge ${row.browser_verification}`}>
                          {row.browser_verification}
                        </span>
                      </td>
                      <td className="td-output">
                        <span className={`badge ${row.evidence_status}`}>
                          {row.evidence_status}
                        </span>
                      </td>
                      <td className="td-output">
                        <span className={`badge ${row.processing_status}`}>
                          {row.processing_status}
                        </span>
                      </td>
                      <td className="td-output col-med">
                        {(row.matching_criteria || []).length ? row.matching_criteria.join("; ") : "—"}
                      </td>
                      <td className="td-output col-med">
                        {(row.missing_criteria || []).length ? row.missing_criteria.join("; ") : "—"}
                      </td>
                      <td className="td-output col-wide">
                        <div>{row.reasoning || "Waiting in queue..."}</div>
                        {row.follow_up_question ? (
                          <div className="small-muted" style={{ marginTop: "0.25rem" }}>
                            Follow-up: {row.follow_up_question}
                          </div>
                        ) : null}
                      </td>
                      <td className="td-output col-med" onClick={(e) => e.stopPropagation()}>
                        {(row.evidence_urls || []).slice(0, 3).map((u) => {
                          const href = safeUrl(u);
                          if (!href) return null;
                          return (
                            <div key={u}>
                              <a className="cell-link" href={href} target="_blank" rel="noreferrer">
                                {u.replace(/^https?:\/\//, "").slice(0, 36)}
                                {u.length > 44 ? "..." : ""}
                              </a>
                            </div>
                          );
                        })}
                      </td>
                      <td className="td-output col-narrow">
                        <div>{row.llm_model || "—"}</div>
                        <div className="small-muted">{row.evaluated_at || row.last_processed_at || "—"}</div>
                      </td>
                      <td className="td-output">
                        <span className={`badge ${row.sheet_sync_status}`}>
                          {row.sheet_sync_status}
                        </span>
                      </td>
                    </tr>
                  );
                })
              )}
            </tbody>
          </table>
        </div>
      </section>

      {selectedCompany ? (
        <div className="modal-backdrop" onClick={() => setSelectedCompany(null)}>
          <aside className="drawer" onClick={(e) => e.stopPropagation()}>
            <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", marginBottom: "1rem" }}>
              <div>
                <h2 className="card-title" style={{ margin: 0 }}>
                  {selectedCompany.company_name} ({selectedCompany.source_row_id})
                </h2>
                <div className="small-muted">{selectedCompany.website}</div>
              </div>
              <button type="button" className="btn" onClick={() => setSelectedCompany(null)}>Close</button>
            </div>

            <div className="drawer-section">
              <strong>Verdict &amp; Scores:</strong>{" "}
              <span className={`badge ${selectedCompany.fit || "pending"}`}>
                {selectedCompany.fit || "pending"}
              </span>{" "}
              {selectedCompany.fit_score != null ? `(${selectedCompany.fit_score}/100 · conf ${selectedCompany.confidence_score})` : ""}
              <p style={{ margin: "0.5rem 0 0" }}>{selectedCompany.reasoning || "Not evaluated yet."}</p>
              {selectedCompany.follow_up_question ? (
                <p className="small-muted" style={{ margin: "0.4rem 0 0" }}>
                  Follow-up: {selectedCompany.follow_up_question}
                </p>
              ) : null}
            </div>

            <div className="drawer-section">
              <strong>Collected Signals (HTTPX / RSS / Playwright)</strong>
              {!companyDetail ? (
                <div className="small-muted" style={{ marginTop: "0.5rem" }}>Loading signal details...</div>
              ) : (companyDetail.signal_tasks || []).length === 0 ? (
                <div className="small-muted" style={{ marginTop: "0.5rem" }}>No signal tasks recorded yet.</div>
              ) : (
                <ul style={{ paddingLeft: "1.1rem", margin: "0.5rem 0 0" }}>
                  {companyDetail.signal_tasks.map((st) => (
                    <li key={st.signal_key} style={{ marginBottom: "0.35rem" }}>
                      <strong>{st.signal_key}</strong> ({st.collection_method}) &rarr;{" "}
                      <span className={`badge ${st.status}`}>{st.status}</span> · items: {st.items_collected}
                      {st.error_message ? <div className="small-muted">Error: {st.error_message}</div> : null}
                    </li>
                  ))}
                </ul>
              )}
            </div>

            <div className="drawer-section">
              <strong>Evidence Claims ({companyDetail?.evidence?.length ?? 0})</strong>
              {companyDetail?.evidence?.map((ev) => (
                <div key={ev.id} style={{ borderTop: "1px solid #e2e8f0", paddingTop: "0.5rem", marginTop: "0.5rem" }}>
                  <div>
                    <span className={`badge ${ev.collection_method}`}>{ev.collection_method}</span>{" "}
                    <span className="small-muted">{ev.source_domain || ev.publisher_name}</span>
                  </div>
                  <div style={{ marginTop: "0.25rem" }}>{ev.normalized_claim}</div>
                  {safeUrl(ev.source_url) ? (
                    <a className="cell-link small-muted" href={safeUrl(ev.source_url)} target="_blank" rel="noreferrer">
                      {ev.source_url}
                    </a>
                  ) : null}
                </div>
              ))}
            </div>
          </aside>
        </div>
      ) : null}
    </div>
  );
}
