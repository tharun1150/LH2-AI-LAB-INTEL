import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import ChangeBarChart from "./components/ChangeBarChart.jsx";
import ConnectSheetModal from "./components/ConnectSheetModal.jsx";
import EtaPieChart from "./components/EtaPieChart.jsx";
import Last30MinPieChart from "./components/Last30MinPieChart.jsx";
import SheetSyncBanner from "./components/SheetSyncBanner.jsx";
import {
  copyTextToClipboard,
  formatCompanyReport,
  formatRowsAsTsv
} from "./utils/clipboard.js";

const ADMIN_KEY_STORAGE = "lh2_admin_api_key";

const FIT_OPTIONS = [
  { key: "", label: "All" },
  { key: "fit", label: "fit" },
  { key: "partial_fit", label: "partial_fit" },
  { key: "not_fit", label: "not_fit" },
  { key: "needs_review", label: "needs_review" },
  { key: "insufficient_data", label: "insufficient_data" },
  { key: "pending", label: "pending" }
];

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

function readStoredAdminKey() {
  try {
    return (
      window.localStorage.getItem(ADMIN_KEY_STORAGE) ||
      window.sessionStorage.getItem(ADMIN_KEY_STORAGE) ||
      ""
    );
  } catch {
    return "";
  }
}

export default function App() {
  const [adminKey, setAdminKey] = useState(readStoredAdminKey);
  const [authRequired, setAuthRequired] = useState(false);
  const [showKeyPrompt, setShowKeyPrompt] = useState(false);
  const [keyDraft, setKeyDraft] = useState(adminKey);

  const [live, setLive] = useState(null);
  const [sheetStatus, setSheetStatus] = useState(null);
  const [checkingSheet, setCheckingSheet] = useState(false);
  const [fitFilter, setFitFilter] = useState("");
  const [searchText, setSearchText] = useState("");
  const [autoRefresh, setAutoRefresh] = useState(true);
  const [tickCountdown, setTickCountdown] = useState(30);
  const [tickHistory, setTickHistory] = useState([]);
  const [loading, setLoading] = useState(true);
  const [runningPipeline, setRunningPipeline] = useState(false);
  const [banner, setBanner] = useState({ text: "", error: false });
  const [copiedTag, setCopiedTag] = useState("");
  const [selectedCompany, setSelectedCompany] = useState(null);
  const [companyDetail, setCompanyDetail] = useState(null);
  const [showConnectModal, setShowConnectModal] = useState(false);
  const [sourcesList, setSourcesList] = useState([]);
  const [serviceAccountEmail, setServiceAccountEmail] = useState(null);
  const adminKeyInputRef = useRef(null);
  const pendingActionRef = useRef(null);
  const copyTimerRef = useRef(null);

  const triggerCopy = useCallback(async (tag, text, label = "copied") => {
    const ok = await copyTextToClipboard(text);
    if (!ok) {
      setBanner({ text: `Could not copy ${label} automatically; select the text and press Ctrl/Cmd+C.`, error: true });
      return;
    }
    setCopiedTag(tag);
    if (copyTimerRef.current) clearTimeout(copyTimerRef.current);
    copyTimerRef.current = setTimeout(() => setCopiedTag(""), 2000);
  }, []);

  const clearStoredAdminKey = useCallback((reasonText = "") => {
    try {
      window.localStorage.removeItem(ADMIN_KEY_STORAGE);
      window.sessionStorage.removeItem(ADMIN_KEY_STORAGE);
    } catch {
      // Ignore private-browsing storage restrictions
    }
    setAdminKey("");
    setShowKeyPrompt(true);
    if (reasonText) {
      setBanner({ text: reasonText, error: true });
    }
  }, []);

  const authHeaders = useCallback((overrideKey = null) => {
    const candidate = (overrideKey ?? adminKey).trim();
    return candidate ? { "X-Admin-API-Key": candidate } : {};
  }, [adminKey]);

  const fetchLive = useCallback(
    async ({ recordTick = false } = {}) => {
      const params = new URLSearchParams();
      if (fitFilter) params.set("fit", fitFilter);
      if (searchText.trim()) params.set("search", searchText.trim());
      params.set("limit", "1000");

      try {
        const res = await fetch(`/api/v1/dashboard/live?${params.toString()}`, {
          headers: authHeaders()
        });
        if (res.status === 401 || res.status === 403) {
          setAuthRequired(true);
          setShowKeyPrompt(true);
          if (adminKey.trim()) {
            clearStoredAdminKey(
              "Invalid ADMIN_API_KEY. Paste the ADMIN_API_KEY value from your .env or Render env vars to unlock."
            );
          }
          return;
        }
        if (!res.ok) {
          const errBody = await res.json().catch(() => ({}));
          throw new Error(errBody.detail || `HTTP ${res.status}`);
        }
        const data = await res.json();
        setAuthRequired(false);
        setLive(data);
        setBanner((prev) => (prev.error ? { text: "", error: false } : prev));

        if (recordTick && data.window_30s) {
          const w = data.window_30s;
          if (w.done > 0 || w.new > 0 || w.changed > 0 || w.unchanged > 0) {
            const stamp = new Date().toLocaleTimeString([], {
              hour: "2-digit",
              minute: "2-digit",
              second: "2-digit"
            });
            setTickHistory((prev) => [
              {
                id: `${Date.now()}-${Math.random()}`,
                time: stamp,
                done: w.done,
                newCount: w.new,
                unchanged: w.unchanged
              },
              ...prev.slice(0, 4)
            ]);
          }
        }
      } catch (err) {
        setBanner({ text: `Unable to load live dashboard: ${err.message}`, error: true });
      } finally {
        setLoading(false);
      }
    },
    [adminKey, authHeaders, clearStoredAdminKey, fitFilter, searchText]
  );

  const fetchSheetStatus = useCallback(async (force = false) => {
    if (authRequired && !adminKey.trim()) return;
    setCheckingSheet(true);
    try {
      const qs = force ? "?force=true" : "";
      const res = await fetch(`/api/v1/dashboard/sheet-status${qs}`, {
        headers: authHeaders()
      });
      if (res.status === 401 || res.status === 403) {
        setAuthRequired(true);
        if (adminKey.trim()) {
          clearStoredAdminKey(
            "Invalid ADMIN_API_KEY. Paste the ADMIN_API_KEY value from your .env or Render env vars to unlock."
          );
        }
        return;
      }
      if (!res.ok) return;
      const data = await res.json();
      setSheetStatus(data);
    } catch {
      // Non-fatal probe error handled cleanly without hiding dashboard data
    } finally {
      setCheckingSheet(false);
    }
  }, [adminKey, authHeaders, authRequired, clearStoredAdminKey]);

  useEffect(() => {
    fetchLive({ recordTick: true });
    fetchSheetStatus(false);
  }, [fetchLive, fetchSheetStatus]);

  // 30-second countdown tick + faster 5s background refresh while queue is actively running
  const isQueueActive = Boolean(
    live?.active_run?.reconcile_active ||
      (live?.active_run?.running_jobs ?? 0) > 0 ||
      (live?.active_run?.pending_jobs ?? 0) > 0
  );

  useEffect(() => {
    if (!autoRefresh || (authRequired && !adminKey.trim())) return undefined;
    const secondTimer = setInterval(() => {
      setTickCountdown((prev) => {
        if (prev <= 1) {
          fetchLive({ recordTick: true });
          fetchSheetStatus(false);
          return 30;
        }
        return prev - 1;
      });
    }, 1000);
    return () => clearInterval(secondTimer);
  }, [adminKey, authRequired, autoRefresh, fetchLive, fetchSheetStatus]);

  useEffect(() => {
    if (!autoRefresh || !isQueueActive || (authRequired && !adminKey.trim())) return undefined;
    const fastTimer = setInterval(() => {
      fetchLive({ recordTick: false });
    }, 5000);
    return () => clearInterval(fastTimer);
  }, [adminKey, authRequired, autoRefresh, isQueueActive, fetchLive]);

  async function submitPipelineQueue(keyToUse) {
    setRunningPipeline(true);
    setBanner({ text: "Queueing Google Sheet sync & pipeline workers...", error: false });
    try {
      const res = await fetch("/api/v1/pipeline/run", {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          "X-Admin-API-Key": keyToUse
        },
        body: JSON.stringify({ enqueue_sources: true })
      });
      const data = await res.json().catch(() => ({}));
      if (res.status === 401 || res.status === 403) {
        clearStoredAdminKey(
          "Invalid ADMIN_API_KEY. Paste the ADMIN_API_KEY value from your .env or Render env vars to unlock."
        );
        return;
      }
      if (!res.ok) {
        throw new Error(data.detail || `HTTP ${res.status}`);
      }
      setShowKeyPrompt(false);
      const msg = `Queued ${data.sources_enqueued ?? 0} Sheet source(s) cleanly. Dashboard updates live every 5s while running and every 30s at idle.`;
      setBanner({ text: msg, error: false });
      await Promise.all([fetchLive({ recordTick: false }), fetchSheetStatus(false)]);
    } catch (err) {
      setBanner({ text: `Queue failed: ${err.message}`, error: true });
    } finally {
      setRunningPipeline(false);
    }
  }

  function promptForAdminAction(action, hintText) {
    pendingActionRef.current = action;
    setShowKeyPrompt(true);
    setBanner({ text: hintText, error: false });
    setTimeout(() => adminKeyInputRef.current?.focus(), 50);
  }

  function handleRunClick() {
    const key = adminKey.trim();
    if (!key) {
      promptForAdminAction(
        "run",
        "Public dashboard view is read-only. Enter ADMIN_API_KEY to queue sync runs."
      );
      return;
    }
    submitPipelineQueue(key);
  }

  const fetchSources = useCallback(async (overrideKey = null) => {
    const headers = authHeaders(overrideKey);
    if (!headers["X-Admin-API-Key"]) return;
    try {
      const res = await fetch("/api/v1/sources", { headers });
      if (res.status === 401 || res.status === 403) {
        clearStoredAdminKey(
          "Invalid ADMIN_API_KEY. Paste the ADMIN_API_KEY value from your .env or Render env vars to unlock."
        );
        return;
      }
      if (!res.ok) return;
      const data = await res.json();
      setSourcesList(data.items || []);
      if (data.service_account_email) {
        setServiceAccountEmail(data.service_account_email);
      }
    } catch {
      // Non-fatal source list refresh error
    }
  }, [authHeaders, clearStoredAdminKey]);

  const handleOpenConnectModal = useCallback(() => {
    if (!adminKey.trim()) {
      promptForAdminAction(
        "connect",
        "Public dashboard view is read-only. Enter ADMIN_API_KEY to connect or switch Google Sheets."
      );
      return;
    }
    setShowConnectModal(true);
    fetchSources();
  }, [adminKey, fetchSources]);

  function handleSaveKey(e) {
    e.preventDefault();
    const trimmed = keyDraft.trim();
    if (!trimmed) {
      adminKeyInputRef.current?.focus();
      return;
    }
    try {
      window.localStorage.setItem(ADMIN_KEY_STORAGE, trimmed);
      window.sessionStorage.removeItem(ADMIN_KEY_STORAGE);
    } catch {
      // Ignore private-browsing storage restrictions
    }
    setAdminKey(trimmed);
    setShowKeyPrompt(false);
    setBanner((prev) => (prev.error ? { text: "", error: false } : prev));

    const pending = pendingActionRef.current;
    pendingActionRef.current = null;
    if (pending === "run") {
      submitPipelineQueue(trimmed);
    } else if (pending === "connect") {
      setShowConnectModal(true);
      fetchSources(trimmed);
    }
  }

  async function handleOpenJson() {
    if (authRequired && !adminKey.trim()) {
      promptForAdminAction("json", "Enter ADMIN_API_KEY to view live JSON.");
      return;
    }
    try {
      const res = await fetch("/api/v1/dashboard/live?limit=1000", {
        headers: authHeaders()
      });
      if (res.status === 401 || res.status === 403) {
        clearStoredAdminKey(
          "Invalid ADMIN_API_KEY. Paste the ADMIN_API_KEY value from your .env or Render env vars to unlock."
        );
        return;
      }
      if (!res.ok) {
        throw new Error(`HTTP ${res.status}`);
      }
      const data = await res.json();
      const blob = new Blob([JSON.stringify(data, null, 2)], { type: "application/json" });
      const blobUrl = URL.createObjectURL(blob);
      window.open(blobUrl, "_blank", "noopener,noreferrer");
      setTimeout(() => URL.revokeObjectURL(blobUrl), 60000);
    } catch (err) {
      setBanner({ text: `Unable to open JSON snapshot: ${err.message}`, error: true });
    }
  }

  async function openCompanyDetail(row) {
    setSelectedCompany(row);
    setCompanyDetail(null);
    if (!row.source_record_id || (authRequired && !adminKey.trim())) return;
    try {
      const res = await fetch(`/api/v1/companies/${encodeURIComponent(row.source_record_id)}`, {
        headers: authHeaders()
      });
      if (res.status === 401 || res.status === 403) {
        setAuthRequired(true);
        if (adminKey.trim()) {
          clearStoredAdminKey(
            "Invalid ADMIN_API_KEY. Paste the ADMIN_API_KEY value from your .env or Render env vars to unlock."
          );
        }
        return;
      }
      if (res.ok) {
        const detail = await res.json();
        setCompanyDetail(detail);
      }
    } catch {
      // Keep summary open even if detail fetch fails transiently
    }
  }

  const handleSheetConnected = useCallback(
    async (result) => {
      setShowConnectModal(false);
      setSelectedCompany(null);
      setFitFilter("");
      setSearchText("");
      if (result.probe) {
        setSheetStatus(result.probe);
      }
      setBanner({
        text: result.message || "Google Sheet connected and activated cleanly.",
        error: false
      });
      await Promise.all([
        fetchLive({ recordTick: false }),
        fetchSheetStatus(true),
        fetchSources()
      ]);
    },
    [fetchLive, fetchSheetStatus, fetchSources]
  );

  const sheet = live?.sheet;
  const items = live?.items || [];
  const fitCounts = live?.fit_breakdown || {};

  // Synchronous client filter guarantees clicking `fit` shows ONLY `fit` rows with 0ms lag
  const visibleItems = useMemo(() => {
    const q = searchText.trim().toLowerCase();
    return items.filter((row) => {
      const rowFit = row.fit || "pending";
      if (fitFilter && rowFit !== fitFilter) return false;
      if (q) {
        const hay = `${row.source_row_id} ${row.company_name} ${row.website}`.toLowerCase();
        if (!hay.includes(q)) return false;
      }
      return true;
    });
  }, [items, fitFilter, searchText]);

  return (
    <div className="app-shell">
      <header className="topbar">
        <div className="brand-row">
          <div className="brand-mark" aria-hidden="true">LH2</div>
          <div>
            <h1 className="brand-title">LH2 AI Lab Intel</h1>
            <div className="brand-sub">
              Google Sheets Sync &rarr; Multi-Signal Collection &rarr; Postgres &rarr; LLM Fit &amp; Side-by-Side Output
            </div>
          </div>
        </div>
        <div className="topbar-links">
          <button
            type="button"
            className="live-pill"
            onClick={() => setAutoRefresh((v) => !v)}
            title="Toggle 30-second live window polling"
          >
            <span className={`live-dot ${autoRefresh ? "" : "paused"}`} />
            {autoRefresh
              ? isQueueActive
                ? `Active · 30s tick in ${tickCountdown}s`
                : `30s Tick: ${tickCountdown}s`
              : "Auto-Refresh Paused"}
          </button>
          <a className="nav-pill" href="/docs" target="_blank" rel="noreferrer">OpenAPI</a>
          <a className="nav-pill" href="/health" target="_blank" rel="noreferrer">Health</a>
          <button type="button" className="nav-pill" onClick={handleOpenJson}>JSON</button>
          <button
            type="button"
            className="btn-ghost-sm"
            onClick={() => setShowKeyPrompt((v) => !v)}
            title="Set or update ADMIN_API_KEY for queueing runs and switching sheets"
          >
            {adminKey ? "Admin Ready" : live?.public_read ? "Public View · Unlock" : "Admin Key"}
          </button>
        </div>
      </header>

      {showKeyPrompt ? (
        <section className="card key-popover">
          <form className="controls-bar" onSubmit={handleSaveKey}>
            <span className="small-muted" style={{ fontWeight: 600 }}>
              {live?.public_read
                ? "Public view is unlocked. Enter ADMIN_API_KEY only for sync actions or switching sheets (remembered in this browser):"
                : "Enter ADMIN_API_KEY from your .env or Render environment variables (remembered in this browser):"}
            </span>
            <input
              ref={adminKeyInputRef}
              className="input-control"
              type="password"
              autoComplete="current-password"
              placeholder="Paste ADMIN_API_KEY..."
              value={keyDraft}
              onChange={(e) => setKeyDraft(e.target.value)}
              style={{ minWidth: "240px" }}
            />
            <button type="submit" className="btn btn-start-mint">
              {adminKey ? "Update Key" : "Save Admin Key"}
            </button>
            {adminKey ? (
              <button
                type="button"
                className="btn"
                onClick={() => {
                  setKeyDraft("");
                  clearStoredAdminKey("");
                }}
              >
                Clear Key
              </button>
            ) : null}
            <button
              type="button"
              className="btn"
              onClick={() => {
                pendingActionRef.current = null;
                setShowKeyPrompt(false);
              }}
            >
              Hide
            </button>
          </form>
        </section>
      ) : null}

      <section className="sheet-banner">
        <div className="sheet-meta">
          {sheet?.sheet_url ? (
            <>
              <a className="sheet-btn" href={sheet.sheet_url} target="_blank" rel="noreferrer">
                Open Live Google Sheet ({sheet.worksheet_name || "Sheet1"})
              </a>
              <button
                type="button"
                className="btn btn-copy"
                onClick={() => triggerCopy("sheet-url", sheet.sheet_url, "Google Sheet link")}
              >
                {copiedTag === "sheet-url" ? "Copied Link ✓" : "Copy Sheet Link"}
              </button>
            </>
          ) : (
            <span className="tab-chip">Google Sheet Not Configured</span>
          )}
          <button
            type="button"
            className="btn btn-start-mint"
            onClick={handleOpenConnectModal}
          >
            + Connect / Switch Sheet
          </button>
          <div>
            <div className="small-muted">
              Last Sync: <strong>{sheet?.last_synced_at || "Not synced yet"}</strong>
              {sheet?.last_sync_status ? ` · ${sheet.last_sync_status}` : ""}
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
          <button
            type="button"
            className="btn"
            onClick={() => {
              setTickCountdown(30);
              fetchLive({ recordTick: true });
              fetchSheetStatus(true);
            }}
          >
            Refresh Now
          </button>
          <button
            type="button"
            className="btn btn-primary"
            disabled={runningPipeline}
            onClick={handleRunClick}
          >
            {runningPipeline ? "Queueing..." : "Queue Sync & Run"}
          </button>
        </div>
      </section>

      {banner.text ? (
        <div className={`status-banner ${banner.error ? "error" : ""}`}>
          {banner.text}
        </div>
      ) : null}

      <SheetSyncBanner
        sheetStatus={
          sheetStatus
            ? { ...sheetStatus, active_run: live?.active_run || sheetStatus.active_run }
            : null
        }
        checkingSheet={checkingSheet}
        startingRun={runningPipeline}
        onCheckNow={() => fetchSheetStatus(true)}
        onStartDetected={handleRunClick}
      />

      <section className="charts-grid-3">
        <ChangeBarChart
          stats={live?.ingestion_stats}
          window30s={live?.window_30s}
          tickHistory={tickHistory}
        />
        <EtaPieChart
          progress={live?.progress}
          fitBreakdown={live?.fit_breakdown}
          latestBatch={live?.latest_batch}
        />
        <Last30MinPieChart window30m={live?.window_30m} />
      </section>

      <section className="split-table-card">
        <div className="split-header">
          <div>
            <h2 className="card-title">Google Sheet Input &amp; Same Output Beside It</h2>
            <p className="card-sub">
              Showing <strong>{visibleItems.length}</strong>{" "}
              {fitFilter ? `"${fitFilter}"` : ""} of <strong>{live?.progress?.total_companies ?? visibleItems.length}</strong> companies — click any row for full evidence &amp; reasoning.
            </p>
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
              aria-label="Filter by Fit Verdict"
              value={fitFilter}
              onChange={(e) => setFitFilter(e.target.value)}
            >
              {FIT_OPTIONS.map((opt) => (
                <option key={opt.key || "all"} value={opt.key}>
                  {opt.key ? `${opt.label} (${fitCounts[opt.key] ?? 0})` : `All verdicts (${live?.progress?.total_companies ?? 0})`}
                </option>
              ))}
            </select>
            <button
              type="button"
              className="btn btn-copy"
              disabled={visibleItems.length === 0}
              onClick={() =>
                triggerCopy("table-tsv", formatRowsAsTsv(visibleItems), "visible table rows")
              }
              title="Copy visible rows as tab-separated values for Excel or Google Sheets"
            >
              {copiedTag === "table-tsv" ? "Copied Table ✓" : `Copy Table (${visibleItems.length})`}
            </button>
            <button
              type="button"
              className="btn btn-copy"
              disabled={visibleItems.length === 0}
              onClick={() =>
                triggerCopy("table-json", JSON.stringify(visibleItems, null, 2), "visible JSON")
              }
              title="Copy visible company verdicts as JSON"
            >
              {copiedTag === "table-json" ? "Copied JSON ✓" : "Copy JSON"}
            </button>
          </div>
        </div>

        <div className="filter-pill-row">
          {FIT_OPTIONS.map((opt) => {
            const active = fitFilter === opt.key;
            const countVal = opt.key ? fitCounts[opt.key] ?? 0 : live?.progress?.total_companies ?? 0;
            return (
              <button
                key={opt.key || "all"}
                type="button"
                className={`filter-pill ${opt.key || "all"} ${active ? "active" : ""}`}
                onClick={() => setFitFilter(opt.key)}
              >
                {opt.label} ({countVal})
              </button>
            );
          })}
        </div>

        <div className="table-scroll">
          <table className="side-table">
            <thead>
              <tr>
                <th className="th-sheet" style={{ width: "44px" }}>#</th>
                <th className="th-sheet" style={{ minWidth: "92px" }}>Sheet ID</th>
                <th className="th-sheet" style={{ minWidth: "150px" }}>Company (Input)</th>
                <th className="th-sheet" style={{ minWidth: "160px" }}>Website (Input)</th>

                <th className="th-output th-divider" style={{ minWidth: "110px" }}>Fit Verdict</th>
                <th className="th-output" style={{ minWidth: "90px" }}>Score / Conf</th>
                <th className="th-output" style={{ minWidth: "96px" }}>Browser</th>
                <th className="th-output" style={{ minWidth: "92px" }}>Evidence</th>
                <th className="th-output" style={{ minWidth: "96px" }}>Status</th>
                <th className="th-output" style={{ minWidth: "260px" }}>Reasoning Summary</th>
                <th className="th-output" style={{ minWidth: "155px" }}>Model / Evaluated</th>
                <th className="th-output" style={{ minWidth: "90px" }}>Sheet Sync</th>
              </tr>
            </thead>
            <tbody>
              {loading && !live ? (
                <tr>
                  <td colSpan="12" className="small-muted" style={{ padding: "1.5rem" }}>
                    Loading live Google Sheet telemetry...
                  </td>
                </tr>
              ) : authRequired && !adminKey.trim() ? (
                <tr>
                  <td colSpan="12" className="small-muted" style={{ padding: "1.5rem" }}>
                    Dashboard is locked on this server (<code>DASHBOARD_PUBLIC_READ=false</code>). Paste <code>ADMIN_API_KEY</code> above to load telemetry.
                  </td>
                </tr>
              ) : visibleItems.length === 0 ? (
                <tr>
                  <td colSpan="12" className="small-muted" style={{ padding: "1.5rem" }}>
                    No companies match {fitFilter ? `"${fitFilter}"` : "this filter"}.
                  </td>
                </tr>
              ) : (
                visibleItems.map((row) => {
                  const siteHref = safeUrl(row.website);
                  const rowTag = `row:${row.source_record_id || row.source_row_id}`;
                  return (
                    <tr
                      key={row.source_record_id || row.source_row_id}
                      onClick={() => {
                        const selected = window.getSelection?.()?.toString().trim();
                        if (selected) return;
                        openCompanyDetail(row);
                      }}
                    >
                      <td className="td-sheet num-tabular">{row.row_order}</td>
                      <td className="td-sheet">
                        <strong>{row.source_row_id}</strong>
                      </td>
                      <td className="td-sheet">
                        <div className="cell-strong">{row.company_name}</div>
                        {row.notes ? <div className="clamp-1 small-muted">{row.notes}</div> : null}
                      </td>
                      <td className="td-sheet" onClick={(e) => e.stopPropagation()}>
                        {siteHref ? (
                          <a className="cell-link clamp-1" href={siteHref} target="_blank" rel="noreferrer">
                            {row.website.replace(/^https?:\/\//, "")}
                          </a>
                        ) : (
                          row.website || "—"
                        )}
                      </td>

                      <td className="td-output th-divider">
                        <span className={`badge ${row.fit || "pending"}`}>
                          {row.fit || "pending"}
                        </span>
                      </td>
                      <td className="td-output num-tabular" style={{ whiteSpace: "nowrap" }}>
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
                      <td className="td-output">
                        <div className="clamp-2">{row.reasoning || "Waiting in queue..."}</div>
                      </td>
                      <td className="td-output">
                        <div className="clamp-1">{row.llm_model || "—"}</div>
                        <div className="small-muted num-tabular">
                          {row.evaluated_at || row.last_processed_at || "—"}
                        </div>
                      </td>
                      <td className="td-output" onClick={(e) => e.stopPropagation()}>
                        <div style={{ display: "flex", alignItems: "center", gap: "0.35rem", flexWrap: "wrap" }}>
                          <span className={`badge ${row.sheet_sync_status}`}>
                            {row.sheet_sync_status}
                          </span>
                          <button
                            type="button"
                            className="btn-copy-xs"
                            onClick={() =>
                              triggerCopy(rowTag, formatCompanyReport(row), row.company_name || "row")
                            }
                            title="Copy verdict & reasoning summary for this company"
                          >
                            {copiedTag === rowTag ? "Copied ✓" : "Copy"}
                          </button>
                        </div>
                      </td>
                    </tr>
                  );
                })
              )}
            </tbody>
          </table>
        </div>
      </section>

      <ConnectSheetModal
        open={showConnectModal}
        onClose={() => setShowConnectModal(false)}
        sources={sourcesList}
        activeSpreadsheetId={sheet?.spreadsheet_id || ""}
        serviceAccountEmail={serviceAccountEmail || sheet?.service_account_email || null}
        adminKey={adminKey}
        onConnected={handleSheetConnected}
        onUnauthorized={(msg) => clearStoredAdminKey(msg)}
      />

      {selectedCompany ? (
        <div className="modal-backdrop" onClick={() => setSelectedCompany(null)}>
          <aside className="drawer" onClick={(e) => e.stopPropagation()}>
            <div style={{ display: "flex", justifyContent: "space-between", alignItems: "flex-start", gap: "0.75rem", marginBottom: "1rem" }}>
              <div>
                <h2 className="card-title" style={{ margin: 0 }}>
                  {selectedCompany.company_name} ({selectedCompany.source_row_id})
                </h2>
                <div className="small-muted">{selectedCompany.website}</div>
              </div>
              <div className="controls-bar">
                <button
                  type="button"
                  className="btn btn-copy"
                  onClick={() =>
                    triggerCopy(
                      "drawer-report",
                      formatCompanyReport(selectedCompany, companyDetail),
                      "company report"
                    )
                  }
                >
                  {copiedTag === "drawer-report" ? "Copied Report ✓" : "Copy Report"}
                </button>
                <button
                  type="button"
                  className="btn btn-copy"
                  onClick={() =>
                    triggerCopy(
                      "drawer-json",
                      JSON.stringify(companyDetail || selectedCompany, null, 2),
                      "company JSON"
                    )
                  }
                >
                  {copiedTag === "drawer-json" ? "Copied JSON ✓" : "Copy JSON"}
                </button>
                <button type="button" className="btn" onClick={() => setSelectedCompany(null)}>Close</button>
              </div>
            </div>

            <div className="drawer-section">
              <strong>Verdict &amp; Scores:</strong>{" "}
              <span className={`badge ${selectedCompany.fit || "pending"}`}>
                {selectedCompany.fit || "pending"}
              </span>{" "}
              {selectedCompany.fit_score != null ? `(${selectedCompany.fit_score}/100 · conf ${selectedCompany.confidence_score})` : ""}
              <p style={{ margin: "0.5rem 0 0" }}>{selectedCompany.reasoning || "Not evaluated yet."}</p>
              {selectedCompany.follow_up_question ? (
                <p className="small-muted" style={{ margin: "0.45rem 0 0" }}>
                  <strong>Follow-up:</strong> {selectedCompany.follow_up_question}
                </p>
              ) : null}
              {(selectedCompany.matching_criteria || []).length > 0 ? (
                <p className="small-muted" style={{ margin: "0.45rem 0 0" }}>
                  <strong>Matching:</strong> {selectedCompany.matching_criteria.join("; ")}
                </p>
              ) : null}
              {(selectedCompany.missing_criteria || []).length > 0 ? (
                <p className="small-muted" style={{ margin: "0.35rem 0 0" }}>
                  <strong>Missing:</strong> {selectedCompany.missing_criteria.join("; ")}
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
                  <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", gap: "0.5rem", flexWrap: "wrap" }}>
                    <div>
                      <span className={`badge ${ev.collection_method}`}>{ev.collection_method}</span>{" "}
                      <span className="small-muted">{ev.source_domain || ev.publisher_name}</span>
                    </div>
                    {ev.source_url ? (
                      <button
                        type="button"
                        className="btn-copy-xs"
                        onClick={() => triggerCopy(`ev:${ev.id}`, ev.source_url, "evidence URL")}
                      >
                        {copiedTag === `ev:${ev.id}` ? "Copied ✓" : "Copy URL"}
                      </button>
                    ) : null}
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
