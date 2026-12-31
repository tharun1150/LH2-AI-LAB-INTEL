import React from "react";

export default function SheetSyncBanner({
  sheetStatus,
  checkingSheet,
  startingRun,
  onCheckNow,
  onStartDetected
}) {
  const queueState = sheetStatus?.active_run;
  const reconcileActive = Boolean(queueState?.reconcile_active);
  const runningJobs = queueState?.running_jobs ?? 0;
  const pendingJobs = queueState?.pending_jobs ?? 0;
  const isQueueActive = reconcileActive || runningJobs > 0 || pendingJobs > 0;

  const newCount = sheetStatus?.new_count ?? 0;
  const modifiedCount = sheetStatus?.modified_count ?? 0;
  const metaCount = sheetStatus?.metadata_only_count ?? 0;
  const invalidCount = sheetStatus?.invalid_count ?? 0;
  const missingCount = sheetStatus?.missing_count ?? 0;
  const pendingCount = newCount + modifiedCount;
  const hasChanges = Boolean(sheetStatus?.has_changes);
  const preview = sheetStatus?.preview_changes || [];
  const invalidPreview = sheetStatus?.invalid_preview || [];
  const probeStatus = sheetStatus?.probe_status;

  if (!sheetStatus && !checkingSheet) {
    return null;
  }

  let variantClass = "sync-strip sync-clean";
  if (isQueueActive) {
    variantClass = "sync-strip sync-running";
  } else if (pendingCount > 0 || missingCount > 0) {
    variantClass = "sync-strip sync-pending";
  } else if (probeStatus === "error" || probeStatus === "unconfigured" || invalidCount > 0) {
    variantClass = "sync-strip sync-warn";
  }

  return (
    <section className={variantClass} aria-live="polite">
      <div className="sync-strip-left">
        {isQueueActive ? (
          <>
            <span className="badge processing">
              {reconcileActive
                ? "Reconciling Sheet..."
                : runningJobs > 0
                  ? `Processing ${runningJobs} active · ${pendingJobs} queued`
                  : `${pendingJobs} queued for workers`}
            </span>
            <span className="sync-text">
              Background workers drain queued jobs continuously; charts &amp; output columns refresh every 5s.
            </span>
          </>
        ) : pendingCount > 0 ? (
          <>
            <span className="badge fit">
              {newCount > 0 ? `+${newCount} New` : ""}
              {newCount > 0 && modifiedCount > 0 ? " · " : ""}
              {modifiedCount > 0 ? `${modifiedCount} Changed` : ""}
            </span>
            <div>
              <div className="sync-text">
                <strong>
                  {pendingCount} unsynced {pendingCount === 1 ? "row" : "rows"} detected in Google Sheet
                </strong>{" "}
                — click to queue &amp; start scraping + LLM evaluation.
                {invalidCount > 0 ? ` (${invalidCount} invalid row warning)` : ""}
              </div>
              {preview.length > 0 ? (
                <div className="tab-chips" style={{ marginTop: "0.35rem" }}>
                  {preview.map((p) => (
                    <span className="tab-chip" key={`${p.change_type}-${p.source_row_id}`}>
                      {p.source_row_id} · {p.company_name} ({p.change_type})
                    </span>
                  ))}
                </div>
              ) : null}
            </div>
          </>
        ) : probeStatus === "error" ? (
          <>
            <span className="badge blocked">Sheet Check Warning</span>
            <span className="sync-text">{sheetStatus.error}</span>
          </>
        ) : probeStatus === "unconfigured" ? (
          <>
            <span className="badge insufficient_data">Not Configured</span>
            <span className="sync-text">{sheetStatus.error}</span>
          </>
        ) : invalidCount > 0 ? (
          <>
            <span className="badge blocked">
              {invalidCount} Skipped (Invalid Rows)
            </span>
            <div>
              <div className="sync-text">
                <strong>
                  {invalidCount} row{invalidCount === 1 ? "" : "s"} in Google Sheet skipped
                </strong>{" "}
                &mdash; fill required <strong>Website</strong> &amp; <strong>Company ID</strong> (e.g. <code>CMP-101</code>) in those rows so they appear as New.
              </div>
              {invalidPreview.length > 0 ? (
                <div className="tab-chips" style={{ marginTop: "0.35rem" }}>
                  {invalidPreview.map((inv) => (
                    <span className="tab-chip" key={`inv-${inv.row_number}`}>
                      Row {inv.row_number}: {inv.error}
                    </span>
                  ))}
                </div>
              ) : null}
            </div>
          </>
        ) : (
          <>
            <span className="badge synced">In Sync</span>
            <span className="sync-text">
              Google Sheet matches Postgres ({sheetStatus?.unchanged_count ?? 0} unchanged
              {metaCount > 0 ? `, ${metaCount} notes-only edit` : ""}).
              {sheetStatus?.checked_at ? ` Checked: ${sheetStatus.checked_at}` : ""}
            </span>
          </>
        )}

        {pendingCount > 0 && invalidPreview.length > 0 ? (
          <div className="small-muted" style={{ marginTop: "0.25rem", color: "#b45309" }}>
            Skipped row: row {invalidPreview[0].row_number} ({invalidPreview[0].error})
          </div>
        ) : null}
      </div>

      <div className="sync-strip-actions">
        <button
          type="button"
          className="btn"
          disabled={checkingSheet}
          onClick={onCheckNow}
        >
          {checkingSheet ? "Checking Sheet..." : "Check Sheet Now"}
        </button>

        {!reconcileActive && (pendingCount > 0 || hasChanges) ? (
          <button
            type="button"
            className="btn btn-start-mint"
            disabled={startingRun}
            onClick={onStartDetected}
          >
            {startingRun
              ? "Queueing..."
              : pendingCount > 0
                ? `Sync & Start (${pendingCount})`
                : "Queue Sync"}
          </button>
        ) : null}
      </div>
    </section>
  );
}
