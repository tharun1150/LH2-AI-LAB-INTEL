import React from "react";

export default function EtaPieChart({ progress, fitBreakdown, latestBatch }) {
  const total = progress?.total_companies ?? 0;
  const completed = progress?.completed_rows ?? 0;
  const remaining = progress?.remaining_rows ?? 0;
  const failed = progress?.failed_rows ?? 0;
  const pct = progress?.percent_complete ?? 0;
  const etaMinutes = progress?.eta_minutes;
  const throughput = progress?.throughput_rows_per_min;
  const avgSec = progress?.avg_seconds_per_row;

  const size = 164;
  const strokeWidth = 18;
  const radius = (size - strokeWidth) / 2;
  const circumference = 2 * Math.PI * radius;

  const safeTotal = Math.max(1, completed + remaining + failed);
  const completedLen = total === 0 ? 0 : (completed / safeTotal) * circumference;
  const remainingLen = total === 0 ? circumference : (remaining / safeTotal) * circumference;
  const failedLen = total === 0 ? 0 : (failed / safeTotal) * circumference;

  const completedOffset = 0;
  const remainingOffset = -completedLen;
  const failedOffset = -(completedLen + remainingLen);

  let etaLabel = "Calculating...";
  if (total === 0) {
    etaLabel = "No rows yet";
  } else if (remaining === 0) {
    etaLabel = "0 min left";
  } else if (etaMinutes !== null && etaMinutes !== undefined) {
    etaLabel = etaMinutes < 1 ? "< 1 min left" : `~${etaMinutes} min left`;
  }

  return (
    <div className="card">
      <div className="card-head">
        <div>
          <h2 className="card-title">Overall Progress &amp; ETA</h2>
          <p className="card-sub">
            Total completed vs remaining rows and estimated minutes to finish.
          </p>
        </div>
        {latestBatch ? (
          <span className={`badge ${latestBatch.status}`}>
            {latestBatch.status}
          </span>
        ) : null}
      </div>

      <div className="pie-layout-compact">
        <div className="pie-wrap-sm" role="img" aria-label="Completion vs Remaining Pie Chart">
          <svg width={size} height={size} viewBox={`0 0 ${size} ${size}`}>
            <g transform={`rotate(-90 ${size / 2} ${size / 2})`}>
              <circle
                cx={size / 2}
                cy={size / 2}
                r={radius}
                fill="none"
                stroke="#f1f5f9"
                strokeWidth={strokeWidth}
              />
              {remainingLen > 0 ? (
                <circle
                  cx={size / 2}
                  cy={size / 2}
                  r={radius}
                  fill="none"
                  stroke="#bfdbfe"
                  strokeWidth={strokeWidth}
                  strokeDasharray={`${remainingLen} ${circumference}`}
                  strokeDashoffset={remainingOffset}
                  style={{ transition: "stroke-dasharray 0.45s ease, stroke-dashoffset 0.45s ease" }}
                />
              ) : null}
              {failedLen > 0 ? (
                <circle
                  cx={size / 2}
                  cy={size / 2}
                  r={radius}
                  fill="none"
                  stroke="#ef4444"
                  strokeWidth={strokeWidth}
                  strokeDasharray={`${failedLen} ${circumference}`}
                  strokeDashoffset={failedOffset}
                  style={{ transition: "stroke-dasharray 0.45s ease, stroke-dashoffset 0.45s ease" }}
                />
              ) : null}
              {completedLen > 0 ? (
                <circle
                  cx={size / 2}
                  cy={size / 2}
                  r={radius}
                  fill="none"
                  stroke="#2563eb"
                  strokeWidth={strokeWidth}
                  strokeDasharray={`${completedLen} ${circumference}`}
                  strokeDashoffset={completedOffset}
                  style={{ transition: "stroke-dasharray 0.45s ease" }}
                />
              ) : null}
            </g>
          </svg>
          <div className="pie-center">
            <div className="pie-pct num-tabular">{pct}%</div>
            <div className="pie-eta">{etaLabel}</div>
          </div>
        </div>

        <div className="eta-stats-grid">
          <div className="kpi-tile navy">
            <div className="kpi-label">Done Total</div>
            <div className="kpi-value num-tabular">{completed}</div>
          </div>
          <div className="kpi-tile sky">
            <div className="kpi-label">Still Left</div>
            <div className="kpi-value num-tabular">{remaining}</div>
          </div>
          <div className="kpi-tile cobalt">
            <div className="kpi-label">ETA</div>
            <div className="kpi-value num-tabular">
              {remaining === 0 ? "0m" : etaMinutes != null ? `${etaMinutes}m` : "—"}
            </div>
          </div>
          <div className="kpi-tile slate">
            <div className="kpi-label">Speed</div>
            <div className="kpi-value num-tabular" style={{ fontSize: "1.02rem", paddingTop: "0.22rem" }}>
              {throughput ? `${throughput}/min` : avgSec ? `${avgSec}s/row` : "—"}
            </div>
          </div>
        </div>
      </div>

      <div className="fit-pills">
        <span className="badge fit">fit: {fitBreakdown?.fit ?? 0}</span>
        <span className="badge partial_fit">partial_fit: {fitBreakdown?.partial_fit ?? 0}</span>
        <span className="badge not_fit">not_fit: {fitBreakdown?.not_fit ?? 0}</span>
        <span className="badge needs_review">needs_review: {fitBreakdown?.needs_review ?? 0}</span>
        <span className="badge pending">pending: {fitBreakdown?.pending ?? 0}</span>
      </div>
    </div>
  );
}
