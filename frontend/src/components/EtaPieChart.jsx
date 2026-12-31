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

  // SVG Donut Pie Geometry
  const size = 196;
  const strokeWidth = 24;
  const radius = (size - strokeWidth) / 2;
  const circumference = 2 * Math.PI * radius;

  const safeTotal = Math.max(1, completed + remaining + failed);
  const completedFrac = completed / safeTotal;
  const remainingFrac = remaining / safeTotal;
  const failedFrac = failed / safeTotal;

  const completedLen = total === 0 ? 0 : completedFrac * circumference;
  const remainingLen = total === 0 ? circumference : remainingFrac * circumference;
  const failedLen = total === 0 ? 0 : failedFrac * circumference;

  const completedOffset = 0;
  const remainingOffset = -completedLen;
  const failedOffset = -(completedLen + remainingLen);

  let etaLabel = "Calculating...";
  if (total === 0) {
    etaLabel = "No rows yet";
  } else if (remaining === 0) {
    etaLabel = "0 min (Done)";
  } else if (etaMinutes !== null && etaMinutes !== undefined) {
    etaLabel = etaMinutes < 1 ? "< 1 min left" : `~${etaMinutes} min left`;
  }

  return (
    <div className="card">
      <div className="card-head">
        <div>
          <h2 className="card-title">Completion &amp; ETA Circle Chart</h2>
          <p className="card-sub">
            Live progress across all tracked rows and estimated minutes until completion.
          </p>
        </div>
        {latestBatch ? (
          <span className={`badge ${latestBatch.status}`}>
            {latestBatch.batch_number} · {latestBatch.status}
          </span>
        ) : null}
      </div>

      <div className="pie-layout">
        <div className="pie-wrap" role="img" aria-label="Completion vs Remaining Pie Chart">
          <svg width={size} height={size} viewBox={`0 0 ${size} ${size}`}>
            <g transform={`rotate(-90 ${size / 2} ${size / 2})`}>
              {/* Soft base track */}
              <circle
                cx={size / 2}
                cy={size / 2}
                r={radius}
                fill="none"
                stroke="#f1f5f9"
                strokeWidth={strokeWidth}
              />
              {/* Still Left (Pastel Peach) */}
              {remainingLen > 0 ? (
                <circle
                  cx={size / 2}
                  cy={size / 2}
                  r={radius}
                  fill="none"
                  stroke="#fdba74"
                  strokeWidth={strokeWidth}
                  strokeDasharray={`${remainingLen} ${circumference}`}
                  strokeDashoffset={remainingOffset}
                  strokeLinecap="butt"
                />
              ) : null}
              {/* Failed (Pastel Rose) */}
              {failedLen > 0 ? (
                <circle
                  cx={size / 2}
                  cy={size / 2}
                  r={radius}
                  fill="none"
                  stroke="#fda4af"
                  strokeWidth={strokeWidth}
                  strokeDasharray={`${failedLen} ${circumference}`}
                  strokeDashoffset={failedOffset}
                  strokeLinecap="butt"
                />
              ) : null}
              {/* Completed (Pastel Mint-Teal) */}
              {completedLen > 0 ? (
                <circle
                  cx={size / 2}
                  cy={size / 2}
                  r={radius}
                  fill="none"
                  stroke="#5eead4"
                  strokeWidth={strokeWidth}
                  strokeDasharray={`${completedLen} ${circumference}`}
                  strokeDashoffset={completedOffset}
                  strokeLinecap="butt"
                />
              ) : null}
            </g>
          </svg>
          <div className="pie-center">
            <div className="pie-pct">{pct}%</div>
            <div className="pie-eta">{etaLabel}</div>
          </div>
        </div>

        <div>
          <div className="eta-stats-grid">
            <div className="kpi-tile teal">
              <div className="kpi-label">Completed Rows</div>
              <div className="kpi-value">{completed}</div>
            </div>
            <div className="kpi-tile peach">
              <div className="kpi-label">Still Left</div>
              <div className="kpi-value">{remaining}</div>
            </div>
            <div className="kpi-tile sky">
              <div className="kpi-label">ETA (Minutes)</div>
              <div className="kpi-value">
                {remaining === 0 ? "0m" : etaMinutes != null ? `${etaMinutes}m` : "—"}
              </div>
            </div>
            <div className="kpi-tile lavender">
              <div className="kpi-label">Speed / Avg</div>
              <div className="kpi-value" style={{ fontSize: "1.1rem", paddingTop: "0.2rem" }}>
                {throughput ? `${throughput}/min` : avgSec ? `${avgSec}s/row` : "—"}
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
      </div>
    </div>
  );
}
