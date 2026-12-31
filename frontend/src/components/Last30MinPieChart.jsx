import React from "react";

export default function Last30MinPieChart({ window30m }) {
  const done30m = window30m?.done ?? 0;
  const failed30m = window30m?.failed ?? 0;
  const remaining = window30m?.remaining ?? 0;
  const new30m = window30m?.new ?? 0;
  const changed30m = window30m?.changed ?? 0;
  const unchanged30m = window30m?.unchanged ?? 0;
  const ratePerMin = window30m?.rate_per_min ?? 0;

  const size = 164;
  const strokeWidth = 20;
  const radius = (size - strokeWidth) / 2;
  const circumference = 2 * Math.PI * radius;

  const totalSlice = done30m + failed30m + remaining;
  const safeDenom = Math.max(1, totalSlice);
  const doneLen = totalSlice === 0 ? 0 : (done30m / safeDenom) * circumference;
  const failedLen = totalSlice === 0 ? 0 : (failed30m / safeDenom) * circumference;
  const remLen = totalSlice === 0 ? circumference : (remaining / safeDenom) * circumference;

  const doneOffset = 0;
  const remOffset = -doneLen;
  const failedOffset = -(doneLen + remLen);

  return (
    <div className="card">
      <div className="card-head">
        <div>
          <h2 className="card-title">Last 30 Min Completed</h2>
          <p className="card-sub">
            Companies completed &amp; synced within the last 30 minutes.
          </p>
        </div>
        <span className="badge complete">30m Window</span>
      </div>

      <div className="pie-layout-compact">
        <div className="pie-wrap-sm" role="img" aria-label="Last 30 minutes completed circle chart">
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
              {remLen > 0 ? (
                <circle
                  cx={size / 2}
                  cy={size / 2}
                  r={radius}
                  fill="none"
                  stroke="#bae6fd"
                  strokeWidth={strokeWidth}
                  strokeDasharray={`${remLen} ${circumference}`}
                  strokeDashoffset={remOffset}
                  style={{ transition: "stroke-dasharray 0.45s ease, stroke-dashoffset 0.45s ease" }}
                />
              ) : null}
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
                  style={{ transition: "stroke-dasharray 0.45s ease, stroke-dashoffset 0.45s ease" }}
                />
              ) : null}
              {doneLen > 0 ? (
                <circle
                  cx={size / 2}
                  cy={size / 2}
                  r={radius}
                  fill="none"
                  stroke="#34d399"
                  strokeWidth={strokeWidth}
                  strokeDasharray={`${doneLen} ${circumference}`}
                  strokeDashoffset={doneOffset}
                  style={{ transition: "stroke-dasharray 0.45s ease" }}
                />
              ) : null}
            </g>
          </svg>
          <div className="pie-center">
            <div className="pie-pct num-tabular">{done30m}</div>
            <div className="pie-eta">Done in 30m</div>
          </div>
        </div>

        <div className="eta-stats-grid">
          <div className="kpi-tile mint">
            <div className="kpi-label">Done (30m)</div>
            <div className="kpi-value num-tabular">{done30m}</div>
          </div>
          <div className="kpi-tile sky">
            <div className="kpi-label">Still Left</div>
            <div className="kpi-value num-tabular">{remaining}</div>
          </div>
          <div className="kpi-tile lavender">
            <div className="kpi-label">New (30m)</div>
            <div className="kpi-value num-tabular">{new30m}</div>
          </div>
          <div className="kpi-tile amber">
            <div className="kpi-label">Rate / Min</div>
            <div className="kpi-value num-tabular">{ratePerMin}</div>
          </div>
        </div>
      </div>

      <div className="fit-pills">
        <span className="badge fit">fit: {window30m?.fit ?? 0}</span>
        <span className="badge partial_fit">partial: {window30m?.partial_fit ?? 0}</span>
        <span className="badge not_fit">not_fit: {window30m?.not_fit ?? 0}</span>
        <span className="badge pending">changed (30m): {changed30m}</span>
        <span className="badge insufficient_data">unchanged (30m): {unchanged30m}</span>
      </div>
    </div>
  );
}
