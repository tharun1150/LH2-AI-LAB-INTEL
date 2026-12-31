import React from "react";

export default function ChangeBarChart({ stats, window30s, tickHistory }) {
  const total = Math.max(stats?.live_total ?? 0, stats?.rows_received ?? 0);
  const newCount = stats?.rows_new ?? 0;
  const changedCount = stats?.rows_modified ?? 0;
  const unchangedCount = stats?.rows_unchanged ?? 0;
  const missingInvalidCount = (stats?.rows_missing ?? 0) + (stats?.rows_invalid ?? 0);

  const done30s = window30s?.done ?? 0;
  const new30s = window30s?.new ?? 0;
  const changed30s = window30s?.changed ?? 0;
  const unchanged30s = window30s?.unchanged ?? 0;

  const maxVal = Math.max(1, total, newCount, changedCount, unchangedCount, missingInvalidCount);

  const bars = [
    { label: "Live Sheet", count: total, color: "#1d4ed8", pct: total > 0 ? 100 : 0 },
    { label: "New Added", count: newCount, color: "#2563eb", pct: total > 0 ? Math.round((newCount / total) * 100) : 0 },
    { label: "Changed", count: changedCount, color: "#38bdf8", pct: total > 0 ? Math.round((changedCount / total) * 100) : 0 },
    { label: "Unchanged", count: unchangedCount, color: "#93c5fd", pct: total > 0 ? Math.round((unchangedCount / total) * 100) : 0 },
    { label: "Missing / Err", count: missingInvalidCount, color: missingInvalidCount > 0 ? "#ef4444" : "#cbd5e1", pct: total > 0 ? Math.round((missingInvalidCount / total) * 100) : 0 }
  ];

  return (
    <div className="card">
      <div className="card-head">
        <div>
          <h2 className="card-title">Every 30s Window &amp; Change Graph</h2>
          <p className="card-sub">
            Tracks completed, newly added, and unchanged rows inside each 30s window.
          </p>
        </div>
        <span className="badge synced">Last 30s</span>
      </div>

      <div className="kpi-mini-grid-4">
        <div className="kpi-tile navy">
          <div className="kpi-label">Done (30s)</div>
          <div className="kpi-value num-tabular">+{done30s}</div>
        </div>
        <div className="kpi-tile cobalt">
          <div className="kpi-label">New (30s)</div>
          <div className="kpi-value num-tabular">+{new30s}</div>
        </div>
        <div className="kpi-tile sky">
          <div className="kpi-label">Changed (30s)</div>
          <div className="kpi-value num-tabular">+{changed30s}</div>
        </div>
        <div className="kpi-tile slate">
          <div className="kpi-label">Unchanged (30s)</div>
          <div className="kpi-value num-tabular">{unchanged30s}</div>
        </div>
      </div>

      {tickHistory && tickHistory.length > 0 ? (
        <div className="tab-chips" style={{ marginBottom: "0.75rem" }}>
          {tickHistory.map((t) => (
            <span className="tab-chip" key={t.id}>
              {t.time} · +{t.done} done · +{t.newCount} new · {t.unchanged} unchg
            </span>
          ))}
        </div>
      ) : null}

      <div className="bar-chart-list" role="img" aria-label="Sheet row change bar graph">
        {bars.map((item) => {
          const widthPct = item.count === 0 ? 0 : Math.max(4, Math.round((item.count / maxVal) * 100));
          return (
            <div className="bar-row" key={item.label}>
              <div className="bar-label">{item.label}</div>
              <div className="bar-track">
                <div
                  className="bar-fill"
                  style={{ width: `${widthPct}%`, backgroundColor: item.color }}
                />
              </div>
              <div className="bar-stat num-tabular">
                {item.count} ({item.pct}%)
              </div>
            </div>
          );
        })}
      </div>
    </div>
  );
}
