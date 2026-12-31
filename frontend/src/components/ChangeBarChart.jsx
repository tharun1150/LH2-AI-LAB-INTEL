import React from "react";

export default function ChangeBarChart({ stats }) {
  const total = Math.max(stats?.live_total ?? 0, stats?.rows_received ?? 0);
  const newCount = stats?.rows_new ?? 0;
  const changedCount = stats?.rows_modified ?? 0;
  const unchangedCount = stats?.rows_unchanged ?? 0;
  const missingInvalidCount = (stats?.rows_missing ?? 0) + (stats?.rows_invalid ?? 0);

  const maxVal = Math.max(1, total, newCount, changedCount, unchangedCount, missingInvalidCount);

  const bars = [
    {
      label: "Live Total",
      count: total,
      color: "#7dd3fc",
      pct: total > 0 ? 100 : 0
    },
    {
      label: "New Added",
      count: newCount,
      color: "#6ee7b7",
      pct: total > 0 ? Math.round((newCount / total) * 100) : 0
    },
    {
      label: "Changed",
      count: changedCount,
      color: "#fcd34d",
      pct: total > 0 ? Math.round((changedCount / total) * 100) : 0
    },
    {
      label: "Unchanged",
      count: unchangedCount,
      color: "#a5b4fc",
      pct: total > 0 ? Math.round((unchangedCount / total) * 100) : 0
    },
    {
      label: "Missing / Err",
      count: missingInvalidCount,
      color: "#fda4af",
      pct: total > 0 ? Math.round((missingInvalidCount / total) * 100) : 0
    }
  ];

  return (
    <div className="card">
      <div className="card-head">
        <div>
          <h2 className="card-title">Live Google Sheet Change Graph</h2>
          <p className="card-sub">
            Only <strong>New</strong> + <strong>Changed</strong> rows enter scraping &amp; LLM; Unchanged rows are skipped cleanly.
          </p>
        </div>
      </div>

      <div className="kpi-mini-grid">
        <div className="kpi-tile sky">
          <div className="kpi-label">Live Sheet</div>
          <div className="kpi-value">{total}</div>
        </div>
        <div className="kpi-tile mint">
          <div className="kpi-label">New</div>
          <div className="kpi-value">{newCount}</div>
        </div>
        <div className="kpi-tile amber">
          <div className="kpi-label">Changed</div>
          <div className="kpi-value">{changedCount}</div>
        </div>
        <div className="kpi-tile lavender">
          <div className="kpi-label">Unchanged</div>
          <div className="kpi-value">{unchangedCount}</div>
        </div>
        <div className="kpi-tile rose">
          <div className="kpi-label">Missing / Err</div>
          <div className="kpi-value">{missingInvalidCount}</div>
        </div>
      </div>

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
              <div className="bar-stat">
                {item.count} ({item.pct}%)
              </div>
            </div>
          );
        })}
      </div>
    </div>
  );
}
