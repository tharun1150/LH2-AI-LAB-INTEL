import React, { useEffect, useState } from "react";

export default function ConnectSheetModal({
  open,
  onClose,
  sources,
  activeSpreadsheetId,
  serviceAccountEmail,
  adminKey,
  onConnected,
  onUnauthorized
}) {
  const [sheetUrlOrId, setSheetUrlOrId] = useState("");
  const [name, setName] = useState("");
  const [worksheetName, setWorksheetName] = useState("Sheet1");
  const [range, setRange] = useState("A:E");
  const [enqueueSync, setEnqueueSync] = useState(false);
  const [submitting, setSubmitting] = useState(false);
  const [switchingId, setSwitchingId] = useState("");
  const [errorMsg, setErrorMsg] = useState("");
  const [copiedEmail, setCopiedEmail] = useState(false);

  useEffect(() => {
    if (open) {
      setErrorMsg("");
      setCopiedEmail(false);
    }
  }, [open]);

  if (!open) return null;

  async function handleCopyEmail() {
    if (!serviceAccountEmail) return;
    try {
      await navigator.clipboard.writeText(serviceAccountEmail);
      setCopiedEmail(true);
      setTimeout(() => setCopiedEmail(false), 2500);
    } catch {
      // Clipboard API unavailable in restricted contexts; ignore silently
    }
  }

  async function submitConnect(payload, activeSwitchKey = "") {
    setErrorMsg("");
    if (activeSwitchKey) {
      setSwitchingId(activeSwitchKey);
    } else {
      setSubmitting(true);
    }
    try {
      const res = await fetch("/api/v1/sources/connect", {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          "X-Admin-API-Key": adminKey.trim()
        },
        body: JSON.stringify(payload)
      });
      if (res.status === 401 || res.status === 403) {
        onClose();
        onUnauthorized(
          "Invalid ADMIN_API_KEY. Paste the ADMIN_API_KEY value from your .env file to unlock."
        );
        return;
      }
      const data = await res.json().catch(() => ({}));
      if (!res.ok) {
        throw new Error(data.detail || `HTTP ${res.status}`);
      }
      setSheetUrlOrId("");
      setName("");
      onConnected(data);
    } catch (err) {
      setErrorMsg(err.message || "Failed to connect Google Sheet");
    } finally {
      setSubmitting(false);
      setSwitchingId("");
    }
  }

  function handleFormSubmit(e) {
    e.preventDefault();
    if (!sheetUrlOrId.trim()) {
      setErrorMsg("Paste a Google Sheets link or Spreadsheet ID.");
      return;
    }
    submitConnect({
      sheet_url_or_id: sheetUrlOrId.trim(),
      name: name.trim() || null,
      worksheet_name: worksheetName.trim() || "Sheet1",
      range: range.trim() || "A:E",
      enqueue_sync: enqueueSync
    });
  }

  return (
    <div className="center-modal-backdrop" onClick={onClose}>
      <section className="modal-card" onClick={(e) => e.stopPropagation()} role="dialog" aria-modal="true" aria-label="Connect Google Sheet">
        <div className="modal-header">
          <div>
            <h2 className="card-title" style={{ margin: 0 }}>Connect or Switch Google Sheet</h2>
            <div className="small-muted">
              Verifies read permissions &amp; headers before activating as your live pipeline source.
            </div>
          </div>
          <button type="button" className="btn" onClick={onClose}>Close</button>
        </div>

        <div className="drawer-section" style={{ background: "#f0f9ff", borderColor: "#bae6fd" }}>
          <div style={{ fontWeight: 600, fontSize: "0.86rem", marginBottom: "0.3rem" }}>
            Before connecting a new Google Sheet:
          </div>
          <ol className="small-muted" style={{ margin: "0.25rem 0 0", paddingLeft: "1.2rem" }}>
            <li>
              Click <strong>Share</strong> (Editor) in Google Sheets with:{" "}
              {serviceAccountEmail ? (
                <span className="email-copy-row">
                  <code>{serviceAccountEmail}</code>{" "}
                  <button type="button" className="btn-ghost-sm" onClick={handleCopyEmail}>
                    {copiedEmail ? "Copied" : "Copy Email"}
                  </button>
                </span>
              ) : (
                <span>your Google service account <code>client_email</code></span>
              )}
            </li>
            <li>
              Ensure Row 1 contains headers: <code>Company ID</code>, <code>Company</code>, <code>Website</code> (optional: <code>Description</code>, <code>Notes</code>).
            </li>
          </ol>
        </div>

        {errorMsg ? (
          <div className="status-banner error" style={{ marginBottom: "0.85rem" }}>
            {errorMsg}
          </div>
        ) : null}

        {sources.length > 0 ? (
          <div className="drawer-section">
            <div style={{ fontWeight: 600, fontSize: "0.84rem", marginBottom: "0.55rem" }}>
              Previously Connected Sheets ({sources.length})
            </div>
            <div className="source-list">
              {sources.map((src) => {
                const isCurrent = src.spreadsheet_id === activeSpreadsheetId && src.status === "active";
                const busy = switchingId === src.source_id;
                return (
                  <div className="source-item" key={src.source_id}>
                    <div>
                      <div style={{ fontWeight: 600, fontSize: "0.85rem" }}>
                        {src.name}{" "}
                        <span className={`badge ${src.status === "active" ? "fit" : "pending"}`}>
                          {src.status}
                        </span>
                      </div>
                      <div className="small-muted">
                        Tab: <code>{src.worksheet_name}</code> ({src.range}) · {src.record_count} saved rows
                        {src.last_synced_at ? ` · Last sync: ${src.last_synced_at}` : ""}
                      </div>
                    </div>
                    {isCurrent ? (
                      <span className="tab-chip">Active</span>
                    ) : (
                      <button
                        type="button"
                        className="btn"
                        disabled={busy || submitting}
                        onClick={() =>
                          submitConnect(
                            {
                              sheet_url_or_id: src.spreadsheet_id,
                              name: src.name,
                              worksheet_name: src.worksheet_name,
                              range: src.range,
                              enqueue_sync: false
                            },
                            src.source_id
                          )
                        }
                      >
                        {busy ? "Switching..." : "Switch Here"}
                      </button>
                    )}
                  </div>
                );
              })}
            </div>
          </div>
        ) : null}

        <form className="drawer-section" style={{ marginBottom: 0 }} onSubmit={handleFormSubmit}>
          <div style={{ fontWeight: 600, fontSize: "0.86rem", marginBottom: "0.65rem" }}>
            Connect a Google Sheet URL or ID
          </div>

          <div className="form-field">
            <label className="small-muted" htmlFor="sheet-url-input">
              Google Sheet URL or Spreadsheet ID *
            </label>
            <input
              id="sheet-url-input"
              className="input-control"
              type="text"
              placeholder="https://docs.google.com/spreadsheets/d/1.../edit or Spreadsheet ID"
              value={sheetUrlOrId}
              onChange={(e) => setSheetUrlOrId(e.target.value)}
            />
          </div>

          <div className="form-grid-3">
            <div className="form-field">
              <label className="small-muted" htmlFor="sheet-tab-input">Tab Name</label>
              <input
                id="sheet-tab-input"
                className="input-control"
                type="text"
                value={worksheetName}
                onChange={(e) => setWorksheetName(e.target.value)}
              />
            </div>
            <div className="form-field">
              <label className="small-muted" htmlFor="sheet-range-input">Range</label>
              <input
                id="sheet-range-input"
                className="input-control"
                type="text"
                value={range}
                onChange={(e) => setRange(e.target.value)}
              />
            </div>
            <div className="form-field">
              <label className="small-muted" htmlFor="sheet-name-input">Label (optional)</label>
              <input
                id="sheet-name-input"
                className="input-control"
                type="text"
                placeholder="e.g. Batch 2 Input"
                value={name}
                onChange={(e) => setName(e.target.value)}
              />
            </div>
          </div>

          <label className="checkbox-row">
            <input
              type="checkbox"
              checked={enqueueSync}
              onChange={(e) => setEnqueueSync(e.target.checked)}
            />
            <span className="small-muted">Immediately queue sync &amp; run after connecting</span>
          </label>

          <div style={{ display: "flex", justifyContent: "flex-end", gap: "0.5rem", marginTop: "0.85rem" }}>
            <button type="button" className="btn" onClick={onClose}>Cancel</button>
            <button type="submit" className="btn btn-start-mint" disabled={submitting || Boolean(switchingId)}>
              {submitting ? "Verifying Sheet Access..." : "Verify & Connect Sheet"}
            </button>
          </div>
        </form>
      </section>
    </div>
  );
}
