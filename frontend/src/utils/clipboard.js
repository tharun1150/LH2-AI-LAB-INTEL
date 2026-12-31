/**
 * Copy plain text to the clipboard with a legacy textarea fallback for restricted contexts.
 */
export async function copyTextToClipboard(text) {
  const value = String(text ?? "");
  if (!value) return false;
  if (typeof navigator !== "undefined" && navigator.clipboard?.writeText) {
    try {
      await navigator.clipboard.writeText(value);
      return true;
    } catch {
      // Fall back to execCommand below
    }
  }
  if (typeof document === "undefined") return false;
  const textarea = document.createElement("textarea");
  textarea.value = value;
  textarea.setAttribute("readonly", "");
  textarea.style.position = "fixed";
  textarea.style.top = "-1000px";
  textarea.style.left = "-1000px";
  document.body.appendChild(textarea);
  textarea.select();
  let ok = false;
  try {
    ok = document.execCommand("copy");
  } catch {
    ok = false;
  } finally {
    document.body.removeChild(textarea);
  }
  return ok;
}

/**
 * Format a single company evaluation row (and optional detail payload) as readable text.
 */
export function formatCompanyReport(row, detail = null) {
  if (!row) return "";
  const lines = [
    `${row.company_name || "Company"} (${row.source_row_id || "—"})`,
    `Website: ${row.website || "—"}`,
    `Fit Verdict: ${row.fit || "pending"}${
      row.fit_score != null ? ` (${row.fit_score}/100, confidence ${row.confidence_score ?? "—"})` : ""
    }`,
    `Browser: ${row.browser_verification || "not_attempted"} · Evidence: ${
      row.evidence_status || "insufficient"
    } · Status: ${row.processing_status || "pending"}`,
    `Model: ${row.llm_model || "—"} · Evaluated: ${row.evaluated_at || row.last_processed_at || "—"}`,
    "",
    `Reasoning: ${row.reasoning || "Not evaluated yet."}`,
  ];
  if (row.follow_up_question) {
    lines.push(`Follow-up Question: ${row.follow_up_question}`);
  }
  if ((row.matching_criteria || []).length > 0) {
    lines.push(`Matching Criteria: ${row.matching_criteria.join("; ")}`);
  }
  if ((row.missing_criteria || []).length > 0) {
    lines.push(`Missing Criteria: ${row.missing_criteria.join("; ")}`);
  }
  const detailUrls = (detail?.evidence || []).map((ev) => ev.source_url).filter(Boolean);
  const urls = detailUrls.length > 0 ? detailUrls : row.evidence_urls || [];
  if (urls.length > 0) {
    lines.push("", "Evidence URLs:", ...urls.map((u) => `- ${u}`));
  }
  return lines.join("\n");
}

function sanitizeTsvCell(value) {
  return String(value ?? "")
    .replace(/\t/g, " ")
    .replace(/\r?\n/g, " ")
    .trim();
}

/**
 * Format visible company rows as tab-separated values so they paste cleanly into Google Sheets/Excel.
 */
export function formatRowsAsTsv(rows) {
  const headers = [
    "Row #",
    "Sheet ID",
    "Company Name",
    "Website",
    "Fit Verdict",
    "Fit Score",
    "Confidence",
    "Browser Verification",
    "Evidence Status",
    "Processing Status",
    "Reasoning Summary",
    "Follow-up Question",
    "Model",
    "Evaluated At",
    "Sheet Sync",
  ];
  const lines = [headers.join("\t")];
  for (const r of rows || []) {
    lines.push(
      [
        r.row_order ?? "",
        r.source_row_id ?? "",
        r.company_name ?? "",
        r.website ?? "",
        r.fit || "pending",
        r.fit_score ?? "",
        r.confidence_score ?? "",
        r.browser_verification ?? "",
        r.evidence_status ?? "",
        r.processing_status ?? "",
        r.reasoning ?? "",
        r.follow_up_question ?? "",
        r.llm_model ?? "",
        r.evaluated_at || r.last_processed_at || "",
        r.sheet_sync_status ?? "",
      ]
        .map(sanitizeTsvCell)
        .join("\t")
    );
  }
  return lines.join("\n");
}
