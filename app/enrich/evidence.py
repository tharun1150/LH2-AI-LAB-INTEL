import hashlib
import re
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from typing import Any, Optional
from urllib.parse import urlsplit

from app.modules.ingestion.services.normalisation_service import extract_domain

_AI_KEYWORDS = (
    "ai",
    "artificial intelligence",
    "machine learning",
    "llm",
    "model",
    "enterprise",
    "api",
    "research",
    "agent",
    "neural",
)

_NEGATIVE_AI_PHRASES = (
    "not an ai company",
    "no ai product",
    "unrelated to ai",
    "exited ai",
)

_STALE_DAYS = 365


@dataclass(frozen=True)
class NormalizedEvidence:
    source_url: str
    source_domain: str
    source_type: str  # official_website | careers_page | independent_news | press_release | other
    collection_method: str  # playwright | httpx | rss | manual
    signal_type: str
    normalized_claim: str
    raw_content_reference: Optional[str]
    content_hash: str
    is_independent: bool
    relevance_score: float
    quality_flags: list[str] = field(default_factory=list)
    published_at: Optional[datetime] = None


@dataclass(frozen=True)
class EvidenceQualityReport:
    records: tuple[NormalizedEvidence, ...]
    sufficient_evidence: bool
    independent_count: int
    browser_collected: bool
    has_conflicts: bool
    quality_flags: tuple[str, ...]


def _compute_content_hash(source_url: str, signal_type: str, normalized_claim: str) -> str:
    payload = f"{source_url.strip().lower()}|{signal_type}|{re.sub(r'\\s+', ' ', normalized_claim.strip().lower())}"
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _parse_published_at(raw_date: Optional[str]) -> Optional[datetime]:
    if not raw_date:
        return None
    try:
        dt = parsedate_to_datetime(raw_date)
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except Exception:
        try:
            dt = datetime.fromisoformat(raw_date.replace("Z", "+00:00"))
            return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
        except Exception:
            return None


def _score_relevance(text: str, company_name: str, company_domain: Optional[str]) -> float:
    lower = text.lower()
    score = 0.0
    if company_name and company_name.lower() in lower:
        score += 0.4
    if company_domain and company_domain.lower() in lower:
        score += 0.2
    keyword_hits = sum(1 for kw in _AI_KEYWORDS if kw in lower)
    score += min(0.4, keyword_hits * 0.1)
    return round(min(1.0, score), 3)


def _domain_of(url: str) -> str:
    extracted = extract_domain(url)
    if extracted:
        return extracted
    host = urlsplit(url).hostname
    return (host or "unknown").lower()


def _is_independent(source_domain: str, company_domain: Optional[str]) -> bool:
    if not company_domain:
        return True
    s = source_domain.lower()
    c = company_domain.lower()
    return not (s == c or s.endswith(f".{c}"))


def normalize_and_validate_evidence(
    *,
    company_name: str,
    website: str,
    evidence_snapshot: dict[str, Any],
    min_evidence_items: int = 1,
) -> EvidenceQualityReport:
    """Normalize raw website/news evidence, deduplicate, and evaluate quality & conflicts."""
    company_domain = extract_domain(website)
    now = datetime.now(timezone.utc)
    stale_cutoff = now - timedelta(days=_STALE_DAYS)

    deduped: dict[str, NormalizedEvidence] = {}
    overall_flags: list[str] = []
    browser_collected = False

    # 1. Official website evidence
    site = evidence_snapshot.get("website") or {}
    site_fetcher = str(site.get("fetcher") or "").lower()
    site_excerpt = re.sub(r"\s+", " ", str(site.get("text_excerpt") or "")).strip()
    site_title = re.sub(r"\s+", " ", str(site.get("title") or "")).strip()
    site_url = str(site.get("final_url") or site.get("requested_url") or website).strip()

    if site_excerpt or site_title:
        method = site_fetcher if site_fetcher in {"playwright", "httpx", "rss", "manual"} else "httpx"
        if method == "playwright":
            browser_collected = True
        claim = f"{site_title}: {site_excerpt[:600]}".strip(": ")
        s_domain = _domain_of(site_url)
        flags: list[str] = []
        if len(site_excerpt) < 50:
            flags.append("thin_content")
        c_hash = _compute_content_hash(site_url, "company_overview", claim)
        deduped[c_hash] = NormalizedEvidence(
            source_url=site_url,
            source_domain=s_domain,
            source_type="official_website",
            collection_method=method,
            signal_type="company_overview",
            normalized_claim=claim,
            raw_content_reference=site_url,
            content_hash=c_hash,
            is_independent=False,
            relevance_score=_score_relevance(claim, company_name, company_domain),
            quality_flags=flags,
            published_at=None,
        )
    elif site.get("error"):
        overall_flags.append("official_website_unavailable")

    # 2. Optional careers page signal
    careers = evidence_snapshot.get("careers") or {}
    careers_excerpt = re.sub(r"\s+", " ", str(careers.get("text_excerpt") or "")).strip()
    careers_url = str(careers.get("final_url") or careers.get("requested_url") or "").strip()
    if careers_excerpt and careers_url:
        c_method = str(careers.get("fetcher") or "httpx").lower()
        if c_method not in {"playwright", "httpx", "rss", "manual"}:
            c_method = "httpx"
        if c_method == "playwright":
            browser_collected = True
        claim = careers_excerpt[:600]
        c_hash = _compute_content_hash(careers_url, "hiring_signal", claim)
        deduped.setdefault(
            c_hash,
            NormalizedEvidence(
                source_url=careers_url,
                source_domain=_domain_of(careers_url),
                source_type="careers_page",
                collection_method=c_method,
                signal_type="hiring_signal",
                normalized_claim=claim,
                raw_content_reference=careers_url,
                content_hash=c_hash,
                is_independent=False,
                relevance_score=_score_relevance(claim, company_name, company_domain),
                quality_flags=[],
                published_at=None,
            ),
        )

    # 3. Independent news signals
    for item in evidence_snapshot.get("news") or []:
        title = re.sub(r"\s+", " ", str(item.get("title") or "")).strip()
        url = str(item.get("url") or "").strip()
        if not title or not url:
            continue
        pub_dt = _parse_published_at(item.get("published_at"))
        source_label = str(item.get("source") or "").strip()
        claim = f"{title} ({source_label})" if source_label else title
        s_domain = _domain_of(url)
        indep = _is_independent(s_domain, company_domain)
        flags = []
        if pub_dt is not None and pub_dt < stale_cutoff:
            flags.append("stale_news")
        c_hash = _compute_content_hash(url, "news_mention", claim)
        deduped.setdefault(
            c_hash,
            NormalizedEvidence(
                source_url=url,
                source_domain=s_domain,
                source_type="independent_news" if indep else "press_release",
                collection_method="rss",
                signal_type="news_mention",
                normalized_claim=claim,
                raw_content_reference=url,
                content_hash=c_hash,
                is_independent=indep,
                relevance_score=_score_relevance(claim, company_name, company_domain),
                quality_flags=flags,
                published_at=pub_dt,
            ),
        )

    records = list(deduped.values())

    # 4. Conflict detection (preserve both conflicting items and flag them).
    has_positive_ai = any(
        any(kw in r.normalized_claim.lower() for kw in ("ai", "artificial intelligence", "llm", "machine learning"))
        and not any(neg in r.normalized_claim.lower() for neg in _NEGATIVE_AI_PHRASES)
        for r in records
    )
    has_negative_ai = any(
        any(neg in r.normalized_claim.lower() for neg in _NEGATIVE_AI_PHRASES)
        for r in records
    )
    has_conflicts = has_positive_ai and has_negative_ai
    if has_conflicts:
        overall_flags.append("conflicting_evidence")
        records = [
            NormalizedEvidence(
                **{**r.__dict__, "quality_flags": list(r.quality_flags) + ["conflict_detected"]}
            )
            for r in records
        ]

    if not browser_collected:
        overall_flags.append("no_browser_signal")

    independent_count = sum(1 for r in records if r.is_independent)
    if independent_count == 0 and records:
        overall_flags.append("no_independent_source")

    sufficient = len(records) >= min_evidence_items
    if not sufficient:
        overall_flags.append("insufficient_evidence")

    return EvidenceQualityReport(
        records=tuple(records),
        sufficient_evidence=sufficient,
        independent_count=independent_count,
        browser_collected=browser_collected,
        has_conflicts=has_conflicts,
        quality_flags=tuple(dict.fromkeys(overall_flags)),
    )
