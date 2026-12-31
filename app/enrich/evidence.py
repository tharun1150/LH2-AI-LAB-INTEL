import hashlib
import re
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from typing import Any, Optional
from urllib.parse import urlsplit

from app.core.target_profile import TargetProfile, get_target_profile
from app.enrich.news import PRESS_WIRE_DOMAINS, compute_origin_group
from app.modules.ingestion.services.normalisation_service import extract_domain

_NEGATIVE_AI_PHRASES = (
    "not an ai company",
    "no ai product",
    "unrelated to ai",
    "exited ai",
)


@dataclass(frozen=True)
class NormalizedEvidence:
    source_url: str
    canonical_url: str
    source_domain: str
    publisher_name: str
    origin_group: str
    page_title: str
    source_type: str  # official_website | careers_page | independent_news | press_release | other
    collection_method: str  # playwright | httpx | rss | manual
    signal_type: str
    normalized_claim: str
    source_excerpt: str
    raw_content_reference: Optional[str]
    content_hash: str
    is_independent: bool
    relevance_score: float
    verification_status: str  # verified | weak | rejected
    criterion_tags: list[str] = field(default_factory=list)
    quality_flags: list[str] = field(default_factory=list)
    published_at: Optional[datetime] = None


@dataclass(frozen=True)
class EvidenceQualityReport:
    records: tuple[NormalizedEvidence, ...]
    sufficient_evidence: bool
    independent_origin_count: int
    criteria_covered: tuple[str, ...]
    browser_verified: bool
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


def _domain_of(url: str) -> str:
    extracted = extract_domain(url)
    if extracted:
        return extracted
    host = urlsplit(url).hostname
    return (host or "unknown").lower()


def _match_criteria(text: str, profile: TargetProfile) -> tuple[list[str], float]:
    lower = text.lower()
    matched_tags: list[str] = []
    total_hits = 0
    for criterion in profile.criteria:
        hits = sum(1 for kw in criterion.keywords if kw in lower)
        if hits > 0:
            matched_tags.append(criterion.key)
            total_hits += hits

    custom_hits = sum(1 for kw in profile.custom_keywords if kw in lower)
    if custom_hits >= 2 or (custom_hits >= 1 and not matched_tags):
        matched_tags.append("custom_requirements")
        total_hits += custom_hits

    if not profile.criteria:
        return [], 0.0
    coverage_ratio = len([t for t in matched_tags if t != "custom_requirements"]) / len(profile.criteria)
    if custom_hits >= 2 and coverage_ratio < 0.25:
        coverage_ratio = 0.25
    keyword_bonus = min(0.3, total_hits * 0.05)
    score = round(min(1.0, coverage_ratio * 0.7 + keyword_bonus), 3)
    return matched_tags, score


def _classify_independence(
    *,
    source_domain: str,
    company_domain: Optional[str],
    source_type: str,
    publisher_name: str,
    claim: str,
) -> bool:
    if source_type in {"official_website", "careers_page", "press_release"}:
        return False
    if any(wire in source_domain for wire in PRESS_WIRE_DOMAINS):
        return False
    if "press release" in claim.lower() or "business wire" in publisher_name.lower() or "pr newswire" in publisher_name.lower():
        return False
    if not company_domain:
        return True
    s = source_domain.lower()
    c = company_domain.lower()
    return not (s == c or s.endswith(f".{c}"))


def _max_age_days_for_source_type(source_type: str, profile: TargetProfile) -> int:
    rules = profile.freshness_rules
    if source_type == "official_website":
        return rules.official_website_max_days
    if source_type == "careers_page":
        return rules.careers_page_max_days
    if source_type == "press_release":
        return rules.press_release_max_days
    return rules.independent_news_max_days


def normalize_and_validate_evidence(
    *,
    company_name: str,
    website: str,
    evidence_snapshot: dict[str, Any],
    profile: Optional[TargetProfile] = None,
) -> EvidenceQualityReport:
    """Normalize S1 (HTTP), S2 (External), S3 (Playwright), group origins, and gate sufficiency."""
    active_profile = profile or get_target_profile(1)
    company_domain = extract_domain(website) or "unknown"
    now = datetime.now(timezone.utc)

    deduped: dict[str, NormalizedEvidence] = {}
    overall_flags: list[str] = []
    browser_verified = False

    # Signal S1: Official website HTTPX + BeautifulSoup pages
    http_block = evidence_snapshot.get("http") or {}
    http_pages = http_block.get("pages") or []
    # Backward compatibility with single-page "website" dict in legacy test fixtures
    if not http_pages and (evidence_snapshot.get("website") or {}).get("text_excerpt"):
        legacy_site = evidence_snapshot["website"]
        if str(legacy_site.get("fetcher") or "").lower() != "playwright":
            http_pages = [
                {
                    "final_url": legacy_site.get("final_url") or legacy_site.get("requested_url") or website,
                    "canonical_url": legacy_site.get("final_url") or website,
                    "page_title": legacy_site.get("title") or "",
                    "text_excerpt": legacy_site.get("text_excerpt") or "",
                    "source_type": "official_website",
                    "collection_method": "httpx",
                }
            ]

    for page in http_pages:
        excerpt = re.sub(r"\s+", " ", str(page.get("text_excerpt") or "")).strip()
        title = re.sub(r"\s+", " ", str(page.get("page_title") or "")).strip()
        url = str(page.get("final_url") or website).strip()
        canonical = str(page.get("canonical_url") or url).strip()
        source_type = str(page.get("source_type") or "official_website")
        if not excerpt and not title:
            continue
        claim = f"{title}: {excerpt[:600]}".strip(": ")
        s_domain = _domain_of(url)
        tags, rel_score = _match_criteria(f"{title} {excerpt}", active_profile)
        flags: list[str] = []
        if len(excerpt) < 50:
            flags.append("thin_content")
        verification = "verified" if (len(excerpt) >= 50 and rel_score > 0) else "weak"
        signal_type = "hiring_signal" if source_type == "careers_page" else "official_product_claim"
        c_hash = _compute_content_hash(canonical, signal_type, claim)
        deduped.setdefault(
            c_hash,
            NormalizedEvidence(
                source_url=url,
                canonical_url=canonical,
                source_domain=s_domain,
                publisher_name=company_name,
                origin_group=f"official:{company_domain}",
                page_title=title[:500],
                source_type=source_type,
                collection_method="httpx",
                signal_type=signal_type,
                normalized_claim=claim,
                source_excerpt=excerpt[:1500],
                raw_content_reference=url,
                content_hash=c_hash,
                is_independent=False,
                relevance_score=rel_score,
                verification_status=verification,
                criterion_tags=tags,
                quality_flags=flags,
                published_at=None,
            ),
        )

    # Signal S3: Genuine Playwright browser verification (NEVER HTTPX!)
    browser_block = evidence_snapshot.get("browser") or {}
    if not browser_block and (evidence_snapshot.get("website") or {}).get("fetcher") == "playwright":
        legacy_pw = evidence_snapshot["website"]
        browser_block = {
            "status": "completed",
            "final_url": legacy_pw.get("final_url") or website,
            "title": legacy_pw.get("title") or "",
            "text_excerpt": legacy_pw.get("text_excerpt") or "",
            "collection_method": "playwright",
        }

    if (
        str(browser_block.get("status") or "").lower() == "completed"
        and str(browser_block.get("collection_method") or "").lower() == "playwright"
    ):
        b_excerpt = re.sub(r"\s+", " ", str(browser_block.get("text_excerpt") or "")).strip()
        b_title = re.sub(r"\s+", " ", str(browser_block.get("title") or "")).strip()
        b_url = str(browser_block.get("final_url") or website).strip()
        if b_excerpt or b_title:
            browser_verified = True
            claim = f"[Browser DOM] {b_title}: {b_excerpt[:600]}".strip(": ")
            tags, rel_score = _match_criteria(f"{b_title} {b_excerpt}", active_profile)
            flags = ["thin_content"] if len(b_excerpt) < 50 else []
            verification = "verified" if len(b_excerpt) >= 50 else "weak"
            c_hash = _compute_content_hash(b_url, "browser_rendered_dom", claim)
            deduped.setdefault(
                c_hash,
                NormalizedEvidence(
                    source_url=b_url,
                    canonical_url=b_url,
                    source_domain=_domain_of(b_url),
                    publisher_name=company_name,
                    origin_group=f"official:{company_domain}",
                    page_title=b_title[:500],
                    source_type="official_website",
                    collection_method="playwright",
                    signal_type="browser_rendered_dom",
                    normalized_claim=claim,
                    source_excerpt=b_excerpt[:1500],
                    raw_content_reference=b_url,
                    content_hash=c_hash,
                    is_independent=False,
                    relevance_score=rel_score,
                    verification_status=verification,
                    criterion_tags=tags,
                    quality_flags=flags,
                    published_at=None,
                ),
            )
    elif browser_block.get("error"):
        overall_flags.append("browser_verification_failed")

    # Signal S2: External market intelligence (news & articles)
    seen_origin_groups: set[str] = set()
    for item in evidence_snapshot.get("news") or []:
        title = re.sub(r"\s+", " ", str(item.get("title") or "")).strip()
        url = str(item.get("url") or "").strip()
        canonical = str(item.get("canonical_url") or url).strip()
        excerpt = re.sub(r"\s+", " ", str(item.get("excerpt") or "")).strip()
        if not title or not url:
            continue
        pub_dt = _parse_published_at(item.get("published_at"))
        publisher = str(item.get("source") or "").strip() or _domain_of(canonical)
        s_domain = _domain_of(canonical)
        is_press_wire = any(wire in s_domain for wire in PRESS_WIRE_DOMAINS)
        source_type = "press_release" if is_press_wire else "independent_news"
        indep = _classify_independence(
            source_domain=s_domain,
            company_domain=company_domain,
            source_type=source_type,
            publisher_name=publisher,
            claim=f"{title} {excerpt}",
        )
        if not indep and source_type == "independent_news":
            source_type = "press_release"

        origin = str(item.get("origin_group") or "") or compute_origin_group(
            title, publisher, canonical
        )
        flags = []
        if origin in seen_origin_groups:
            flags.append("syndicated_duplicate_origin")
        seen_origin_groups.add(origin)

        max_age = _max_age_days_for_source_type(source_type, active_profile)
        if pub_dt is not None and pub_dt < (now - timedelta(days=max_age)):
            flags.append("stale_for_criterion")

        claim = f"{title} ({publisher})" + (f" — {excerpt[:350]}" if excerpt else "")
        tags, rel_score = _match_criteria(f"{title} {excerpt}", active_profile)
        if "market_traction" not in tags:
            tags.append("market_traction")
        verification = "weak" if ("stale_for_criterion" in flags or not excerpt) else "verified"
        c_hash = _compute_content_hash(canonical, "news_mention", claim)
        deduped.setdefault(
            c_hash,
            NormalizedEvidence(
                source_url=url,
                canonical_url=canonical,
                source_domain=s_domain,
                publisher_name=publisher[:255],
                origin_group=origin,
                page_title=title[:500],
                source_type=source_type,
                collection_method="rss",
                signal_type="news_mention",
                normalized_claim=claim,
                source_excerpt=excerpt[:1500] or title,
                raw_content_reference=canonical,
                content_hash=c_hash,
                is_independent=indep,
                relevance_score=rel_score,
                verification_status=verification,
                criterion_tags=tags,
                quality_flags=flags,
                published_at=pub_dt,
            ),
        )

    records = list(deduped.values())

    # Conflict detection (preserve both sides and flag them)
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

    if not browser_verified:
        overall_flags.append("no_browser_signal")

    usable = [r for r in records if r.verification_status in {"verified", "weak"}]
    criteria_covered = tuple(
        sorted({tag for r in usable for tag in r.criterion_tags})
    )
    independent_origins = {r.origin_group for r in usable if r.is_independent}

    if not independent_origins and usable:
        overall_flags.append("no_independent_origin")

    sufficient = len(usable) >= 1 and len(criteria_covered) >= 1
    if not sufficient:
        overall_flags.append("insufficient_evidence")

    return EvidenceQualityReport(
        records=tuple(records),
        sufficient_evidence=sufficient,
        independent_origin_count=len(independent_origins),
        criteria_covered=criteria_covered,
        browser_verified=browser_verified,
        has_conflicts=has_conflicts,
        quality_flags=tuple(dict.fromkeys(overall_flags)),
    )
