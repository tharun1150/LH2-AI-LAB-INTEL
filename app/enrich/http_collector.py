import re
import time
from dataclasses import dataclass
from typing import Optional
from urllib.parse import urljoin, urlsplit

import httpx
from bs4 import BeautifulSoup

from app.enrich.collector_runtime import (
    AdaptiveConcurrencyController,
    CachedHttpPage,
    DomainCache,
    PerDomainLimiter,
    domain_of_url,
)

BOUNDED_SUBPATHS = (
    "/about",
    "/enterprise",
    "/solutions",
    "/products",
    "/customers",
    "/careers",
)


@dataclass(frozen=True)
class HttpPageObservation:
    requested_url: str
    final_url: str
    canonical_url: str
    page_title: str
    text_excerpt: str
    source_type: str  # official_website | careers_page
    collection_method: str = "httpx"
    from_cache: bool = False


@dataclass(frozen=True)
class HttpCollectionResult:
    pages: tuple[HttpPageObservation, ...]
    status: str  # completed | failed
    error: Optional[str] = None


def parse_html_with_bs4(html: str, *, base_url: str, max_chars: int = 4000) -> tuple[str, str, str]:
    """Extract page title, canonical URL, and clean main text using BeautifulSoup."""
    soup = BeautifulSoup(html, "html.parser")
    for tag in soup(["script", "style", "noscript", "svg", "nav", "footer", "aside"]):
        tag.decompose()
    # Drop boilerplate headers only when <main> exists so thin pages keep titles/hero text.
    if soup.find("main") is not None:
        for hdr in soup.find_all("header"):
            if hdr.find_parent("main") is None:
                hdr.decompose()

    title = ""
    if soup.title and soup.title.string:
        title = re.sub(r"\s+", " ", soup.title.string).strip()

    canonical = base_url
    canon_tag = soup.find("link", rel=lambda v: v and "canonical" in v)
    if canon_tag and canon_tag.get("href"):
        canonical = urljoin(base_url, str(canon_tag["href"]).strip())

    body = soup.find("main") or soup.body or soup
    text = re.sub(r"\s+", " ", body.get_text(" ", strip=True)).strip()
    return title[:500], canonical, text[:max_chars]


async def collect_official_website_http(
    homepage_url: str,
    *,
    max_pages: int = 4,
    max_chars_per_page: int = 4000,
    timeout_seconds: float = 15.0,
    cache: Optional[DomainCache] = None,
    domain_limiter: Optional[PerDomainLimiter] = None,
    adaptive_limiter: Optional[AdaptiveConcurrencyController] = None,
) -> HttpCollectionResult:
    """Signal S1: Collect bounded public official website pages with optional cache and adaptive limits."""
    observations: list[HttpPageObservation] = []
    seen_final_urls: set[str] = set()
    parsed = urlsplit(homepage_url)
    root = f"{parsed.scheme}://{parsed.netloc}"

    candidate_urls = [homepage_url] + [f"{root}{path}" for path in BOUNDED_SUBPATHS]
    errors: list[str] = []

    try:
        async with httpx.AsyncClient(
            follow_redirects=True,
            timeout=timeout_seconds,
            headers={"User-Agent": "LH2-AI-Lab-Intel/1.0"},
        ) as client:
            for candidate in candidate_urls:
                if len(observations) >= max_pages:
                    break
                if cache is not None:
                    cached = cache.get(candidate)
                    if cached is not None:
                        if cached.final_url not in seen_final_urls:
                            seen_final_urls.add(cached.final_url)
                            observations.append(
                                HttpPageObservation(
                                    requested_url=candidate,
                                    final_url=cached.final_url,
                                    canonical_url=cached.canonical_url,
                                    page_title=cached.page_title,
                                    text_excerpt=cached.text_excerpt,
                                    source_type=cached.source_type,
                                    collection_method="httpx",
                                    from_cache=True,
                                )
                            )
                        continue
                try:
                    if adaptive_limiter is not None and domain_limiter is not None:
                        async with adaptive_limiter.slot():
                            async with domain_limiter.slot(candidate):
                                resp = await client.get(candidate)
                    elif domain_limiter is not None:
                        async with domain_limiter.slot(candidate):
                            resp = await client.get(candidate)
                    elif adaptive_limiter is not None:
                        async with adaptive_limiter.slot():
                            resp = await client.get(candidate)
                    else:
                        resp = await client.get(candidate)

                    if resp.status_code == 429:
                        if domain_limiter is not None:
                            domain_limiter.record_throttle(domain_of_url(candidate), cooldown_seconds=15.0)
                        if adaptive_limiter is not None:
                            await adaptive_limiter.record_throttle()
                        errors.append(f"{candidate}:HTTP429")
                        continue
                    if resp.status_code >= 400:
                        continue
                    content_type = (resp.headers.get("content-type") or "").lower()
                    if content_type and "html" not in content_type and "xml" not in content_type:
                        continue
                    if adaptive_limiter is not None:
                        await adaptive_limiter.record_success()

                    final_url = str(resp.url)
                    if final_url in seen_final_urls:
                        continue
                    seen_final_urls.add(final_url)
                    title, canonical, excerpt = parse_html_with_bs4(
                        resp.text, base_url=final_url, max_chars=max_chars_per_page
                    )
                    if not excerpt and not title:
                        continue
                    source_type = (
                        "careers_page"
                        if "/careers" in final_url.lower() or "/jobs" in final_url.lower()
                        else "official_website"
                    )
                    if cache is not None:
                        cache.set(
                            candidate,
                            CachedHttpPage(
                                final_url=final_url,
                                canonical_url=canonical,
                                page_title=title,
                                text_excerpt=excerpt,
                                source_type=source_type,
                                cached_at=time.monotonic(),
                            ),
                        )
                    observations.append(
                        HttpPageObservation(
                            requested_url=candidate,
                            final_url=final_url,
                            canonical_url=canonical,
                            page_title=title,
                            text_excerpt=excerpt,
                            source_type=source_type,
                            collection_method="httpx",
                        )
                    )
                except httpx.TimeoutException:
                    if adaptive_limiter is not None:
                        await adaptive_limiter.record_throttle()
                    errors.append(f"{candidate}:Timeout")
                except Exception as exc:
                    errors.append(f"{candidate}:{exc.__class__.__name__}")
    except Exception as exc:
        return HttpCollectionResult(pages=(), status="failed", error=str(exc))

    if not observations:
        return HttpCollectionResult(
            pages=(),
            status="failed",
            error="; ".join(errors[:3]) or "No readable official website pages retrieved",
        )
    return HttpCollectionResult(pages=tuple(observations), status="completed")
