import asyncio
import re
import time
from dataclasses import dataclass
from typing import Optional
from urllib.parse import urljoin, urlsplit

import httpx
from bs4 import BeautifulSoup

from app.database.base import sanitize_pg_text
from app.enrich.collector_runtime import (
    AdaptiveConcurrencyController,
    CachedHttpPage,
    DomainCache,
    PerDomainLimiter,
    domain_of_url,
)
from app.enrich.url_safety import is_safe_public_http_url

BOUNDED_SUBPATHS = (
    "/about",
    "/enterprise",
    "/solutions",
    "/products",
    "/customers",
    "/careers",
)


async def _safe_get(
    client: httpx.AsyncClient, url: str, *, max_redirects: int = 5
) -> httpx.Response:
    current_url = url
    for redirect_count in range(max_redirects + 1):
        if not await is_safe_public_http_url(current_url):
            raise ValueError("Unsafe URL or redirect target blocked")
        response = await client.get(current_url, follow_redirects=False)
        if response.status_code not in {301, 302, 303, 307, 308}:
            return response
        location = response.headers.get("location")
        if not location:
            return response
        await response.aclose()
        if redirect_count >= max_redirects:
            raise ValueError("Redirect limit exceeded")
        current_url = urljoin(current_url, location)
    raise ValueError("Redirect limit exceeded")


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
    return (
        sanitize_pg_text(title[:500]),
        sanitize_pg_text(canonical),
        sanitize_pg_text(text[:max_chars]),
    )


async def collect_official_website_http(
    homepage_url: str,
    *,
    max_pages: int = 4,
    max_chars_per_page: int = 4000,
    timeout_seconds: float = 8.0,
    cache: Optional[DomainCache] = None,
    domain_limiter: Optional[PerDomainLimiter] = None,
    adaptive_limiter: Optional[AdaptiveConcurrencyController] = None,
) -> HttpCollectionResult:
    """Signal S1: Fetch homepage first, then bounded subpaths concurrently with per-domain throttling."""
    observations: list[HttpPageObservation] = []
    seen_final_urls: set[str] = set()
    parsed = urlsplit(homepage_url)
    root = f"{parsed.scheme}://{parsed.netloc}"
    errors: list[str] = []

    async def _fetch_candidate(
        client: httpx.AsyncClient, candidate: str
    ) -> Optional[HttpPageObservation]:
        if not await is_safe_public_http_url(candidate):
            errors.append(f"{candidate}:UnsafeURL")
            return None
        if cache is not None:
            cached = cache.get(candidate)
            if cached is not None:
                return HttpPageObservation(
                    requested_url=candidate,
                    final_url=cached.final_url,
                    canonical_url=cached.canonical_url,
                    page_title=cached.page_title,
                    text_excerpt=cached.text_excerpt,
                    source_type=cached.source_type,
                    collection_method="httpx",
                    from_cache=True,
                )
        try:
            if adaptive_limiter is not None and domain_limiter is not None:
                async with adaptive_limiter.slot():
                    async with domain_limiter.slot(candidate):
                        resp = await _safe_get(client, candidate)
            elif domain_limiter is not None:
                async with domain_limiter.slot(candidate):
                    resp = await _safe_get(client, candidate)
            elif adaptive_limiter is not None:
                async with adaptive_limiter.slot():
                    resp = await _safe_get(client, candidate)
            else:
                resp = await _safe_get(client, candidate)

            if resp.status_code == 429:
                # Throttle only this offending domain rather than stalling unrelated companies globally.
                if domain_limiter is not None:
                    domain_limiter.record_throttle(domain_of_url(candidate), cooldown_seconds=15.0)
                errors.append(f"{candidate}:HTTP429")
                return None
            if resp.status_code >= 400:
                return None
            content_type = (resp.headers.get("content-type") or "").lower()
            if content_type and "html" not in content_type and "xml" not in content_type:
                return None
            if adaptive_limiter is not None:
                await adaptive_limiter.record_success()

            final_url = str(resp.url)
            title, canonical, excerpt = parse_html_with_bs4(
                resp.text, base_url=final_url, max_chars=max_chars_per_page
            )
            if not excerpt and not title:
                return None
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
            return HttpPageObservation(
                requested_url=candidate,
                final_url=final_url,
                canonical_url=canonical,
                page_title=title,
                text_excerpt=excerpt,
                source_type=source_type,
                collection_method="httpx",
            )
        except httpx.TimeoutException:
            if domain_limiter is not None:
                domain_limiter.record_throttle(domain_of_url(candidate), cooldown_seconds=10.0)
            errors.append(f"{candidate}:Timeout")
            return None
        except Exception as exc:
            errors.append(f"{candidate}:{exc.__class__.__name__}")
            return None

    try:
        async with httpx.AsyncClient(
            follow_redirects=False,
            timeout=timeout_seconds,
            headers={"User-Agent": "LH2-AI-Lab-Intel/1.0"},
        ) as client:
            home_obs = await _fetch_candidate(client, homepage_url)
            if home_obs is not None:
                seen_final_urls.add(home_obs.final_url)
                observations.append(home_obs)

            if len(observations) < max_pages:
                subpath_urls = [f"{root}{path}" for path in BOUNDED_SUBPATHS]
                sub_results = await asyncio.gather(
                    *(_fetch_candidate(client, u) for u in subpath_urls),
                    return_exceptions=False,
                )
                for obs in sub_results:
                    if len(observations) >= max_pages:
                        break
                    if obs is None or obs.final_url in seen_final_urls:
                        continue
                    seen_final_urls.add(obs.final_url)
                    observations.append(obs)
    except Exception as exc:
        return HttpCollectionResult(pages=(), status="failed", error=str(exc))

    if not observations:
        return HttpCollectionResult(
            pages=(),
            status="failed",
            error="; ".join(errors[:3]) or "No readable official website pages retrieved",
        )
    return HttpCollectionResult(pages=tuple(observations), status="completed")
