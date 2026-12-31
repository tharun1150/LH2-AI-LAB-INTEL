import asyncio
import re
from dataclasses import dataclass
from typing import Any, Optional
from urllib.parse import urljoin, urlsplit

from app.database.base import sanitize_pg_text
from app.enrich.collector_runtime import domain_of_url
from app.enrich.url_safety import is_safe_public_http_url

_DEEP_LINK_TOKENS = ("/products", "/product", "/solutions", "/enterprise", "/platform", "/about")
_BLOCKED_RESOURCE_TYPES = {"image", "media", "font", "stylesheet"}
_BLOCKED_MARKERS = (
    "verify you are human",
    "cf-challenge",
    "attention required! | cloudflare",
    "just a moment...",
    "enable javascript and cookies to continue",
    "access denied",
    "checking your browser before accessing",
)


def _detect_blocked_reason(status_code: Optional[int], title: str, body_text: str) -> Optional[str]:
    if status_code in {403, 429}:
        return f"Blocked HTTP {status_code} by target site"
    combined = f"{title} {body_text[:1200]}".lower()
    for marker in _BLOCKED_MARKERS:
        if marker in combined:
            return f"Blocked by anti-bot challenge ({marker})"
    return None


async def _abort_heavy_assets(route: Any) -> None:
    if route.request.resource_type in _BLOCKED_RESOURCE_TYPES:
        await route.abort()
    else:
        await route.continue_()


async def _allow_safe_browser_request(route: Any) -> None:
    if route.request.resource_type in _BLOCKED_RESOURCE_TYPES:
        await route.abort()
    elif await is_safe_public_http_url(route.request.url):
        await route.continue_()
    else:
        await route.abort()


@dataclass(frozen=True)
class BrowserVerificationResult:
    requested_url: str
    final_url: str
    title: str
    text_excerpt: str
    status: str  # completed | failed
    collection_method: str = "playwright"
    depth: str = "lightweight"  # lightweight | deep
    error: Optional[str] = None


def _select_browser_target_url(homepage_url: str) -> str:
    parsed = urlsplit(homepage_url)
    if not parsed.path or parsed.path == "/":
        return homepage_url
    return homepage_url


def pick_deep_browser_link(homepage_url: str, hrefs: list[str]) -> Optional[str]:
    """Select one same-domain product/about/solutions link for conditional deep crawling."""
    base_domain = domain_of_url(homepage_url)
    base_norm = homepage_url.rstrip("/").lower()
    for token in _DEEP_LINK_TOKENS:
        for raw_href in hrefs:
            if not raw_href or raw_href.startswith(("#", "mailto:", "tel:", "javascript:")):
                continue
            resolved = urljoin(homepage_url, raw_href.strip())
            parsed = urlsplit(resolved)
            if parsed.scheme not in {"http", "https"}:
                continue
            if domain_of_url(resolved) != base_domain:
                continue
            if resolved.rstrip("/").lower() == base_norm:
                continue
            if token in parsed.path.lower():
                return resolved
    return None


class SharedBrowserPool:
    """Reuses a single Chromium process with isolated BrowserContexts and bounded concurrency."""

    def __init__(self, *, max_concurrent_pages: int = 5) -> None:
        self._max_concurrent_pages = max(1, max_concurrent_pages)
        self._sem = asyncio.Semaphore(self._max_concurrent_pages)
        self._pw: Any = None
        self._browser: Any = None
        self._start_lock = asyncio.Lock()

    async def __aenter__(self) -> "SharedBrowserPool":
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.close()

    async def _ensure_browser(self) -> Any:
        if self._browser is not None:
            return self._browser
        async with self._start_lock:
            if self._browser is None:
                from playwright.async_api import async_playwright

                self._pw = await async_playwright().start()
                self._browser = await self._pw.chromium.launch(
                    headless=True,
                    args=["--no-sandbox", "--disable-dev-shm-usage"],
                )
        return self._browser

    async def close(self) -> None:
        if self._browser is not None:
            try:
                await self._browser.close()
            finally:
                self._browser = None
        if self._pw is not None:
            try:
                await self._pw.stop()
            finally:
                self._pw = None

    async def verify_url(
        self,
        url: str,
        *,
        max_chars: int = 4000,
        timeout_ms: int = 15000,
        deep_if_thin: bool = True,
        thin_threshold_chars: int = 200,
        force_deep: bool = False,
    ) -> BrowserVerificationResult:
        """Two-level Playwright check: lightweight homepage first, conditional deep subpage only if needed."""
        target_url = _select_browser_target_url(url)
        if not await is_safe_public_http_url(target_url):
            return BrowserVerificationResult(
                requested_url=target_url,
                final_url=target_url,
                title="",
                text_excerpt="",
                status="blocked",
                collection_method="playwright",
                error="Unsafe URL or redirect target blocked",
            )
        async with self._sem:
            try:
                browser = await self._ensure_browser()
                context = await browser.new_context()
                try:
                    page = await context.new_page()
                    await page.route("**/*", _allow_safe_browser_request)
                    nav_resp = await page.goto(target_url, wait_until="domcontentloaded", timeout=timeout_ms)
                    nav_status = nav_resp.status if nav_resp is not None else None
                    title = (await page.title() or "").strip()
                    body_text = await page.inner_text("body")
                    final_url = page.url or target_url
                    collapsed = re.sub(r"\s+", " ", body_text or "").strip()
                    depth = "lightweight"
                    blocked_reason = _detect_blocked_reason(nav_status, title, collapsed)
                    if blocked_reason is not None:
                        return BrowserVerificationResult(
                            requested_url=target_url,
                            final_url=sanitize_pg_text(final_url),
                            title=sanitize_pg_text(title[:500]),
                            text_excerpt="",
                            status="blocked",
                            collection_method="playwright",
                            depth=depth,
                            error=blocked_reason,
                        )

                    if force_deep or (deep_if_thin and len(collapsed) < thin_threshold_chars):
                        hrefs = await page.eval_on_selector_all(
                            "a[href]", "els => els.map(e => e.getAttribute('href') || '')"
                        )
                        deep_url = pick_deep_browser_link(final_url, list(hrefs or []))
                        if deep_url:
                            try:
                                await page.goto(deep_url, wait_until="domcontentloaded", timeout=timeout_ms)
                                deep_title = (await page.title() or "").strip()
                                deep_text = re.sub(
                                    r"\s+", " ", (await page.inner_text("body")) or ""
                                ).strip()
                                if deep_text:
                                    collapsed = f"{collapsed} | [{deep_title}] {deep_text}".strip(" |")
                                    final_url = page.url or deep_url
                                    title = title or deep_title
                                    depth = "deep"
                            except Exception:
                                pass
                finally:
                    await context.close()

                if not collapsed and not title:
                    return BrowserVerificationResult(
                        requested_url=target_url,
                        final_url=final_url,
                        title="",
                        text_excerpt="",
                        status="failed",
                        collection_method="playwright",
                        depth=depth,
                        error="Playwright loaded empty rendered DOM",
                    )
                return BrowserVerificationResult(
                    requested_url=target_url,
                    final_url=sanitize_pg_text(final_url),
                    title=sanitize_pg_text(title[:500]),
                    text_excerpt=sanitize_pg_text(collapsed[:max_chars]),
                    status="completed",
                    collection_method="playwright",
                    depth=depth,
                )
            except Exception as exc:
                return BrowserVerificationResult(
                    requested_url=target_url,
                    final_url=target_url,
                    title="",
                    text_excerpt="",
                    status="failed",
                    collection_method="playwright",
                    depth="lightweight",
                    error=sanitize_pg_text(f"{exc.__class__.__name__}: {exc}"[:500]),
                )


async def run_browser_verification(
    url: str,
    *,
    max_chars: int = 4000,
    timeout_ms: int = 15000,
    pool: Optional[SharedBrowserPool] = None,
    deep_if_thin: bool = True,
    force_deep: bool = False,
) -> BrowserVerificationResult:
    """Signal S3: Genuine Playwright browser verification ONLY (no HTTPX fallback!)."""
    if pool is not None:
        return await pool.verify_url(
            url,
            max_chars=max_chars,
            timeout_ms=timeout_ms,
            deep_if_thin=deep_if_thin,
            force_deep=force_deep,
        )
    async with SharedBrowserPool(max_concurrent_pages=1) as ephemeral_pool:
        return await ephemeral_pool.verify_url(
            url,
            max_chars=max_chars,
            timeout_ms=timeout_ms,
            deep_if_thin=deep_if_thin,
            force_deep=force_deep,
        )
