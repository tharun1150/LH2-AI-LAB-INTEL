import re
from dataclasses import dataclass
from typing import Optional
from urllib.parse import urlsplit


@dataclass(frozen=True)
class BrowserVerificationResult:
    requested_url: str
    final_url: str
    title: str
    text_excerpt: str
    status: str  # completed | failed
    collection_method: str = "playwright"
    error: Optional[str] = None


def _select_browser_target_url(homepage_url: str) -> str:
    """Choose a distinct public showcase/enterprise URL when appropriate, else homepage."""
    parsed = urlsplit(homepage_url)
    if not parsed.path or parsed.path == "/":
        return homepage_url
    return homepage_url


async def run_browser_verification(
    url: str,
    *,
    max_chars: int = 4000,
    timeout_ms: int = 20000,
) -> BrowserVerificationResult:
    """Signal S3: Genuine Playwright browser verification ONLY (no HTTPX fallback!).

    If Playwright cannot launch or load the public page, reports status='failed'
    honestly so HTTPX content is never mislabeled as browser automation.
    """
    target_url = _select_browser_target_url(url)
    try:
        from playwright.async_api import async_playwright

        async with async_playwright() as p:
            browser = await p.chromium.launch(
                headless=True,
                args=["--no-sandbox", "--disable-dev-shm-usage", "--single-process"],
            )
            try:
                context = await browser.new_context()
                try:
                    page = await context.new_page()
                    await page.goto(target_url, wait_until="domcontentloaded", timeout=timeout_ms)
                    title = (await page.title() or "").strip()
                    body_text = await page.inner_text("body")
                    final_url = page.url or target_url
                finally:
                    await context.close()
            finally:
                await browser.close()

        collapsed = re.sub(r"\s+", " ", body_text or "").strip()
        if not collapsed and not title:
            return BrowserVerificationResult(
                requested_url=target_url,
                final_url=final_url,
                title="",
                text_excerpt="",
                status="failed",
                collection_method="playwright",
                error="Playwright loaded empty rendered DOM",
            )
        return BrowserVerificationResult(
            requested_url=target_url,
            final_url=final_url,
            title=title[:500],
            text_excerpt=collapsed[:max_chars],
            status="completed",
            collection_method="playwright",
        )
    except Exception as exc:
        return BrowserVerificationResult(
            requested_url=target_url,
            final_url=target_url,
            title="",
            text_excerpt="",
            status="failed",
            collection_method="playwright",
            error=f"{exc.__class__.__name__}: {exc}"[:500],
        )
