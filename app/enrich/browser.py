import re
from dataclasses import dataclass
from typing import Optional

import httpx


@dataclass(frozen=True)
class WebsiteEvidence:
    requested_url: str
    final_url: str
    title: str
    text_excerpt: str
    fetcher: str  # playwright | httpx | error (never label httpx as playwright)
    error: Optional[str] = None


def _strip_html(html: str) -> tuple[str, str]:
    title_match = re.search(r"<title[^>]*>(.*?)</title>", html, flags=re.IGNORECASE | re.DOTALL)
    title = re.sub(r"\s+", " ", title_match.group(1)).strip() if title_match else ""
    cleaned = re.sub(
        r"<(script|style|noscript)[^>]*>.*?</\1>",
        " ",
        html,
        flags=re.IGNORECASE | re.DOTALL,
    )
    cleaned = re.sub(r"<[^>]+>", " ", cleaned)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    return title, cleaned


async def fetch_website_evidence(
    url: str,
    *,
    max_chars: int = 8000,
    timeout_ms: int = 20000,
) -> WebsiteEvidence:
    """Fetch public website text with Playwright Chromium, falling back explicitly to httpx."""
    try:
        from playwright.async_api import async_playwright

        async with async_playwright() as p:
            browser = await p.chromium.launch(
                headless=True,
                args=["--no-sandbox", "--disable-dev-shm-usage", "--single-process"],
            )
            try:
                page = await browser.new_page()
                await page.goto(url, wait_until="domcontentloaded", timeout=timeout_ms)
                title = (await page.title() or "").strip()
                body_text = await page.inner_text("body")
                final_url = page.url or url
            finally:
                await browser.close()

        collapsed = re.sub(r"\s+", " ", body_text or "").strip()
        return WebsiteEvidence(
            requested_url=url,
            final_url=final_url,
            title=title,
            text_excerpt=collapsed[:max_chars],
            fetcher="playwright",
        )
    except Exception as pw_exc:
        try:
            async with httpx.AsyncClient(
                follow_redirects=True,
                timeout=max(5.0, timeout_ms / 1000.0),
                headers={"User-Agent": "LH2-AI-Lab-Intel/1.0"},
            ) as client:
                resp = await client.get(url)
                resp.raise_for_status()
                title, text = _strip_html(resp.text)
                return WebsiteEvidence(
                    requested_url=url,
                    final_url=str(resp.url),
                    title=title,
                    text_excerpt=text[:max_chars],
                    fetcher="httpx",
                )
        except Exception as http_exc:
            return WebsiteEvidence(
                requested_url=url,
                final_url=url,
                title="",
                text_excerpt="",
                fetcher="error",
                error=f"playwright={pw_exc.__class__.__name__}; httpx={http_exc.__class__.__name__}",
            )
