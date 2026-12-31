import hashlib
import re
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from typing import Optional
from urllib.parse import quote_plus

import httpx

from app.enrich.http_collector import parse_html_with_bs4

PRESS_WIRE_DOMAINS = (
    "prnewswire.com",
    "businesswire.com",
    "globenewswire.com",
    "accesswire.com",
    "einpresswire.com",
)


@dataclass(frozen=True)
class NewsItem:
    title: str
    url: str
    canonical_url: str
    published_at: str
    source: str
    excerpt: str = ""
    origin_group: str = ""

    def to_dict(self) -> dict[str, str]:
        return {
            "title": self.title,
            "url": self.url,
            "canonical_url": self.canonical_url,
            "published_at": self.published_at,
            "source": self.source,
            "excerpt": self.excerpt,
            "origin_group": self.origin_group,
        }


def compute_origin_group(title: str, source: str, canonical_url: str) -> str:
    """Group syndicated or repeated press releases under one underlying origin identifier."""
    # Strip trailing publisher attribution like " - TechCrunch" from RSS headlines.
    base_title = re.sub(r"\s+[-|–]\s+[^-|–]+$", "", title).strip().lower()
    base_title = re.sub(r"[^a-z0-9\s]", "", base_title)
    base_title = re.sub(r"\s+", " ", base_title).strip()
    key = base_title or canonical_url.lower()
    return hashlib.sha256(key.encode("utf-8")).hexdigest()[:16]


async def _fetch_article_excerpt(
    client: httpx.AsyncClient, url: str, *, max_chars: int = 1200
) -> tuple[str, str]:
    try:
        resp = await client.get(url)
        if resp.status_code >= 400:
            return url, ""
        content_type = (resp.headers.get("content-type") or "").lower()
        if content_type and "html" not in content_type and "xml" not in content_type:
            return url, ""
        final_url = str(resp.url)
        _, canonical, excerpt = parse_html_with_bs4(
            resp.text, base_url=final_url, max_chars=max_chars
        )
        return canonical or final_url, excerpt
    except Exception:
        return url, ""


async def fetch_company_news(
    company_name: str,
    *,
    max_items: int = 5,
    timeout_seconds: float = 12.0,
    fetch_articles: bool = True,
) -> list[NewsItem]:
    """Signal S2: Discover public news via RSS and attempt underlying article retrieval."""
    query = quote_plus(f'"{company_name}" AI')
    rss_url = f"https://news.google.com/rss/search?q={query}&hl=en-US&gl=US&ceid=US:en"

    try:
        async with httpx.AsyncClient(
            follow_redirects=True,
            timeout=timeout_seconds,
            headers={"User-Agent": "LH2-AI-Lab-Intel/1.0"},
        ) as client:
            resp = await client.get(rss_url)
            resp.raise_for_status()
            root = ET.fromstring(resp.text)

            items: list[NewsItem] = []
            for elem in root.findall("./channel/item")[:max_items]:
                title = (elem.findtext("title") or "").strip()
                link = (elem.findtext("link") or "").strip()
                pub_date = (elem.findtext("pubDate") or "").strip()
                source_el = elem.find("source")
                source = (source_el.text or "").strip() if source_el is not None else ""
                if not title or not link:
                    continue
                canonical_url = link
                excerpt = ""
                if fetch_articles:
                    canonical_url, excerpt = await _fetch_article_excerpt(client, link)
                origin = compute_origin_group(title, source, canonical_url)
                items.append(
                    NewsItem(
                        title=title,
                        url=link,
                        canonical_url=canonical_url,
                        published_at=pub_date,
                        source=source,
                        excerpt=excerpt,
                        origin_group=origin,
                    )
                )
            return items
    except Exception:
        return []
