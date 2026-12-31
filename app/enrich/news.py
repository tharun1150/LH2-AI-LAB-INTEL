import asyncio
import hashlib
import re
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from typing import Optional
from urllib.parse import quote_plus

import httpx

from app.enrich.http_collector import _safe_get, parse_html_with_bs4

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
        # RSS links are third-party input. Revalidate the destination and every
        # redirect before fetching article content to prevent SSRF.
        resp = await _safe_get(client, url)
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


def build_news_queries(
    company_name: str,
    topic_keywords: Optional[tuple[str, ...]] = None,
) -> list[str]:
    """Build topic-focused RSS query from requirements, with a broad company-only fallback."""
    queries: list[str] = []
    if topic_keywords:
        top = [kw.strip() for kw in topic_keywords if kw and kw.strip()][:2]
        if len(top) == 2:
            queries.append(f'"{company_name}" ({top[0]} OR {top[1]})')
        elif len(top) == 1:
            queries.append(f'"{company_name}" {top[0]}')
    queries.append(f'"{company_name}"')
    return queries


async def fetch_company_news(
    company_name: str,
    *,
    max_items: int = 5,
    timeout_seconds: float = 6.5,
    fetch_articles: bool = True,
    topic_keywords: Optional[tuple[str, ...]] = None,
) -> list[NewsItem]:
    """Signal S2: Discover public news via RSS using requirements keywords + parallel article fetches."""
    try:
        timeout_cfg = httpx.Timeout(timeout_seconds, connect=3.5, write=5.0, pool=5.0)
        async with httpx.AsyncClient(
            follow_redirects=False,
            timeout=timeout_cfg,
            headers={"User-Agent": "LH2-AI-Lab-Intel/1.0"},
        ) as client:
            raw_elems: list[ET.Element] = []
            for raw_query in build_news_queries(company_name, topic_keywords):
                query = quote_plus(raw_query)
                rss_url = f"https://news.google.com/rss/search?q={query}&hl=en-US&gl=US&ceid=US:en"
                resp = await _safe_get(client, rss_url)
                resp.raise_for_status()
                root = ET.fromstring(resp.text)
                raw_elems = root.findall("./channel/item")[:max_items]
                if raw_elems:
                    break

            parsed_entries: list[tuple[str, str, str, str]] = []
            for elem in raw_elems:
                title = (elem.findtext("title") or "").strip()
                link = (elem.findtext("link") or "").strip()
                pub_date = (elem.findtext("pubDate") or "").strip()
                source_el = elem.find("source")
                source = (source_el.text or "").strip() if source_el is not None else ""
                if title and link:
                    parsed_entries.append((title, link, pub_date, source))

            if fetch_articles and parsed_entries:
                fetch_count = min(3, len(parsed_entries))
                fetched = await asyncio.gather(
                    *(
                        _fetch_article_excerpt(client, link)
                        for _, link, _, _ in parsed_entries[:fetch_count]
                    ),
                    return_exceptions=True,
                )
                article_results = list(fetched) + [
                    (link, "") for _, link, _, _ in parsed_entries[fetch_count:]
                ]
            else:
                article_results = [(link, "") for _, link, _, _ in parsed_entries]

            items: list[NewsItem] = []
            for (title, link, pub_date, source), art_res in zip(parsed_entries, article_results):
                if isinstance(art_res, Exception):
                    canonical_url, excerpt = link, ""
                else:
                    canonical_url, excerpt = art_res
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
