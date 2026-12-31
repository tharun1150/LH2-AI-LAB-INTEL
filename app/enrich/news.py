import xml.etree.ElementTree as ET
from dataclasses import dataclass
from urllib.parse import quote_plus

import httpx


@dataclass(frozen=True)
class NewsItem:
    title: str
    url: str
    published_at: str
    source: str

    def to_dict(self) -> dict[str, str]:
        return {
            "title": self.title,
            "url": self.url,
            "published_at": self.published_at,
            "source": self.source,
        }


async def fetch_company_news(
    company_name: str,
    *,
    max_items: int = 5,
    timeout_seconds: float = 15.0,
) -> list[NewsItem]:
    """Fetch recent public news items via Google News RSS (no extra API key required)."""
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
    except Exception:
        return []

    items: list[NewsItem] = []
    for elem in root.findall("./channel/item")[:max_items]:
        title = (elem.findtext("title") or "").strip()
        link = (elem.findtext("link") or "").strip()
        pub_date = (elem.findtext("pubDate") or "").strip()
        source_el = elem.find("source")
        source = (source_el.text or "").strip() if source_el is not None else ""
        if title and link:
            items.append(
                NewsItem(title=title, url=link, published_at=pub_date, source=source)
            )
    return items
