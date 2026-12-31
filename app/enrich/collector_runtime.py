import asyncio
import time
from collections import defaultdict
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import AsyncIterator, Optional
from urllib.parse import urlsplit, urlunsplit

COLLECTOR_VERSION = "v2.0"


def canonicalize_cache_url(url: str) -> str:
    parts = urlsplit(url.strip())
    scheme = (parts.scheme or "https").lower()
    netloc = parts.netloc.lower()
    path = parts.path.rstrip("/") if parts.path != "/" else ""
    return urlunsplit((scheme, netloc, path, "", ""))


def domain_of_url(url: str) -> str:
    host = (urlsplit(url).hostname or "").lower()
    return host[4:] if host.startswith("www.") else (host or "unknown")


@dataclass(frozen=True)
class CachedHttpPage:
    final_url: str
    canonical_url: str
    page_title: str
    text_excerpt: str
    source_type: str
    cached_at: float


class DomainCache:
    """In-memory TTL cache for collected source pages (never caches verdicts across companies)."""

    def __init__(
        self,
        *,
        ttl_seconds: float = 21600.0,
        max_entries: int = 2000,
        collector_version: str = COLLECTOR_VERSION,
    ) -> None:
        self._ttl_seconds = ttl_seconds
        self._max_entries = max_entries
        self._version = collector_version
        self._entries: dict[tuple[str, str], CachedHttpPage] = {}
        self.hits = 0
        self.misses = 0

    def get(self, url: str) -> Optional[CachedHttpPage]:
        key = (canonicalize_cache_url(url), self._version)
        entry = self._entries.get(key)
        if entry is None:
            self.misses += 1
            return None
        if (time.monotonic() - entry.cached_at) > self._ttl_seconds:
            self._entries.pop(key, None)
            self.misses += 1
            return None
        self.hits += 1
        return entry

    def set(self, requested_url: str, page: CachedHttpPage) -> None:
        if len(self._entries) >= self._max_entries:
            oldest_key = min(self._entries, key=lambda k: self._entries[k].cached_at)
            self._entries.pop(oldest_key, None)
        self._entries[(canonicalize_cache_url(requested_url), self._version)] = page
        self._entries[(canonicalize_cache_url(page.final_url), self._version)] = page


class PerDomainLimiter:
    """Enforces max simultaneous requests per host plus 429 cooldown windows."""

    def __init__(self, *, max_per_domain: int = 2) -> None:
        self._max_per_domain = max(1, max_per_domain)
        self._sems: dict[str, asyncio.Semaphore] = defaultdict(
            lambda: asyncio.Semaphore(self._max_per_domain)
        )
        self._cooldown_until: dict[str, float] = {}

    def record_throttle(self, domain: str, cooldown_seconds: float = 15.0) -> None:
        target = time.monotonic() + max(1.0, min(cooldown_seconds, 120.0))
        prev = self._cooldown_until.get(domain, 0.0)
        self._cooldown_until[domain] = max(prev, target)

    def remaining_cooldown(self, domain: str) -> float:
        return max(0.0, self._cooldown_until.get(domain, 0.0) - time.monotonic())

    @asynccontextmanager
    async def slot(self, url: str) -> AsyncIterator[None]:
        domain = domain_of_url(url)
        wait_s = self.remaining_cooldown(domain)
        if wait_s > 0:
            await asyncio.sleep(min(wait_s, 10.0))
        async with self._sems[domain]:
            yield


class AdaptiveConcurrencyController:
    """AIMD concurrency limiter: grows gently on successes, halves on throttles/timeouts."""

    def __init__(
        self,
        *,
        min_limit: int = 2,
        initial_limit: int = 8,
        max_limit: int = 24,
    ) -> None:
        self._min_limit = max(1, min_limit)
        self._max_limit = max(self._min_limit, max_limit)
        self._current_limit = max(self._min_limit, min(initial_limit, self._max_limit))
        self._in_flight = 0
        self._consecutive_ok = 0
        self._cond = asyncio.Condition()

    @property
    def current_limit(self) -> int:
        return self._current_limit

    async def record_success(self) -> None:
        async with self._cond:
            self._consecutive_ok += 1
            if self._consecutive_ok >= 5 and self._current_limit < self._max_limit:
                self._current_limit += 1
                self._consecutive_ok = 0
                self._cond.notify_all()

    async def record_throttle(self) -> None:
        async with self._cond:
            self._consecutive_ok = 0
            self._current_limit = max(self._min_limit, self._current_limit // 2)

    @asynccontextmanager
    async def slot(self) -> AsyncIterator[None]:
        async with self._cond:
            while self._in_flight >= self._current_limit:
                await self._cond.wait()
            self._in_flight += 1
        try:
            yield
        finally:
            async with self._cond:
                self._in_flight -= 1
                self._cond.notify_all()
