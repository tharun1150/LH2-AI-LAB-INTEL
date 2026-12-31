import asyncio
import random
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Optional

from app.core.logging import get_logger
from app.judge import (
    AmbiguousLLMTimeoutError,
    CompanyJudge,
    LLMCallResult,
    PermanentLLMError,
    RateLimitLLMError,
)

logger = get_logger(__name__)


def estimate_tokens(text: str) -> int:
    return max(1, len(text) // 4)


@dataclass
class ProviderQuotaState:
    name: str
    model: str
    rpm_limit: int
    tpm_limit: int
    daily_limit: int
    request_times: deque[float] = field(default_factory=deque)
    token_events: deque[tuple[float, int]] = field(default_factory=deque)
    daily_requests: int = 0
    total_tokens_reserved: int = 0
    consecutive_failures: int = 0
    cooldown_until: float = 0.0
    breaker_threshold: int = 3
    breaker_cooldown_seconds: float = 60.0

    def _prune(self, now: float) -> None:
        cutoff = now - 60.0
        while self.request_times and self.request_times[0] <= cutoff:
            self.request_times.popleft()
        while self.token_events and self.token_events[0][0] <= cutoff:
            self.token_events.popleft()

    def current_rpm(self, now: float) -> int:
        self._prune(now)
        return len(self.request_times)

    def current_tpm(self, now: float) -> int:
        self._prune(now)
        return sum(tok for _, tok in self.token_events)

    def cooldown_remaining(self, now: float) -> float:
        return max(0.0, self.cooldown_until - now)

    def can_accept(self, now: float, estimated_tokens: int) -> tuple[bool, float]:
        rem_cd = self.cooldown_remaining(now)
        if rem_cd > 0:
            return False, rem_cd
        if self.daily_requests >= self.daily_limit:
            return False, 3600.0
        self._prune(now)
        if len(self.request_times) >= self.rpm_limit:
            wait = max(1.0, 60.0 - (now - self.request_times[0]))
            return False, wait
        used_tokens = sum(tok for _, tok in self.token_events)
        if used_tokens + estimated_tokens > self.tpm_limit and self.token_events:
            wait = max(1.0, 60.0 - (now - self.token_events[0][0]))
            return False, wait
        return True, 0.0

    def reserve(self, now: float, estimated_tokens: int) -> None:
        self._prune(now)
        self.request_times.append(now)
        self.token_events.append((now, estimated_tokens))
        self.daily_requests += 1
        self.total_tokens_reserved += estimated_tokens

    def record_success(self) -> None:
        self.consecutive_failures = 0

    def record_rate_limit(self, now: float, retry_after_seconds: float) -> None:
        self.consecutive_failures += 1
        jitter = random.uniform(0.0, 2.0)
        self.cooldown_until = max(self.cooldown_until, now + max(1.0, retry_after_seconds) + jitter)

    def record_failure(self, now: float) -> None:
        self.consecutive_failures += 1
        if self.consecutive_failures >= self.breaker_threshold:
            self.cooldown_until = max(self.cooldown_until, now + self.breaker_cooldown_seconds)


class QuotaAwareLLMGateway:
    """Shared RPM/TPM/daily quota scheduler with primary/fallback routing and circuit breaker."""

    def __init__(
        self,
        providers: list[tuple[CompanyJudge, ProviderQuotaState]],
        *,
        max_quota_wait_seconds: float = 20.0,
    ) -> None:
        if not providers:
            raise ValueError("QuotaAwareLLMGateway requires at least one provider")
        self._providers = providers
        self._max_quota_wait_seconds = max_quota_wait_seconds
        self._lock = asyncio.Lock()
        self._cursor = 0

    @property
    def provider_count(self) -> int:
        return len(self._providers)

    @property
    def primary(self) -> CompanyJudge:
        return self._providers[0][0]

    @property
    def provider_name(self) -> str:
        return self.primary.provider_name

    @property
    def provider_model(self) -> str:
        return self.primary.provider_model

    def snapshot(self) -> dict[str, dict[str, Any]]:
        now = time.monotonic()
        return {
            f"{state.name}:{state.model}": {
                "daily_requests": state.daily_requests,
                "current_rpm": state.current_rpm(now),
                "current_tpm": state.current_tpm(now),
                "total_tokens_reserved": state.total_tokens_reserved,
                "consecutive_failures": state.consecutive_failures,
                "cooldown_remaining_s": round(state.cooldown_remaining(now), 2),
            }
            for _, state in self._providers
        }

    async def _acquire_provider(
        self, estimated_tokens: int
    ) -> tuple[CompanyJudge, ProviderQuotaState]:
        deadline = time.monotonic() + self._max_quota_wait_seconds
        while True:
            async with self._lock:
                now = time.monotonic()
                shortest_wait: Optional[float] = None
                total = len(self._providers)
                for offset in range(total):
                    idx = (self._cursor + offset) % total
                    judge, state = self._providers[idx]
                    ok, wait_s = state.can_accept(now, estimated_tokens)
                    if ok:
                        state.reserve(now, estimated_tokens)
                        self._cursor = (idx + 1) % total
                        return judge, state
                    if shortest_wait is None or wait_s < shortest_wait:
                        shortest_wait = wait_s

            remaining_budget = deadline - time.monotonic()
            if shortest_wait is None or shortest_wait > remaining_budget:
                retry_after = int(max(5.0, min(shortest_wait or 30.0, 300.0)))
                raise RateLimitLLMError(
                    f"All LLM providers reached quota/cooldown limits; retry after {retry_after}s",
                    retry_after_seconds=retry_after,
                )
            await asyncio.sleep(min(shortest_wait, remaining_budget))

    async def evaluate(
        self,
        *,
        company_name: str,
        website: str,
        evidence_package: dict[str, Any],
        profile_version: int,
    ) -> LLMCallResult:
        est_tokens = estimate_tokens(str(evidence_package)) + 600
        return await self._dispatch_with_fallback(
            est_tokens=est_tokens,
            call_fn=lambda judge: judge.evaluate(
                company_name=company_name,
                website=website,
                evidence_package=evidence_package,
                profile_version=profile_version,
            ),
        )

    async def evaluate_batch(
        self,
        *,
        batch_items: list[dict[str, Any]],
        profile_version: int,
    ) -> LLMCallResult:
        est_tokens = estimate_tokens(str(batch_items)) + (400 * max(1, len(batch_items)))
        return await self._dispatch_with_fallback(
            est_tokens=est_tokens,
            call_fn=lambda judge: judge.evaluate_batch(
                batch_items=batch_items,
                profile_version=profile_version,
            ),
        )

    async def _dispatch_with_fallback(
        self,
        *,
        est_tokens: int,
        call_fn,
    ) -> LLMCallResult:
        last_rate_limit: Optional[RateLimitLLMError] = None
        tried: set[int] = set()
        for _ in range(len(self._providers)):
            judge, state = await self._acquire_provider(est_tokens)
            if id(judge) in tried:
                raise last_rate_limit or RateLimitLLMError(
                    "LLM provider still cooling down", retry_after_seconds=30
                )
            tried.add(id(judge))
            try:
                result = await call_fn(judge)
                async with self._lock:
                    state.record_success()
                return result
            except RateLimitLLMError as exc:
                last_rate_limit = exc
                async with self._lock:
                    state.record_rate_limit(time.monotonic(), exc.retry_after_seconds)
                logger.warning(
                    "LLM provider rate-limited; opening cooldown and checking fallback",
                    extra={
                        "provider": state.name,
                        "model": state.model,
                        "retry_after_seconds": exc.retry_after_seconds,
                    },
                )
                continue
            except AmbiguousLLMTimeoutError:
                async with self._lock:
                    state.record_failure(time.monotonic())
                raise
            except PermanentLLMError:
                raise
        raise last_rate_limit or RateLimitLLMError(
            "All LLM providers rate-limited", retry_after_seconds=30
        )
