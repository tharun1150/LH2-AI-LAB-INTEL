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


class NoBatchCapacityError(Exception):
    """Raised when only single-item providers (e.g. local 3B) are currently available."""


@dataclass
class ProviderQuotaState:
    name: str
    model: str
    rpm_limit: int
    tpm_limit: int
    daily_limit: int
    tier: int = 1  # 1 = fast cloud APIs, 2 = local backup (used only when tier 1 is full/down)
    max_batch_size: int = 5
    request_times: deque[float] = field(default_factory=deque)
    token_events: deque[tuple[float, int]] = field(default_factory=deque)
    daily_requests: int = 0
    total_tokens_reserved: int = 0
    consecutive_failures: int = 0
    cooldown_until: float = 0.0
    breaker_threshold: int = 3
    breaker_cooldown_seconds: float = 60.0
    success_count: int = 0
    failure_count: int = 0
    rate_limit_count: int = 0
    total_latency_ms: float = 0.0
    ewma_latency_ms: Optional[float] = None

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

    def seed_daily_requests(self, count: int) -> None:
        if count > self.daily_requests:
            self.daily_requests = count

    def can_accept(
        self, now: float, estimated_tokens: int, *, batch_size: int = 1
    ) -> tuple[bool, float]:
        if batch_size > self.max_batch_size:
            return False, 3600.0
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

    def record_success(self, latency_ms: float = 0.0) -> None:
        self.consecutive_failures = 0
        self.success_count += 1
        clamped = max(0.0, latency_ms)
        self.total_latency_ms += clamped
        if self.ewma_latency_ms is None:
            self.ewma_latency_ms = clamped
        else:
            self.ewma_latency_ms = round(0.4 * clamped + 0.6 * self.ewma_latency_ms, 1)

    def record_rate_limit(self, now: float, retry_after_seconds: float) -> None:
        self.consecutive_failures += 1
        self.rate_limit_count += 1
        jitter = random.uniform(0.0, 2.0)
        self.cooldown_until = max(self.cooldown_until, now + max(1.0, retry_after_seconds) + jitter)

    def record_failure(self, now: float, latency_ms: float = 0.0) -> None:
        self.consecutive_failures += 1
        self.failure_count += 1
        self.total_latency_ms += max(0.0, latency_ms)
        if self.consecutive_failures >= self.breaker_threshold:
            self.cooldown_until = max(self.cooldown_until, now + self.breaker_cooldown_seconds)


class QuotaAwareLLMGateway:
    """Tiered RPM/TPM/daily quota scheduler with round-robin cloud first, failover, and telemetry."""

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
        self._tier_cursors: dict[int, int] = {}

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

    def total_daily_capacity(self) -> int:
        return sum(state.daily_limit for _, state in self._providers)

    def seed_daily_counts(self, counts: dict[tuple[str, str], int]) -> None:
        for _, state in self._providers:
            key = (state.name, state.model)
            if key in counts:
                state.seed_daily_requests(counts[key])

    def snapshot(self) -> dict[str, dict[str, Any]]:
        now = time.monotonic()
        return {
            f"{state.name}:{state.model}": {
                "tier": state.tier,
                "max_batch_size": state.max_batch_size,
                "daily_requests": state.daily_requests,
                "daily_limit": state.daily_limit,
                "current_rpm": state.current_rpm(now),
                "current_tpm": state.current_tpm(now),
                "total_tokens_reserved": state.total_tokens_reserved,
                "success_count": state.success_count,
                "failure_count": state.failure_count,
                "rate_limit_count": state.rate_limit_count,
                "avg_latency_ms": round(
                    state.total_latency_ms / max(1, state.success_count + state.failure_count), 1
                ),
                "ewma_latency_ms": state.ewma_latency_ms,
                "consecutive_failures": state.consecutive_failures,
                "cooldown_remaining_s": round(state.cooldown_remaining(now), 2),
            }
            for _, state in self._providers
        }

    async def _acquire_provider(
        self,
        estimated_tokens: int,
        *,
        batch_size: int = 1,
        exclude_ids: Optional[set[int]] = None,
    ) -> tuple[CompanyJudge, ProviderQuotaState]:
        excluded = exclude_ids or set()
        deadline = time.monotonic() + self._max_quota_wait_seconds
        while True:
            async with self._lock:
                now = time.monotonic()
                all_by_tier: dict[int, list[tuple[CompanyJudge, ProviderQuotaState]]] = {}
                for judge, state in self._providers:
                    all_by_tier.setdefault(state.tier, []).append((judge, state))

                has_batch_eligible = any(
                    id(j) not in excluded and st.max_batch_size >= batch_size
                    for j, st in self._providers
                )
                if not has_batch_eligible:
                    # If single-item providers remain while batch_size > 1, let caller split the batch.
                    if batch_size > 1 and any(
                        id(j) not in excluded for j, _ in self._providers
                    ):
                        raise NoBatchCapacityError(
                            f"No untried provider supports batch_size={batch_size}"
                        )
                    raise RateLimitLLMError(
                        "No eligible LLM providers remaining", retry_after_seconds=30
                    )

                shortest_wait: Optional[float] = None
                for tier in sorted(all_by_tier.keys()):
                    group = all_by_tier[tier]
                    cursor = self._tier_cursors.get(tier, 0) % len(group)
                    ready_candidates: list[tuple[int, CompanyJudge, ProviderQuotaState]] = []
                    for offset in range(len(group)):
                        idx = (cursor + offset) % len(group)
                        judge, state = group[idx]
                        if id(judge) in excluded or state.max_batch_size < batch_size:
                            continue
                        ok, wait_s = state.can_accept(now, estimated_tokens, batch_size=batch_size)
                        if ok:
                            ready_candidates.append((idx, judge, state))
                        elif shortest_wait is None or wait_s < shortest_wait:
                            shortest_wait = wait_s

                    if ready_candidates:
                        measured = [
                            st.ewma_latency_ms
                            for _, _, st in ready_candidates
                            if st.ewma_latency_ms is not None
                        ]
                        chosen: tuple[int, CompanyJudge, ProviderQuotaState]
                        if measured:
                            fastest = min(measured)
                            fast_cutoff = max(15000.0, fastest * 3.0)
                            fast_lane = [
                                c
                                for c in ready_candidates
                                if c[2].ewma_latency_ms is None or c[2].ewma_latency_ms <= fast_cutoff
                            ]
                            chosen = fast_lane[0] if fast_lane else min(
                                ready_candidates, key=lambda c: c[2].ewma_latency_ms or 0.0
                            )
                        else:
                            chosen = ready_candidates[0]
                        chosen_idx, chosen_judge, chosen_state = chosen
                        chosen_state.reserve(now, estimated_tokens)
                        self._tier_cursors[tier] = (chosen_idx + 1) % len(group)
                        return chosen_judge, chosen_state

                # If batch_size > 1 and all batch-capable providers are cooling down,
                # allow caller to drop down to single-item local backup immediately if ready.
                if batch_size > 1:
                    single_ready = any(
                        id(j) not in excluded
                        and st.max_batch_size < batch_size
                        and st.can_accept(now, estimated_tokens, batch_size=1)[0]
                        for j, st in self._providers
                    )
                    if single_ready:
                        raise NoBatchCapacityError(
                            "Batch-capable cloud providers busy; falling back to single-item backup"
                        )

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
            batch_size=1,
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
            batch_size=max(1, len(batch_items)),
            call_fn=lambda judge: judge.evaluate_batch(
                batch_items=batch_items,
                profile_version=profile_version,
            ),
        )

    async def _dispatch_with_fallback(
        self,
        *,
        est_tokens: int,
        batch_size: int = 1,
        call_fn,
    ) -> LLMCallResult:
        last_rate_limit: Optional[RateLimitLLMError] = None
        last_error: Optional[Exception] = None
        tried: set[int] = set()
        for _ in range(len(self._providers)):
            try:
                judge, state = await self._acquire_provider(
                    est_tokens, batch_size=batch_size, exclude_ids=tried
                )
            except NoBatchCapacityError:
                raise
            except RateLimitLLMError as exc:
                if last_error is not None and last_rate_limit is None:
                    raise last_error
                raise last_rate_limit or exc

            tried.add(id(judge))
            t0 = time.monotonic()
            try:
                result = await call_fn(judge)
                latency_ms = (time.monotonic() - t0) * 1000.0
                async with self._lock:
                    state.record_success(latency_ms)
                return result
            except RateLimitLLMError as exc:
                last_rate_limit = exc
                async with self._lock:
                    state.record_rate_limit(time.monotonic(), exc.retry_after_seconds)
                logger.warning(
                    "LLM provider rate-limited/unreachable; opening cooldown and checking fallback",
                    extra={
                        "provider": state.name,
                        "model": state.model,
                        "tier": state.tier,
                        "retry_after_seconds": exc.retry_after_seconds,
                    },
                )
                continue
            except (AmbiguousLLMTimeoutError, PermanentLLMError) as exc:
                last_error = exc
                latency_ms = (time.monotonic() - t0) * 1000.0
                async with self._lock:
                    state.record_failure(time.monotonic(), latency_ms)
                logger.warning(
                    "LLM provider error; failing over to next healthy provider if available",
                    extra={
                        "provider": state.name,
                        "model": state.model,
                        "tier": state.tier,
                        "error_type": type(exc).__name__,
                    },
                )
                if len(tried) >= len(self._providers):
                    raise
                continue

        if last_error is not None and last_rate_limit is None:
            raise last_error
        raise last_rate_limit or last_error or RateLimitLLMError(
            "All LLM providers rate-limited", retry_after_seconds=30
        )
