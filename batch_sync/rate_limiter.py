from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable, Mapping

from batch_sync.config import RateLimitConfig
from batch_sync.retry import parse_rate_limit_reset, parse_retry_after


class AdaptiveRateLimiter:
    def __init__(
        self,
        config: RateLimitConfig,
        clock: Callable[[], float] = time.monotonic,
        wall_clock: Callable[[], float] = time.time,
        sleeper: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self._config = config
        self._clock = clock
        self._wall_clock = wall_clock
        self._sleeper = sleeper
        self._tokens = float(config.burst_capacity)
        self._last_refill = clock()
        self._cooldown_until = 0.0
        self._lock = asyncio.Lock()

    @property
    def cooldown_remaining(self) -> float:
        return max(0.0, self._cooldown_until - self._clock())

    async def acquire(self) -> None:
        while True:
            wait_seconds = 0.0
            async with self._lock:
                now = self._clock()
                if self._cooldown_until > now:
                    wait_seconds = self._cooldown_until - now
                else:
                    elapsed = max(0.0, now - self._last_refill)
                    self._tokens = min(
                        float(self._config.burst_capacity),
                        self._tokens + elapsed * self._config.requests_per_second,
                    )
                    self._last_refill = now
                    if self._tokens >= 1.0:
                        self._tokens -= 1.0
                        return
                    wait_seconds = (1.0 - self._tokens) / self._config.requests_per_second
            await self._sleeper(wait_seconds)

    async def update_from_headers(self, headers: Mapping[str, str], status_code: int) -> None:
        lowered = {k.lower(): v for k, v in headers.items()}
        now_wall = self._wall_clock()
        delay: float | None = None

        if status_code == 429:
            delay = parse_retry_after(lowered.get("retry-after"), now=now_wall)
            if delay is None:
                delay = parse_rate_limit_reset(lowered.get("x-ratelimit-reset"), now=now_wall)
            if delay is None:
                delay = self._config.default_cooldown_seconds
        else:
            remaining_raw = lowered.get("x-ratelimit-remaining")
            if remaining_raw is not None:
                try:
                    remaining = float(remaining_raw)
                except ValueError:
                    remaining = 1.0
                if remaining <= 0.0:
                    delay = parse_rate_limit_reset(
                        lowered.get("x-ratelimit-reset"),
                        now=now_wall,
                    )
                    if delay is None:
                        delay = self._config.default_cooldown_seconds

        if delay is not None and delay > 0.0:
            bounded = min(delay, self._config.max_cooldown_seconds)
            async with self._lock:
                target = self._clock() + bounded
                self._cooldown_until = max(self._cooldown_until, target)
