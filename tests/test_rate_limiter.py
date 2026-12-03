import pytest

from batch_sync.config import RateLimitConfig
from batch_sync.rate_limiter import AdaptiveRateLimiter


@pytest.mark.asyncio
async def test_token_bucket_and_cooldown_merging():
    now = [100.0]
    sleeps: list[float] = []

    async def fake_sleep(seconds: float) -> None:
        sleeps.append(seconds)
        now[0] += seconds

    limiter = AdaptiveRateLimiter(
        RateLimitConfig(requests_per_second=2.0, burst_capacity=2, max_cooldown_seconds=30.0),
        clock=lambda: now[0],
        wall_clock=lambda: 1_700_000_000.0,
        sleeper=fake_sleep,
    )

    await limiter.acquire()
    await limiter.acquire()
    assert sleeps == []

    await limiter.acquire()
    assert sleeps == [0.5]

    await limiter.update_from_headers({"Retry-After": "4"}, status_code=429)
    await limiter.update_from_headers({"Retry-After": "1"}, status_code=429)
    assert limiter.cooldown_remaining == 4.0

    await limiter.acquire()
    assert sleeps[-1] == 4.0


@pytest.mark.asyncio
async def test_proactive_pause_when_remaining_zero_on_200():
    now = [100.0]

    async def fake_sleep(seconds: float) -> None:
        now[0] += seconds

    limiter = AdaptiveRateLimiter(
        RateLimitConfig(requests_per_second=10.0, burst_capacity=10),
        clock=lambda: now[0],
        wall_clock=lambda: 1_700_000_000.0,
        sleeper=fake_sleep,
    )

    await limiter.update_from_headers(
        {"X-RateLimit-Remaining": "0", "X-RateLimit-Reset": "3"},
        status_code=200,
    )
    assert limiter.cooldown_remaining == 3.0
