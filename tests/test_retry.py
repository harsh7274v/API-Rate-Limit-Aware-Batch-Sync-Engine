import random
from datetime import datetime, timezone

from batch_sync.config import RetryConfig
from batch_sync.retry import compute_backoff_delay, parse_rate_limit_reset, parse_retry_after


def test_parse_retry_after_seconds_and_http_date():
    assert parse_retry_after("5") == 5.0
    assert parse_retry_after("-2") == 0.0
    assert parse_retry_after(None) is None
    assert parse_retry_after("invalid") is None

    now = 1_700_000_000.0
    future = datetime.fromtimestamp(now + 12, tz=timezone.utc).strftime("%a, %d %b %Y %H:%M:%S GMT")
    delta = parse_retry_after(future, now=now)
    assert delta is not None
    assert 11.5 <= delta <= 12.5


def test_parse_rate_limit_reset_epoch_and_relative():
    now = 1_700_000_000.0
    assert parse_rate_limit_reset(str(int(now + 10)), now=now) == 10.0
    assert parse_rate_limit_reset("15", now=now) == 15.0
    assert parse_rate_limit_reset(None, now=now) is None


def test_compute_backoff_delay_bounded_with_jitter():
    cfg = RetryConfig(base_delay_seconds=1.0, max_delay_seconds=10.0, jitter_ratio=0.2)
    rng = random.Random(42)
    d0 = compute_backoff_delay(0, cfg, rng=rng)
    d4 = compute_backoff_delay(4, cfg, rng=rng)
    assert 0.8 <= d0 <= 1.2
    assert 8.0 <= d4 <= 12.0
