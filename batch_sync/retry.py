from __future__ import annotations

import random
import time
from email.utils import parsedate_to_datetime

from batch_sync.config import RetryConfig


def parse_retry_after(value: str | None, now: float | None = None) -> float | None:
    if value is None:
        return None
    stripped = value.strip()
    if not stripped:
        return None
    try:
        seconds = float(stripped)
        return max(0.0, seconds)
    except ValueError:
        pass
    try:
        dt = parsedate_to_datetime(stripped)
        reference = time.time() if now is None else now
        return max(0.0, dt.timestamp() - reference)
    except (TypeError, ValueError, OverflowError):
        return None


def parse_rate_limit_reset(value: str | None, now: float | None = None) -> float | None:
    if value is None:
        return None
    stripped = value.strip()
    if not stripped:
        return None
    try:
        numeric = float(stripped)
    except ValueError:
        return None
    if numeric >= 1_000_000_000.0:
        reference = time.time() if now is None else now
        return max(0.0, numeric - reference)
    return max(0.0, numeric)


def compute_backoff_delay(
    attempt: int,
    config: RetryConfig,
    rng: random.Random | None = None,
) -> float:
    base = min(config.max_delay_seconds, config.base_delay_seconds * (2**attempt))
    generator = rng if rng is not None else random.Random()
    jitter = generator.uniform(-config.jitter_ratio, config.jitter_ratio)
    return max(0.0, base * (1.0 + jitter))
