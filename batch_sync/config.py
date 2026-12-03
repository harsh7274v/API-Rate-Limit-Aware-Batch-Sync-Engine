from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class RateLimitConfig:
    requests_per_second: float = 5.0
    burst_capacity: int = 10
    default_cooldown_seconds: float = 1.0
    max_cooldown_seconds: float = 60.0


@dataclass(frozen=True)
class RetryConfig:
    max_rate_limit_retries: int = 10
    max_error_retries: int = 3
    base_delay_seconds: float = 0.5
    max_delay_seconds: float = 30.0
    jitter_ratio: float = 0.25


@dataclass(frozen=True)
class SyncConfig:
    batch_size: int = 50
    max_concurrency: int = 4
    checkpoint_db_path: str = "sync_checkpoints.db"
    rate_limit: RateLimitConfig = field(default_factory=RateLimitConfig)
    retry: RetryConfig = field(default_factory=RetryConfig)
